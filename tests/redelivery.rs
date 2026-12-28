//! The delivery rule for `ingest_table` (ADR-0077, issue #137).
//!
//! A merge that reaches the bottom of a key range drops a tombstone
//! together with the versions it hid. A table sealed before that delete
//! still holds such a version, so attaching the table again brings the
//! key back unless the table with the delete follows. A shipper must
//! therefore deliver one primary's flushed tables in order, and a retry of a
//! table replays every later one after it.
//!
//! These tests pin both halves: what the rule guarantees, and what
//! happens outside it, so that the documentation cannot drift from the
//! behaviour in either direction.

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, TestDb, block_on, noop_waker, test_config};
use core::task::{Context, Poll};
use horton::{BlockDevice, Compaction, Error, SealedTable};

type Dev = MemDevice<4096>;
type Scratch = Compaction<4096, 256, 1024, 1024>;
/// A shipped table: its descriptor and a device holding its blocks.
type Shipment = (SealedTable<256>, Dev);

fn open(node: u32) -> Box<TestDb<Dev>> {
    let mut db = Box::new(TestDb::new(Dev::new(), test_config().with_node_id(node)));
    block_on(db.open()).expect("open");
    db
}

fn get(db: &TestDb<Dev>, key: &[u8]) -> Option<Vec<u8>> {
    let mut buf = [0u8; 1024];
    block_on(db.get(key, &mut buf))
        .expect("get")
        .map(|n| buf[..n].to_vec())
}

/// Copies table `id` at `level` off `src`.
fn copy_out(src: &TestDb<Dev>, level: usize, id: u32) -> Shipment {
    let plan = src.archive_plan(level, id).expect("plan");
    let (mut to, mut buf) = (Dev::new(), [0u8; 4096]);
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    for i in 0..u64::from(plan.table.block_count) {
        let from = plan.table.first_block + i;
        assert!(matches!(
            src.device().poll_read_block(&mut cx, from, &mut buf),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(
            to.poll_write_block(&mut cx, i, &buf),
            Poll::Ready(Ok(()))
        ));
    }
    (plan.sealed(), to)
}

/// Seals what the primary wrote since the last call: flush, stamp (unless
/// the store is the unstamped node 0), copy off the device.
fn ship(src: &mut TestDb<Dev>, wall: u64) -> Shipment {
    block_on(src.flush()).expect("flush");
    let id = src
        .tables(0)
        .expect("level 0")
        .iter()
        .map(|t| t.id)
        .max()
        .expect("a flushed table");
    let node = src.node_id();
    if node != 0 {
        assert!(block_on(src.stamp_table(id, node, wall)).expect("stamp"));
    }
    copy_out(src, 0, id)
}

fn compact(db: &mut TestDb<Dev>) {
    let mut scratch = Box::new(Scratch::new());
    db.request_compaction(0).expect("request");
    while db.compaction_pending() {
        block_on(db.compact_step(&mut scratch)).expect("compact");
    }
}

/// Delivers one table, compacting when level 0 is full. Returns whether it
/// was attached.
fn deliver(db: &mut TestDb<Dev>, table: &Shipment) -> bool {
    match block_on(db.ingest_table(&table.0, &table.1, 0)) {
        Ok(done) => done.attached,
        Err(Error::NeedsCompaction) => {
            compact(db);
            block_on(db.ingest_table(&table.0, &table.1, 0))
                .expect("ingest after compaction")
                .attached
        }
        Err(e) => panic!("ingest: {e:?}"),
    }
}

#[derive(Clone, Copy, Debug)]
enum Then {
    Delete,
    DeleteRange,
    Overwrite,
}

/// Table A puts `k`; table B then deletes or overwrites it. Returns a
/// replica holding both, and the two shipments.
fn replica_of(node: u32, then: Then) -> (Box<TestDb<Dev>>, Shipment, Shipment) {
    let mut src = open(node);
    block_on(src.put(b"k", b"v1")).expect("put");
    let a = ship(&mut src, 100);
    match then {
        Then::Delete => block_on(src.delete(b"k")).map(drop),
        Then::DeleteRange => block_on(src.delete_range(b"a", b"z")).map(drop),
        Then::Overwrite => block_on(src.put(b"k", b"v2")).map(drop),
    }
    .expect("second write");
    let b = ship(&mut src, 200);
    let mut db = open(u32::from(node != 0));
    assert!(deliver(&mut db, &a));
    assert!(deliver(&mut db, &b));
    (db, a, b)
}

/// Issue #137. A retry of A alone, after the replica merged B's delete
/// away, undoes the delete; replaying B after it repairs the replica.
#[test]
fn a_retry_replays_the_later_tables_too() {
    for node in [0, 2] {
        for then in [Then::Delete, Then::DeleteRange] {
            let (mut db, a, b) = replica_of(node, then);
            compact(&mut db);
            assert_eq!(get(&db, b"k"), None);

            // Outside the rule: A alone. `attached` looks like a first
            // delivery, and the deleted key is back.
            assert!(deliver(&mut db, &a), "node {node} {then:?}");
            assert_eq!(
                get(&db, b"k").as_deref(),
                Some(&b"v1"[..]),
                "node {node} {then:?}: a lone retry no longer undoes the \
                 delete; ADR-0077 and the `ingest_table` docs can promise more"
            );

            // The rule: the later table follows, and the delete holds,
            // also through another merge.
            assert!(deliver(&mut db, &b), "node {node} {then:?}");
            assert_eq!(get(&db, b"k"), None, "node {node} {then:?}");
            compact(&mut db);
            assert_eq!(get(&db, b"k"), None, "node {node} {then:?}");
            db.check_invariants().expect("invariants");
        }
    }
}

/// While the replica still holds the table with the delete, or when the
/// later table overwrote the key, a lone retry changes no read.
#[test]
fn a_lone_retry_is_harmless_while_the_newer_version_is_held() {
    // Neither table was merged: the retry matches the live copy.
    let (mut db, a, _) = replica_of(2, Then::Delete);
    assert!(!deliver(&mut db, &a));
    assert_eq!(get(&db, b"k"), None);

    // A put is never dropped, so the newer version still wins.
    let (mut db, a, _) = replica_of(2, Then::Overwrite);
    compact(&mut db);
    assert!(deliver(&mut db, &a));
    assert_eq!(get(&db, b"k").as_deref(), Some(&b"v2"[..]));
}

/// The same holds for a store's own archive: `archive_commit` forgets the
/// table, so a later delete of one of its keys is merged away, and
/// re-attaching the table brings the key back.
#[test]
fn reattaching_an_archived_table_undoes_later_deletes() {
    let mut db = open(0);
    block_on(db.put(b"k", b"v1")).expect("put");
    let archived = ship(&mut db, 0);
    assert!(block_on(db.archive_commit(0, archived.0.id)).expect("archive"));
    assert_eq!(get(&db, b"k"), None);

    block_on(db.delete(b"k")).expect("delete");
    block_on(db.flush()).expect("flush");
    compact(&mut db);
    assert!(deliver(&mut db, &archived));
    assert_eq!(get(&db, b"k").as_deref(), Some(&b"v1"[..]));

    // The documented remedy: delete again after the re-attach.
    block_on(db.delete(b"k")).expect("delete again");
    assert_eq!(get(&db, b"k"), None);
}

/// The order that matters is per primary. A delete that must hide another
/// node's version is gone once merged, so that node's older table, first
/// delivered afterwards, shows its version: replicas that merged at
/// different times disagree on a key two nodes write.
#[test]
fn a_merged_delete_does_not_hide_another_nodes_late_table() {
    let mut late = open(3);
    block_on(late.put(b"k", b"n3")).expect("put");
    let late = ship(&mut late, 50);

    let (mut merged, a, b) = replica_of(2, Then::Delete);
    compact(&mut merged);
    assert!(deliver(&mut merged, &late));

    let mut held = open(1);
    for t in [&a, &b, &late] {
        assert!(deliver(&mut held, t));
    }
    assert_eq!(get(&held, b"k"), None);
    assert_eq!(get(&merged, b"k").as_deref(), Some(&b"n3"[..]));
}

/// Seal order is not enough where the primary's own compaction is
/// concerned: a job that began before a delete was flushed seals its
/// output after it, with the deleted version inside. So the unit to ship
/// is the flushed table; a new replica that starts from the primary's live
/// tables takes the deepest level first, then level 0 oldest first.
#[test]
fn a_compaction_output_is_not_a_later_table() {
    let mut src = open(2);
    let mut shipped = Vec::new();
    for r in 0..3u8 {
        block_on(src.put(b"k", &[b'0' + r])).expect("put");
        for i in 0..40u8 {
            block_on(src.put(&[b'f', i, r], &[r; 60])).expect("filler");
        }
        shipped.push(ship(&mut src, 100 + u64::from(r)));
    }
    // The job takes its inputs, then the delete is flushed as table B.
    let mut scratch = Box::new(Scratch::new());
    src.request_compaction(0).expect("request");
    while !scratch.wants_merge() {
        block_on(src.compact_step(&mut scratch)).expect("step");
        assert!(src.compaction_pending(), "the job ended in one step");
    }
    block_on(src.delete(b"k")).expect("delete");
    shipped.push(ship(&mut src, 200));
    let b_id = shipped[3].0.id;
    while scratch.wants_merge() {
        block_on(src.compact_step(&mut scratch)).expect("step");
    }
    assert_eq!(get(&src, b"k"), None);
    let deeper: Vec<(usize, u32)> = (1..)
        .map_while(|l| src.tables(l).map(|t| (l, t)))
        .flat_map(|(l, t)| t.iter().map(move |t| (l, t.id)))
        .collect();
    assert!(!deeper.is_empty());
    assert!(src.tables(0).expect("level 0").iter().any(|t| t.id == b_id));

    // Every flushed table, in order: right.
    let mut db = open(1);
    for t in &shipped {
        assert!(deliver(&mut db, t));
    }
    compact(&mut db);
    assert_eq!(get(&db, b"k"), None);
    // The job's output, sealed after B, on top: the key is back.
    for &(l, id) in &deeper {
        deliver(&mut db, &copy_out(&src, l, id));
    }
    assert!(get(&db, b"k").is_some());

    // A new replica from the live tables, deepest level first.
    let mut fresh = open(1);
    for &(l, id) in deeper.iter().rev() {
        assert!(deliver(&mut fresh, &copy_out(&src, l, id)));
        compact(&mut fresh);
    }
    for t in src.tables(0).expect("level 0") {
        assert!(deliver(&mut fresh, &copy_out(&src, 0, t.id)));
        compact(&mut fresh);
    }
    assert_eq!(get(&fresh, b"k"), None);
}

/// The rule, under random load: two primaries with disjoint keys, a
/// replica that compacts at random points, and shippers that rewind to a
/// random earlier table and replay from there. Whenever both shippers
/// have caught up, every key reads as it does on its primary.
#[test]
fn in_order_replay_converges_to_the_primaries() {
    const KEYS: usize = 12;
    for seed in 0..16u64 {
        let mut rng = Lcg::new(seed);
        let mut pick = |n: usize| rng.next_bounded(n);
        let mut db = open(1);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut srcs = [open(2), open(3)];
        let mut logs: [Vec<Shipment>; 2] = [Vec::new(), Vec::new()];
        let key = |p: usize, i: usize| format!("{i:02}-{p}").into_bytes();
        for round in 0..6u64 {
            for p in 0..2 {
                for w in 0..4 {
                    let i = pick(KEYS);
                    let k = key(p, i);
                    if pick(2) == 0 {
                        let v = format!("{round}.{w}").into_bytes();
                        block_on(srcs[p].put(&k, &v)).expect("put");
                        model.insert(k, v);
                    } else {
                        block_on(srcs[p].delete(&k)).expect("delete");
                        model.remove(&k);
                    }
                }
                let sealed = ship(&mut srcs[p], 100 + round);
                // The primary's own space is not under test.
                compact(&mut srcs[p]);
                logs[p].push(sealed);
            }
            // Each shipper delivers its new table after rewinding by up to
            // the whole log; the two streams interleave at random.
            let mut next = [0usize; 2];
            for p in 0..2 {
                next[p] = pick(logs[p].len());
            }
            while (0..2).any(|p| next[p] < logs[p].len()) {
                let p = pick(2);
                if let Some(t) = logs[p].get(next[p]) {
                    deliver(&mut db, t);
                    next[p] += 1;
                }
                if pick(3) == 0 {
                    compact(&mut db);
                }
            }
            for p in 0..2 {
                for i in 0..KEYS {
                    let k = key(p, i);
                    assert_eq!(
                        get(&db, &k),
                        model.get(&k).cloned(),
                        "seed {seed} round {round} key {}",
                        String::from_utf8_lossy(&k)
                    );
                }
            }
            db.check_invariants().expect("invariants");
        }
    }
}
