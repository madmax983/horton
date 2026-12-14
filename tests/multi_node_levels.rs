//! Multi-node stores: a level may hold other nodes' tables that
//! interleave with a node's own (ADR-0067, issue #102, Snag #103).
//!
//! Compaction jobs stay pure-node, so a store holding tables stamped by
//! several nodes used to need one slot per alternation of nodes across
//! the key space: a node's tables could never merge across a foreign
//! table sitting between them, and the store answered `RegionFull` for
//! good with a handful of live keys. Now only a node's *own* tables must
//! stay disjoint within a level; reads already rank every covering table
//! by version, so the tables of different nodes may overlap.

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, block_on};
use horton::{Config, Error};

mod s4096 {
    use super::*;

    horton::db_types! {
        block: 4096, key_max: 16, val_max: 16;
        pub type Db = S;
        pub type Compaction = C;
        pub type Scan = Sc;
        pub type RevScan = Rs;
    }

    pub type Store = Box<S<MemDevice<4096>>>;

    pub fn open(blocks: u64) -> Store {
        let mut db = Box::new(S::new(
            MemDevice::<4096>::new(),
            Config::whole_device(blocks),
        ));
        block_on(db.open()).expect("open");
        db
    }

    pub const fn min_blocks() -> u64 {
        S::<MemDevice<4096>>::MIN_DEVICE_BLOCKS
    }
}

mod s512 {
    use super::*;

    horton::db_types! {
        block: 512, key_max: 24, val_max: 64;
        pub type Db = S;
        pub type Compaction = C;
        pub type Scan = Sc;
        pub type RevScan = Rs;
    }

    pub type Store = Box<S<MemDevice<512>>>;

    pub fn open(blocks: u64) -> Store {
        let mut db = Box::new(S::new(
            MemDevice::<512>::new(),
            Config::whole_device(blocks),
        ));
        block_on(db.open()).expect("open");
        db
    }

    pub const fn min_blocks() -> u64 {
        S::<MemDevice<512>>::MIN_DEVICE_BLOCKS
    }
}

/// Runs compaction until nothing is pending, ignoring a `RegionFull`
/// step (the README recovery loop).
macro_rules! settle {
    ($db:expr, $c:expr) => {
        while $db.compaction_pending() {
            if block_on($db.compact_step(&mut *$c)).is_err() {
                break;
            }
        }
    };
}

/// Flushes, with the README recovery on `RegionFull`/`NeedsCompaction`:
/// request a compaction from level 0, compact, and retry once.
macro_rules! flush_or_recover {
    ($db:expr, $c:expr) => {{
        let mut flushed = block_on($db.flush());
        if flushed.is_err() {
            $db.request_compaction(0).unwrap();
            settle!($db, $c);
            flushed = block_on($db.flush());
        }
        flushed
    }};
}

/// Stamps the newest level-0 table with `node` and `wall`.
macro_rules! stamp_newest {
    ($db:expr, $node:expr, $wall:expr) => {{
        let l0 = $db.level_tables(0).unwrap();
        let t = l0[l0.len() - 1];
        assert!(block_on($db.stamp_table(t.id, $node, $wall)).unwrap());
    }};
}

/// The issue #102 repro: one key per seal, nodes taking turns, the
/// README loop after every seal. Returns the key a flush failed at.
fn one_key_per_seal(nodes: u32, keys: u32, per_seal_request: bool) -> Result<(), u32> {
    use s4096::*;
    let mut db = open(min_blocks());
    let mut c = Box::new(C::new());
    for i in 0..keys {
        block_on(db.put(&i.to_be_bytes(), b"v")).unwrap();
        match flush_or_recover!(db, c) {
            Ok(()) => {}
            Err(Error::RegionFull) => return Err(i),
            Err(e) => panic!("flush: {e:?}"),
        }
        stamp_newest!(db, 1 + i % nodes, 1000 + u64::from(i));
        if per_seal_request {
            db.request_compaction(0).unwrap();
        }
        settle!(db, c);
        db.check_invariants().unwrap();
    }
    let mut buf = [0u8; 16];
    for i in 0..keys {
        assert_eq!(
            block_on(db.get(&i.to_be_bytes(), &mut buf)).unwrap(),
            Some(1),
            "key {i}"
        );
    }
    Ok(())
}

#[test]
fn one_node_control_writes_every_key() {
    assert_eq!(one_key_per_seal(1, 100, true), Ok(()));
}

/// Issue #102: two nodes wedged at key 14 of 16 slots.
#[test]
fn two_nodes_interleaved_do_not_wedge() {
    assert_eq!(one_key_per_seal(2, 100, true), Ok(()));
}

/// Issue #102: four nodes, the plain firmware loop (no request per seal).
#[test]
fn four_nodes_plain_loop_do_not_wedge() {
    assert_eq!(one_key_per_seal(4, 100, false), Ok(()));
}

/// The interleaved store keeps few tables: a node's tables merge across
/// the foreign tables between them, so slots do not grow with the number
/// of alternations.
#[test]
fn interleaved_nodes_consolidate_to_few_tables() {
    use s4096::*;
    let mut db = open(min_blocks());
    let mut c = Box::new(C::new());
    for i in 0..40u32 {
        block_on(db.put(&i.to_be_bytes(), b"v")).unwrap();
        flush_or_recover!(db, c).unwrap();
        stamp_newest!(db, 1 + i % 2, 1000 + u64::from(i));
        settle!(db, c);
    }
    db.request_compaction(0).unwrap();
    settle!(db, c);
    db.check_invariants().unwrap();
    let tables: usize = (0..8)
        .map(|l| db.level_tables(l).map_or(0, <[_]>::len))
        .sum();
    assert!(tables <= 4, "{tables} tables hold 40 one-byte values");
}

/// Several keys per seal from two or three nodes, sequential keys, the
/// plain loop: wedged at 75 keys (3 nodes, 3 keys per seal) before.
#[test]
fn several_keys_per_seal_do_not_wedge() {
    use s4096::*;
    for (nodes, per_seal) in [(1u32, 12u32), (3, 3), (2, 5), (2, 12)] {
        let mut db = open(min_blocks());
        let mut c = Box::new(C::new());
        let mut k = 0u32;
        for seal in 0..300u32 {
            let node = 1 + seal % nodes;
            let wall = 1000 + u64::from(seal);
            for _ in 0..per_seal {
                // The README write loop: a full WAL takes a flush first,
                // and that table is this seal's node's too.
                if block_on(db.put(&k.to_be_bytes(), b"v")) == Err(Error::WalFull) {
                    flush_or_recover!(db, c)
                        .unwrap_or_else(|e| panic!("{nodes} nodes x {per_seal}: {e:?} at key {k}"));
                    stamp_newest!(db, node, wall);
                    settle!(db, c);
                    block_on(db.put(&k.to_be_bytes(), b"v")).unwrap();
                }
                k += 1;
            }
            flush_or_recover!(db, c)
                .unwrap_or_else(|e| panic!("{nodes} nodes x {per_seal}: {e:?} at key {k}"));
            stamp_newest!(db, node, wall);
            settle!(db, c);
            db.check_invariants().unwrap();
        }
    }
}

/// A differential run at 512/24/64: several nodes, each owning a
/// disjoint set of keys whose ranges interleave (or, with `adjacent`,
/// sit side by side), puts, deletes and range deletes, held snapshots
/// and level-0 moves. After every round, point reads, forward and
/// reverse scans must equal an exact model (keys never collide across
/// nodes, so table-level origin is exact), and the invariants hold.
// One harness, read top to bottom: the write mix, the recovery loop and
// the three read checks belong together.
#[allow(clippy::too_many_lines)]
fn differential(seed: u64, nodes: u32, adjacent: bool, rounds: u32, mult: u64) {
    use s512::*;
    const POOL: u32 = 90;
    let mut rng = Lcg::new(seed);
    let mut db = open(min_blocks() * mult);
    let mut c = Box::new(C::new());
    // key -> value (None: deleted).
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let owner = |i: u32| -> u32 {
        if adjacent {
            1 + i * nodes / POOL
        } else {
            1 + i % nodes
        }
    };
    let key = |i: u32| format!("key{i:05}").into_bytes();
    for round in 0..rounds {
        let node = 1 + round % nodes;
        let mine: Vec<u32> = (0..POOL).filter(|&i| owner(i) == node).collect();
        // The README write loop: a full WAL or memtable takes a flush
        // first, and that table is this round's node's too.
        macro_rules! write {
            ($op:expr) => {
                loop {
                    match block_on($op) {
                        Ok(_) => break,
                        Err(Error::WalFull | Error::TableFull | Error::ArenaFull) => {
                            flush_or_recover!(db, c).unwrap_or_else(|e| {
                                panic!("seed {seed:#x} round {round}: flush {e:?}")
                            });
                            stamp_newest!(db, node, 1000 + u64::from(round));
                            settle!(db, c);
                        }
                        Err(e) => panic!("seed {seed:#x} round {round}: write {e:?}"),
                    }
                }
            };
        }
        for _ in 0..=rng.next_bounded(6) {
            let i = mine[rng.next_bounded(mine.len())];
            match rng.next_bounded(10) {
                0 => {
                    write!(db.delete(&key(i)));
                    model.remove(&key(i));
                }
                1 => {
                    // A range delete over this node's own keys only, so
                    // node ranges stay disjoint as sets of keys. Its
                    // exclusive end is the next key, which may belong to
                    // another node: that end "overlaps" the neighbour's
                    // first key (the veto-cycle shape of #102).
                    let j = mine
                        .iter()
                        .copied()
                        .filter(|&j| j >= i)
                        .take(1 + rng.next_bounded(3))
                        .last()
                        .unwrap();
                    let end = key(j + 1);
                    if (i..=j).all(|x| owner(x) == node) {
                        write!(db.delete_range(&key(i), &end));
                        for x in i..=j {
                            model.remove(&key(x));
                        }
                    }
                }
                _ => {
                    let v = format!("r{round}n{node}").into_bytes();
                    write!(db.put(&key(i), &v));
                    model.insert(key(i), v);
                }
            }
        }
        match flush_or_recover!(db, c) {
            Ok(()) => {}
            Err(e) => panic!("seed {seed:#x} round {round}: flush {e:?}"),
        }
        if db
            .level_tables(0)
            .unwrap()
            .last()
            .is_some_and(|t| t.node_id == 0)
        {
            stamp_newest!(db, node, 1000 + u64::from(round));
        }
        if rng.next_bounded(4) == 0 {
            db.request_compaction(0).unwrap();
        }
        settle!(db, c);
        db.check_invariants()
            .unwrap_or_else(|e| panic!("seed {seed:#x} round {round}: {e}"));
        // Point reads.
        let mut buf = [0u8; 64];
        for i in 0..POOL {
            let got = block_on(db.get(&key(i), &mut buf))
                .unwrap()
                .map(|n| buf[..n].to_vec());
            assert_eq!(
                got.as_ref(),
                model.get(&key(i)),
                "seed {seed:#x} round {round}: get key {i}"
            );
        }
        // Forward and reverse full scans.
        let want: Vec<(Vec<u8>, Vec<u8>)> =
            model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let mut kbuf = [0u8; 24];
        let mut vbuf = [0u8; 64];
        let mut fwd = Vec::new();
        let mut scan = Sc::new(&db);
        block_on(scan.seek(b"", None, u64::MAX)).unwrap();
        while let Some((k, v)) = block_on(scan.next(&mut kbuf, &mut vbuf)).unwrap() {
            fwd.push((kbuf[..k].to_vec(), vbuf[..v].to_vec()));
        }
        assert_eq!(fwd, want, "seed {seed:#x} round {round}: forward scan");
        let mut rev = Vec::new();
        let mut rscan = Rs::new(&db);
        block_on(rscan.seek_prev(b"", None, u64::MAX)).unwrap();
        while let Some((k, v)) = block_on(rscan.prev(&mut kbuf, &mut vbuf)).unwrap() {
            rev.push((kbuf[..k].to_vec(), vbuf[..v].to_vec()));
        }
        rev.reverse();
        assert_eq!(rev, want, "seed {seed:#x} round {round}: reverse scan");
    }
}

#[test]
fn interleaved_nodes_match_the_model() {
    for seed in 0..4u64 {
        for nodes in [2u32, 3, 5] {
            differential(0x1030 + seed, nodes, false, 120, 4);
        }
    }
}

/// Adjacent node ranges with range deletes: a range tombstone's
/// exclusive end made neighbouring ranges "overlap", and the vetoes
/// formed a cycle across levels (#102, 3 of 4 seeds wedged).
#[test]
fn adjacent_node_ranges_with_range_deletes_match_the_model() {
    let seeds: u64 = std::env::var("SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    for seed in 0..seeds {
        for mult in [1u64, 2, 4] {
            differential(0x1020 + seed, 3, true, 150, mult);
        }
    }
}

/// Ships primary `p`'s newest level-0 table (stamped) to `replica`.
fn ship(primary: &s4096::Store, replica: &mut s4096::Store) -> horton::Ingested {
    let level0 = primary.level_tables(0).unwrap();
    let table = level0[level0.len() - 1];
    let plan = primary.archive_plan(0, table.id).unwrap();
    let mut remote = MemDevice::<4096>::new();
    let blocks = usize::try_from(plan.table.block_count).unwrap();
    remote.blocks_mut().resize(blocks, [0u8; 4096]);
    for k in 0..blocks {
        let at = usize::try_from(plan.table.first_block).unwrap() + k;
        remote.blocks_mut()[k] = primary.device().blocks()[at];
    }
    let mut scratch = Box::new(s4096::C::new());
    loop {
        match block_on(replica.ingest_table(&plan.sealed(), &remote, 0)) {
            Err(Error::NeedsCompaction) => {
                while replica.compaction_pending() {
                    block_on(replica.compact_step(&mut *scratch)).unwrap();
                }
            }
            res => return res.unwrap(),
        }
    }
}

/// Snag #103, digest 1: two primaries both name their first table id 0.
/// The replica gave the second `IngestConflict { id: 0 }`; now each copy
/// gets a local id of the replica's, a retry is still recognised, and
/// the replica keeps taking both primaries' interleaved tables (#102)
/// and resolves a key both wrote by LWW.
#[test]
fn a_replica_takes_tables_from_two_primaries() {
    use s4096::*;
    let blocks = min_blocks() * 2;
    let primary = |node: u32| {
        let mut db = Box::new(S::new(
            MemDevice::<4096>::new(),
            Config::whole_device(blocks).with_node_id(node),
        ));
        block_on(db.open()).unwrap();
        db
    };
    let mut primaries = [primary(1), primary(2)];
    let mut replica = open(blocks);
    let mut c = Box::new(C::new());
    let mut ids = Vec::new();
    for round in 0..60u32 {
        let n = usize::try_from(round % 2).unwrap();
        let node = u32::try_from(n).unwrap() + 1;
        let wall = 1000 + u64::from(round);
        let p = &mut primaries[n];
        // Interleaved keys: node 1 writes the even ones, node 2 the odd.
        block_on(p.put(&round.to_be_bytes(), b"v")).unwrap();
        // A key both write: the later seal wins on every replica.
        block_on(p.put(b"shared", &[b'0' + u8::try_from(node).unwrap()])).unwrap();
        flush_or_recover!(p, c).unwrap();
        let l0 = p.level_tables(0).unwrap();
        let id = l0[l0.len() - 1].id;
        assert!(block_on(p.stamp_table(id, node, wall)).unwrap());
        let got = ship(p, &mut replica);
        assert!(got.attached, "round {round}");
        ids.push(got.id);
        // A retry (at-least-once delivery) attaches nothing.
        let again = ship(p, &mut replica);
        assert_eq!(
            again,
            horton::Ingested {
                id: got.id,
                attached: false
            }
        );
        settle!(p, c);
        settle!(replica, c);
        replica.check_invariants().unwrap();
    }
    // The first two shipped tables were both id 0 at their primaries.
    assert_ne!(ids[0], ids[1]);
    let mut buf = [0u8; 16];
    for round in 0..60u32 {
        assert_eq!(
            block_on(replica.get(&round.to_be_bytes(), &mut buf)).unwrap(),
            Some(1),
            "key {round}"
        );
    }
    // Round 59 (node 2, the latest wall) wrote `shared` last.
    let n = block_on(replica.get(b"shared", &mut buf)).unwrap().unwrap();
    assert_eq!(&buf[..n], b"2");
}

/// Claiming a legacy `(0, 0)` table keeps it in place, so below level 0
/// a claim that would overlap the claiming node's own tables there is
/// refused (Codex review on PR 123): it would break the per-node rule
/// that job selection relies on.
#[test]
fn a_claim_that_would_overlap_the_nodes_tables_is_refused() {
    use s4096::*;
    let mut db = open(min_blocks());
    let mut c = Box::new(C::new());
    // A legacy table over [a, m], down to the bottom.
    block_on(db.put(b"a", b"0")).unwrap();
    block_on(db.put(b"m", b"0")).unwrap();
    block_on(db.flush()).unwrap();
    db.request_compaction(0).unwrap();
    settle!(db, c);
    // Node 1's table over [c], down beside it.
    block_on(db.put(b"c", b"1")).unwrap();
    block_on(db.flush()).unwrap();
    stamp_newest!(db, 1, 5);
    db.request_compaction(0).unwrap();
    settle!(db, c);
    db.check_invariants().unwrap();
    // Compaction rewrote the legacy table: find it below level 0.
    let (level, legacy) = (1..8)
        .find_map(|l| {
            db.level_tables(l)?
                .iter()
                .find(|t| t.node_id == 0)
                .map(|t| (l, t.id))
        })
        .expect("the legacy table sits below level 0");
    assert!(
        db.level_tables(level)
            .unwrap()
            .iter()
            .any(|t| t.node_id == 1),
        "node 1's table overlaps it at level {level}"
    );
    assert_eq!(
        block_on(db.stamp_table(legacy, 1, 3)),
        Err(Error::StampConflict { id: legacy })
    );
    db.check_invariants().unwrap();
    // Another node may claim it: its tables there do not overlap it.
    assert_eq!(block_on(db.stamp_table(legacy, 2, 3)), Ok(true));
    db.check_invariants().unwrap();
}

mod two_levels {
    use super::*;

    horton::db_types! {
        block: 512, key_max: 24, val_max: 64, levels: 2;
        pub type Db = S;
        pub type Compaction = C;
    }

    pub type Store = Box<S<MemDevice<512>>>;

    pub fn open() -> Store {
        let blocks = S::<MemDevice<512>>::MIN_DEVICE_BLOCKS * 2;
        let mut db = Box::new(S::new(
            MemDevice::<512>::new(),
            Config::whole_device(blocks),
        ));
        block_on(db.open()).expect("open");
        db
    }
}

/// Claiming a legacy table changes its node under any job in flight:
/// a job that left it out as foreign would then commit an output of the
/// claiming node over it (Codex review on PR 123). A claim aborts the
/// jobs in flight, as an ingest does; what they committed stays.
#[test]
fn a_claim_aborts_the_jobs_in_flight() {
    use two_levels::*;
    let mut db = open();
    let mut c = Box::new(C::new());
    let key = |i: u32| format!("key{i:05}").into_bytes();
    // A legacy table at the bottom over the even keys.
    for i in (0..40).step_by(2) {
        block_on(db.put(&key(i), &[b'0'; 64])).unwrap();
    }
    block_on(db.flush()).unwrap();
    db.request_compaction(0).unwrap();
    settle!(db, c);
    let legacy = db.level_tables(1).unwrap()[0].id;
    // Node 1's odd keys, merging down beside it.
    for i in (1..40).step_by(2) {
        block_on(db.put(&key(i), &[b'1'; 64])).unwrap();
    }
    block_on(db.flush()).unwrap();
    stamp_newest!(db, 1, 5);
    db.request_compaction(0).unwrap();
    assert_eq!(
        block_on(db.compact_step(&mut *c)),
        Ok(horton::Progress::More),
        "the job is still writing"
    );
    // The legacy table does not overlap node 1's committed tables yet.
    assert_eq!(block_on(db.stamp_table(legacy, 1, 3)), Ok(true));
    db.check_invariants().unwrap();
    while db.compaction_pending() {
        block_on(db.compact_step(&mut *c)).unwrap();
        db.check_invariants().unwrap();
    }
    db.request_compaction(0).unwrap();
    settle!(db, c);
    db.check_invariants().unwrap();
    let mut buf = [0u8; 64];
    for i in 0..40 {
        let n = block_on(db.get(&key(i), &mut buf)).unwrap().unwrap();
        assert_eq!(
            buf[..n],
            [if i % 2 == 0 { b'0' } else { b'1' }; 64],
            "key {i}"
        );
    }
}
