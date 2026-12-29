//! Space recovery in multi-node stores (issue #126, ADR-0070): the README purge loop
//! must give back expired and deleted space when several nodes' tables
//! interleave across the whole key range, as it does for one node.
//!
//! A foreign table's bounds cannot help here: every node's tables span
//! every other node's keys. Only the keys themselves are disjoint.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error};

horton::db_types! {
    block: 512, key_max: 24, val_max: 64;
    type Db = S;
    type Compaction = C;
}

type Store = Box<S<MemDevice<512>>>;

/// Every value but one in ten expires at this tick.
const EXPIRES: u64 = 100;

const fn key(i: u64) -> [u8; 8] {
    i.to_be_bytes()
}

/// Compacts while pending; a full region ends the loop.
fn settle(db: &mut Store, c: &mut C) {
    while db.compaction_pending() {
        match block_on(db.compact_step(c)) {
            Ok(_) => {}
            Err(Error::RegionFull) => break,
            Err(e) => panic!("compact: {e:?}"),
        }
    }
}

/// README "To give deleted and expired space back".
fn purge(db: &mut Store, c: &mut C) {
    c.purge_before = EXPIRES;
    db.request_compaction(0).unwrap();
    settle(db, c);
    c.purge_before = 0;
}

/// Seals the memtable as `node`; false when the region is full.
fn seal(db: &mut Store, c: &mut C, node: u32, wall: u64) -> bool {
    if block_on(db.flush()).is_err() {
        settle(db, c);
        match block_on(db.flush()) {
            Ok(()) => {}
            Err(Error::RegionFull | Error::NeedsCompaction) => return false,
            Err(e) => panic!("flush: {e:?}"),
        }
    }
    if let Some(t) = db.level_tables(0).unwrap().last().copied()
        && t.node_id == 0
    {
        assert!(block_on(db.stamp_table(t.id, node, wall)).unwrap());
    }
    settle(db, c);
    true
}

/// Appends keys from `*next`, `per_seal` to a table, nodes taking turns,
/// until the region is full. Returns the keys written.
fn fill(db: &mut Store, c: &mut C, nodes: u64, per_seal: u64, next: &mut u64) -> u64 {
    let start = *next;
    loop {
        let turn = *next / per_seal;
        let node = 1 + u32::try_from(turn % nodes).unwrap();
        let expire_at = if next.is_multiple_of(10) { 0 } else { EXPIRES };
        let mut put = block_on(db.put_with_ttl(&key(*next), &[7; 40], expire_at));
        if put.is_err() {
            if !seal(db, c, node, 1000 + turn) {
                return *next - start;
            }
            put = block_on(db.put_with_ttl(&key(*next), &[7; 40], expire_at));
        }
        put.unwrap();
        *next += 1;
        if next.is_multiple_of(per_seal) && !seal(db, c, node, 1000 + turn) {
            return *next - start;
        }
    }
}

/// Table entries, tombstones included.
fn entries(db: &Store) -> u64 {
    (0..8)
        .filter_map(|l| db.level_tables(l))
        .flatten()
        .map(|t| u64::from(t.entry_count))
        .sum()
}

/// Fills, purges, and fills again. Returns the live keys and the entries
/// left after the purge, and the keys the second fill took.
fn fill_purge_fill(nodes: u64, per_seal: u64) -> (u64, u64, u64) {
    let blocks = S::<MemDevice<512>>::MIN_DEVICE_BLOCKS * 2;
    let mut db: Store = Box::new(S::new(MemDevice::new(), Config::whole_device(blocks)));
    block_on(db.open()).unwrap();
    let mut c = Box::new(C::new());
    let mut next = 0;
    fill(&mut db, &mut c, nodes, per_seal, &mut next);
    // The last seal failed, and its keys are still in the memtable:
    // they flush once the purge has made room.
    purge(&mut db, &mut c);
    assert!(seal(&mut db, &mut c, 1, 1 << 40));
    purge(&mut db, &mut c);
    db.check_invariants().unwrap();
    let mut buf = [0u8; 64];
    for i in 0..next {
        let got = block_on(db.get_at_with_time(&key(i), &mut buf, u64::MAX, EXPIRES)).unwrap();
        assert_eq!(got.is_some(), i.is_multiple_of(10), "key {i}");
    }
    let left = entries(&db);
    let live = next.div_ceil(10);
    let refill = fill(&mut db, &mut c, nodes, per_seal, &mut next);
    (live, left, refill)
}

#[test]
fn interleaved_nodes_give_back_as_much_space_as_one() {
    let mut bad = Vec::new();
    for per_seal in [4, 16] {
        let (_, _, alone) = fill_purge_fill(1, per_seal);
        for nodes in 1..=4 {
            let (live, left, refill) = fill_purge_fill(nodes, per_seal);
            // A tenth over: a filter's false positives may keep a few.
            if left > live + live / 10 || refill < alone * 8 / 10 {
                bad.push(format!(
                    "{nodes} nodes, {per_seal} per seal: {live} live keys, {left} entries \
                     left, then {refill} puts (one node: {alone})"
                ));
            }
        }
    }
    assert!(bad.is_empty(), "space not given back: {bad:#?}");
}
