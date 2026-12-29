//! Tombstones and other nodes' tables (issue #125, ADR-0070).
//!
//! A bottommost tombstone may drop only when no older table of another
//! node holds a key it covers. That used to be judged by the oldest wall
//! over the job's whole range, so one quiet foreign table inside the
//! range kept every tombstone, until they filled the region. Now the
//! merge looks the key up. These tests hold both sides: space comes back
//! past a quiet foreign table, and a tombstone that does hide a foreign
//! version stays.

mod common;

use core::task::{Context, Poll};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use common::{Lcg, MemDevice, block_on};
use horton::{BlockDevice, Config, Detached, Error, Lane};

mod wide {
    horton::db_types! {
        block: 512, key_max: 24, val_max: 64;
        pub type Db = S;
        pub type Compaction = C;
    }
}

/// As few merge cursors as the shape allows: a full level-0 job leaves
/// none to look in foreign tables with.
mod narrow {
    horton::db_types! {
        block: 512, key_max: 24, val_max: 64, levels: 3,
        tables_per_level: 4, compaction_cursors: 5;
        pub type Db = S;
        pub type Compaction = C;
    }
}

/// Two tables a level: small levels fill fast, so two lanes often have a
/// job each while other nodes' tables lie in both ranges.
mod small_levels {
    horton::db_types! {
        block: 512, key_max: 24, val_max: 64, levels: 5, tables_per_level: 2;
        pub type Db = S;
        pub type Compaction = C;
    }
}

/// UUID-like keys spread over the key space.
fn spread(i: u64) -> Vec<u8> {
    format!("{:016x}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)).into_bytes()
}

macro_rules! settle {
    ($db:expr, $c:expr) => {
        let mut steps = 0;
        while $db.compaction_pending() {
            steps += 1;
            assert!(steps < 20_000, "compaction never settles");
            match block_on($db.compact_step(&mut *$c)) {
                Ok(_) => {}
                Err(Error::RegionFull) => break,
                Err(e) => panic!("compact: {e:?}"),
            }
        }
    };
}

/// Flushes with the README recovery loop, stamps the table, compacts.
macro_rules! seal {
    ($db:expr, $c:expr, $node:expr, $wall:expr) => {{
        let mut flushed = block_on($db.flush());
        if flushed.is_err() {
            $db.request_compaction(0).unwrap();
            settle!($db, $c);
            flushed = block_on($db.flush());
        }
        if flushed.is_ok() {
            if let Some(t) = $db.level_tables(0).unwrap().last().copied()
                && t.node_id == 0
            {
                assert!(block_on($db.stamp_table(t.id, $node, $wall)).unwrap());
            }
            settle!($db, $c);
        }
        flushed
    }};
}

/// Writes `$op`, sealing first when the log or the memtable is full.
macro_rules! write {
    ($db:expr, $c:expr, $node:expr, $wall:expr, $op:expr) => {
        match block_on($op) {
            Err(Error::WalFull | Error::TableFull | Error::ArenaFull) => {
                seal!($db, $c, $node, $wall)
                    .unwrap_or_else(|e| panic!("wall {}: {e:?}, {} entries", $wall, entries!($db)));
                block_on($op).unwrap()
            }
            r => r.unwrap(),
        }
    };
}

macro_rules! entries {
    ($db:expr) => {
        (0..8)
            .filter_map(|l| $db.level_tables(l))
            .flatten()
            .map(|t| u64::from(t.entry_count))
            .sum::<u64>()
    };
}

/// Node 1 seals `$quiet` once and goes quiet. Node 2 then keeps a rolling
/// window of 50 live keys for `$ops` puts. Checks that every seal lands,
/// that reads are right, and how many entries a last purge leaves.
macro_rules! rolling_window {
    ($m:ident, $quiet:expr, $ops:expr) => {{
        let quiet: Vec<Vec<u8>> = $quiet;
        let blocks = $m::S::<MemDevice<512>>::MIN_DEVICE_BLOCKS * 2;
        let mut db = Box::new($m::S::new(
            MemDevice::<512>::new(),
            Config::whole_device(blocks),
        ));
        block_on(db.open()).unwrap();
        let mut c = Box::new($m::C::new());
        for k in &quiet {
            write!(db, c, 1, 1000, db.put(k, b"q"));
        }
        seal!(db, c, 1, 1000).unwrap();
        for i in 0..$ops {
            write!(db, c, 2, 1001 + i, db.put(&spread(i), &[b'v'; 40]));
            if i >= 50 {
                write!(db, c, 2, 1001 + i, db.delete(&spread(i - 50)));
            }
            if i % 8 == 7 {
                seal!(db, c, 2, 1001 + i)
                    .unwrap_or_else(|e| panic!("op {i}: {e:?}, {} entries", entries!(db)));
            }
        }
        // Twice: a job without a spare cursor leaves its tombstones to
        // the next one.
        for _ in 0..2 {
            db.request_compaction(0).unwrap();
            settle!(db, c);
        }
        db.check_invariants().unwrap();
        let mut buf = [0u8; 64];
        for i in 0..$ops {
            let got = block_on(db.get(&spread(i), &mut buf)).unwrap();
            assert_eq!(got.is_some(), i + 50 >= $ops, "key {i}");
        }
        for k in &quiet {
            assert_eq!(block_on(db.get(k, &mut buf)).unwrap(), Some(1));
        }
        assert_eq!(entries!(db), 50 + quiet.len() as u64, "dead entries kept");
    }};
}

/// The issue's repro: two adjacent keys in the middle of the range.
#[test]
fn a_quiet_foreign_table_inside_the_range_does_not_wedge() {
    let quiet = vec![b"8000000000000000".to_vec(), b"8000000000000001".to_vec()];
    rolling_window!(wide, quiet, 4000u64);
}

/// The quiet table's keys lie all over the range, so its bounds rule
/// nothing out.
#[test]
fn a_quiet_foreign_table_across_the_range_does_not_wedge() {
    let quiet = (0..20).map(|i| spread(1 << 40 | i)).collect();
    rolling_window!(wide, quiet, 4000u64);
}

/// The same with no spare cursor in a full level-0 job.
#[test]
fn a_quiet_foreign_table_does_not_wedge_a_shape_with_few_cursors() {
    let quiet = (0..20).map(|i| spread(1 << 40 | i)).collect();
    rolling_window!(narrow, quiet, 4000u64);
}

/// Range tombstones obey the same gate: they drop unless a quiet foreign
/// table holds a key in their range.
#[test]
fn range_tombstones_drop_past_a_quiet_foreign_table() {
    use wide::{C, S};
    let blocks = S::<MemDevice<512>>::MIN_DEVICE_BLOCKS * 2;
    let mut db = Box::new(S::new(
        MemDevice::<512>::new(),
        Config::whole_device(blocks),
    ));
    block_on(db.open()).unwrap();
    let mut c = Box::new(C::new());
    let key = |i: u32| format!("k{i:06}").into_bytes();
    // Between the ranges node 2 deletes, and at both ends of them all.
    block_on(db.put(b"a", b"q")).unwrap();
    block_on(db.put(b"k001000x", b"q")).unwrap();
    block_on(db.put(b"z", b"q")).unwrap();
    seal!(db, c, 1, 1000).unwrap();
    let batches = 1500u32;
    for b in 0..batches {
        let at = b * 4;
        for i in at..at + 4 {
            write!(db, c, 2, 1001 + u64::from(b), db.put(&key(i), &[b'v'; 40]));
        }
        seal!(db, c, 2, 1001 + u64::from(b)).unwrap_or_else(|e| panic!("batch {b}: {e:?}"));
        block_on(db.delete_range(&key(at), &key(at + 4))).unwrap();
    }
    seal!(db, c, 2, 1 << 30).unwrap();
    db.request_compaction(0).unwrap();
    settle!(db, c);
    let mut buf = [0u8; 64];
    for i in 0..batches * 4 {
        assert_eq!(block_on(db.get(&key(i), &mut buf)).unwrap(), None);
    }
    // Only [k001000, k001004) covers a quiet key, and hides it.
    assert_eq!(block_on(db.get(b"k001000x", &mut buf)).unwrap(), None);
    assert_eq!(block_on(db.get(b"a", &mut buf)).unwrap(), Some(1));
    assert_eq!(entries!(db), 3);
    let rdel_blocks: u32 = (0..8)
        .filter_map(|l| db.level_tables(l))
        .flatten()
        .map(|t| t.rdel_blocks)
        .sum();
    assert_eq!(rdel_blocks, 1, "one tombstone still hides a key");
}

/// One device behind any number of handles.
#[derive(Clone)]
struct Shared(Rc<RefCell<MemDevice<512>>>);

impl BlockDevice for Shared {
    type Error = core::convert::Infallible;
    const BLOCK: usize = 512;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.0.borrow().poll_read_block(cx, id, buf)
    }
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.0.borrow_mut().poll_write_block(cx, id, buf)
    }
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.borrow_mut().poll_flush(cx)
    }
}

/// How a differential run drives compaction.
#[derive(Clone, Copy, Debug)]
enum Drive {
    /// `compact_step`.
    Step,
    /// Two lanes in turn, merging detached on manifest copies as old as
    /// the lane's last `compact_step_in`.
    Lanes,
}

/// Nodes write the *same* keys, one node after another at rising walls,
/// so the last write wins and an exact model holds. A tombstone dropped
/// while an older node's table still holds its key brings that value
/// back; every key is read after every round.
#[allow(clippy::too_many_lines)] // One harness, read top to bottom.
fn colliding(seed: u64, drive: Drive) {
    use small_levels::{C, S};
    const POOL: u64 = 120;
    let mut rng = Lcg::new(seed);
    let config = Config::whole_device(S::<Shared>::MIN_DEVICE_BLOCKS * 3);
    let mut dev = Shared(Rc::new(RefCell::new(MemDevice::new())));
    let mut db = Box::new(S::new(dev.clone(), config));
    block_on(db.open()).unwrap();
    let mut lanes = [Box::new(C::new()), Box::new(C::new())];
    let mut copies = [*db.manifest(), *db.manifest()];
    // A request aborts the jobs in flight: a detached merge must not go on
    // before the lane's next `compact_step_in`.
    let mut in_place = [true; 2];
    let mut model: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let key = |i: u64| format!("key{i:05}").into_bytes();
    // One turn of one lane, as a host with a thread per lane takes it.
    macro_rules! turn {
        ($l:expr) => {{
            let l: usize = $l;
            let lane = [Lane::First, Lane::Second][l];
            let merged = if in_place[l] && lanes[l].wants_merge() {
                block_on(lanes[l].merge_detached(&mut dev, &copies[l])).unwrap()
            } else {
                Detached::NeedsDb
            };
            if merged == Detached::NeedsDb {
                match block_on(db.compact_step_in(lane, &mut lanes[l])) {
                    Ok(_) | Err(Error::RegionFull) => {}
                    Err(e) => panic!("seed {seed} {drive:?}: compact {e:?}"),
                }
                copies[l] = *db.manifest();
                in_place[l] = true;
                db.check_invariants().unwrap();
            }
        }};
    }
    for round in 0..160u64 {
        // Four nodes, forty rounds each: an older node never writes again.
        let node = 4 - u32::try_from(round / 40).unwrap();
        if round % 40 == 0 {
            // The node's own flushes carry its id, so stamping their wall
            // aborts no job in flight.
            *db = S::new(dev.clone(), config.with_node_id(node));
            block_on(db.open()).unwrap();
            in_place = [false; 2];
        }
        // As many writes as the log takes; a refused one changed nothing.
        for _ in 0..12 {
            let i = rng.next_bounded(usize::try_from(POOL).unwrap()) as u64;
            let kind = rng.next_bounded(8);
            let end = i + 1 + rng.next_bounded(6) as u64;
            let v = format!("r{round:<40}").into_bytes();
            let wrote = match kind {
                0..=2 => block_on(db.delete(&key(i))).map(drop),
                3 => block_on(db.delete_range(&key(i), &key(end))).map(drop),
                _ => block_on(db.put(&key(i), &v)).map(drop),
            };
            match (wrote, kind) {
                (Err(Error::WalFull | Error::TableFull | Error::ArenaFull), _) => break,
                (Err(e), _) => panic!("seed {seed} {drive:?} round {round}: write {e:?}"),
                (Ok(()), 0..=2) => {
                    model.remove(&i);
                }
                (Ok(()), 3) => model.retain(|&k, _| k < i || k >= end),
                (Ok(()), _) => {
                    model.insert(i, v);
                }
            }
        }
        let mut tries = 0;
        while let Err(e) = block_on(db.flush()) {
            tries += 1;
            assert!(tries < 2000, "seed {seed} {drive:?} round {round}: {e:?}");
            match drive {
                Drive::Step => {
                    let _ = block_on(db.compact_step(&mut lanes[0]));
                }
                Drive::Lanes => turn!(tries % 2),
            }
        }
        let t = *db.level_tables(0).unwrap().last().unwrap();
        // One wall per node: merges raise no version over another node's.
        let wall = 1000 + round / 40;
        assert!(block_on(db.stamp_table(t.id, node, wall)).unwrap());
        if rng.next_bounded(5) == 0 {
            db.request_compaction(0).unwrap();
            in_place = [false; 2];
        }
        match drive {
            Drive::Step => {
                settle!(db, lanes[0]);
            }
            Drive::Lanes => {
                for _ in 0..rng.next_bounded(60) {
                    turn!(rng.next_bounded(2));
                }
            }
        }
        db.check_invariants().unwrap();
        let mut buf = [0u8; 64];
        for i in 0..POOL + 6 {
            let got = block_on(db.get(&key(i), &mut buf)).unwrap();
            assert_eq!(
                got.map(|n| buf[..n].to_vec()).as_ref(),
                model.get(&i),
                "seed {seed} {drive:?} round {round}: key {i}"
            );
        }
    }
}

/// `n` seeds from `first`, or `FOREIGN_SEEDS` of them. A debug build
/// runs two: it takes some thirty times as long.
fn seeds(first: u64, n: u64) -> core::ops::Range<u64> {
    let n = std::env::var("FOREIGN_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(if cfg!(debug_assertions) { 2 } else { n });
    first..first + n
}

#[test]
fn colliding_nodes_never_bring_a_deleted_value_back() {
    for seed in seeds(0, 50) {
        colliding(seed, Drive::Step);
    }
}

#[test]
fn colliding_nodes_in_two_detached_lanes_never_bring_a_deleted_value_back() {
    for seed in seeds(100, 100) {
        colliding(seed, Drive::Lanes);
    }
}

/// A node that never stamps its own flushes (wall 0) still gets its space
/// back beside another node's table: a stamp could still raise its
/// tombstones over that table (ADR-0076), so each is looked up.
#[test]
fn an_unstamped_node_gives_space_back_beside_a_foreign_table() {
    use wide::{C, S};
    let config = Config::whole_device(S::<Shared>::MIN_DEVICE_BLOCKS * 2);
    let dev = Shared(Rc::new(RefCell::new(MemDevice::new())));
    let mut c = Box::new(C::new());
    let mut db = Box::new(S::new(dev.clone(), config));
    block_on(db.open()).unwrap();
    for i in 0..10 {
        block_on(db.put(&spread(1 << 40 | i), b"q")).unwrap();
    }
    seal!(db, c, 1, 1000).unwrap();
    *db = S::new(dev, config.with_node_id(2));
    block_on(db.open()).unwrap();
    for i in 0..4000u64 {
        write!(db, c, 2, 0, db.put(&spread(i), &[b'v'; 40]));
        if i >= 50 {
            write!(db, c, 2, 0, db.delete(&spread(i - 50)));
        }
        if i % 8 == 7 {
            seal!(db, c, 2, 0).unwrap_or_else(|e| panic!("op {i}: {e:?}"));
        }
    }
    db.request_compaction(0).unwrap();
    settle!(db, c);
    assert_eq!(entries!(db), 60);
}
