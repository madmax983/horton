//! An L0 job whose range tombstones outgrow one slot (issue #82,
//! ADR-0048). A job budgets one output slot for the merged range-tombstone
//! section of all its inputs, with clipping slack. Slots are sized for one
//! flush, so at `MIN_DEVICE_BLOCKS` a merge of four L0 tables of long-key
//! tombstones did not fit: `compact_step` failed with `TableTooLarge` on
//! every step, `flush` answered `NeedsCompaction`, and the store took no
//! more writes. The job now falls back to fewer of the oldest L0 tables.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error, Progress};

horton::db_types! {
    block: 4096, key_max: 200, val_max: 64, memtable_entries: 32;
    type Db = LongKeys;
    type Compaction = LongKeysC;
}

type Store = Box<LongKeys<MemDevice<4096>>>;

fn open(dev: MemDevice<4096>, blocks: u64) -> Store {
    let mut db = Box::new(LongKeys::new(dev, Config::whole_device(blocks)));
    block_on(db.open()).expect("open");
    db
}

/// A 200-byte key: `m`, padding, then `i` in 6 digits.
fn bound(i: usize) -> Vec<u8> {
    let mut k = vec![b'm'; 194];
    k.extend_from_slice(format!("{i:06}").as_bytes());
    k
}

/// Compacts until nothing is pending; no step may fail.
fn settle(db: &mut Store, c: &mut LongKeysC) {
    while db.compaction_pending() {
        while block_on(db.compact_step(c)).unwrap_or_else(|e| panic!("compact: {e:?}"))
            == Progress::More
        {}
    }
}

/// Flushes, compacting first when level 0 is full.
fn flush(db: &mut Store, c: &mut LongKeysC) {
    loop {
        match block_on(db.flush()) {
            Ok(()) => return,
            Err(Error::NeedsCompaction) => settle(db, c),
            Err(e) => panic!("flush: {e:?}"),
        }
    }
}

/// Puts `key`, flushing whenever the store asks.
fn put(db: &mut Store, c: &mut LongKeysC, key: &[u8], val: &[u8]) {
    loop {
        match block_on(db.put(key, val)) {
            Ok(_) => return,
            Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => flush(db, c),
            Err(e) => panic!("put: {e:?}"),
        }
    }
}

/// Issue #82's repro: four flushes of 7 disjoint long-key range deletes
/// fill level 0, then compaction must run, and the store must keep
/// taking writes, before and after a reopen.
fn repro(blocks: u64) {
    let mut c = Box::new(LongKeysC::new());
    let mut db = open(MemDevice::new(), blocks);
    block_on(db.put(b"0live", b"v")).expect("put");
    for round in 0..4 {
        for j in 0..7 {
            let i = round * 7 + j;
            block_on(db.delete_range(&bound(2 * i), &bound(2 * i + 1))).expect("delete_range");
        }
        block_on(db.flush()).unwrap_or_else(|e| panic!("{blocks} blocks, flush {round}: {e:?}"));
    }
    settle(&mut db, &mut c);
    let check = |db: &Store| {
        let mut v = [0u8; 64];
        assert_eq!(block_on(db.get(b"0live", &mut v)).expect("get"), Some(1));
        for i in 0..4 * 7 {
            assert_eq!(
                block_on(db.get(&bound(2 * i), &mut v)).expect("get"),
                None,
                "{i}"
            );
        }
        db.check_invariants().expect("invariants");
    };
    check(&db);
    let dev = db.into_device();
    let mut db = open(dev, blocks);
    check(&db);
    // And it keeps taking writes.
    for i in 0..200 {
        put(&mut db, &mut c, &bound(1000 + i), b"new");
    }
    flush(&mut db, &mut c);
    settle(&mut db, &mut c);
    check(&db);
}

#[test]
fn an_l0_job_of_long_tombstones_runs_at_the_minimum_device() {
    repro(LongKeys::<MemDevice<4096>>::MIN_DEVICE_BLOCKS);
}

/// The issue's device-size sweep: it failed up to `MIN + 32` blocks.
#[test]
fn an_l0_job_of_long_tombstones_runs_at_every_device_size() {
    let min = LongKeys::<MemDevice<4096>>::MIN_DEVICE_BLOCKS;
    for extra in [16, 32, 64] {
        repro(min + extra);
    }
}
