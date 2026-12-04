//! Blocks over 64 KiB (issue #67, ADR-0045). Restart offsets in a data
//! block, and the offsets an index block ends in, are `u16`. A block
//! larger than 64 KiB used to fill past the last offset a `u16` holds and
//! then fail with `TableTooLarge` on every flush, retry and reopen: the
//! store stopped taking writes. The table writer now seals a data block
//! before its next restart would start past 64 KiB, and ends a table's
//! index before an offset would, so such a shape flushes and compacts like
//! any other.

// A `Db` and a `Compaction` of 128 KiB blocks are built on the stack
// before they are boxed; the tests run on a thread with a stack sized
// for them (`on_big_stack`).
#![allow(clippy::large_stack_frames)]

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, block_on};
use horton::{Config, Progress, WriteBatch};

const B: usize = 128 * 1024;
horton::db_types! {
    block: B, key_max: 16, val_max: 128, memtable_entries: 1024;
    type Db = BigDb;
}

/// Writes `n` entries of 120 bytes (a 7-byte key, a 100-byte value and
/// the 13-byte entry header) in batches of 64: the shape of issue #67.
fn fill(db: &mut BigDb<MemDevice<B>>, from: usize, n: usize) {
    let mut b = Box::new(WriteBatch::<16, 128, 64>::new());
    for i in from..from + n {
        b.put(format!("k{i:06}").as_bytes(), &[b'x'; 100])
            .expect("op");
        if b.len() == 64 || i + 1 == from + n {
            block_on(db.write(&b)).expect("write");
            b.clear();
        }
    }
}

/// Runs `f` on a thread with a stack that fits a `Db` and a `Compaction`
/// of 128 KiB blocks while they are built.
fn on_big_stack(f: fn()) {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(f)
        .expect("spawn")
        .join()
        .expect("test thread");
}

fn new_db() -> Box<BigDb<MemDevice<B>>> {
    let blocks = BigDb::<MemDevice<B>>::MIN_DEVICE_BLOCKS;
    let mut db = Box::new(BigDb::new(
        MemDevice::<B>::new(),
        Config::whole_device(blocks),
    ));
    block_on(db.open()).expect("open");
    db
}

fn reads_back(db: &BigDb<MemDevice<B>>, n: usize) {
    let mut v = [0u8; 128];
    for i in 0..n {
        let got = block_on(db.get(format!("k{i:06}").as_bytes(), &mut v)).expect("get");
        assert_eq!(got, Some(100), "k{i:06}");
        assert!(v[..100].iter().all(|&c| c == b'x'), "k{i:06}");
    }
}

/// Issue #67's repro: 561 entries of 120 bytes put the restart of entry
/// 560 at byte 67,200 of the first data block. The flush seals the block
/// before it instead of failing, and every entry reads back, before and
/// after a reopen.
#[test]
fn a_flush_past_64_kib_of_entries_seals_a_block_instead_of_wedging() {
    on_big_stack(a_flush_past_64_kib_of_entries_seals_a_block_instead_of_wedging_body);
}

fn a_flush_past_64_kib_of_entries_seals_a_block_instead_of_wedging_body() {
    for n in [560, 561, 1024] {
        let mut db = new_db();
        fill(&mut db, 0, n);
        block_on(db.flush()).unwrap_or_else(|e| panic!("n={n}: flush: {e:?}"));
        reads_back(&db, n);
        // The store still takes writes.
        fill(&mut db, n, 1);
        reads_back(&db, n + 1);
        let dev = (*db).into_device();
        let blocks = BigDb::<MemDevice<B>>::MIN_DEVICE_BLOCKS;
        let mut db = Box::new(BigDb::new(dev, Config::whole_device(blocks)));
        block_on(db.open()).expect("reopen");
        reads_back(&db, n + 1);
    }
}

/// Flushes and runs compaction to the end; no step may fail.
fn settle(db: &mut BigDb<MemDevice<B>>, c: &mut BigCompaction) {
    block_on(db.flush()).unwrap_or_else(|e| panic!("flush: {e:?}"));
    while db.compaction_pending() {
        while block_on(db.compact_step(c)).unwrap_or_else(|e| panic!("compact: {e:?}"))
            == Progress::More
        {}
    }
}

/// Many memtables in the #67 shape, flushed whenever the memtable or the
/// WAL is full and compacted down: no flush and no compaction step fails,
/// and every key reads back.
#[test]
fn full_memtables_of_large_entries_flush_and_compact() {
    on_big_stack(full_memtables_of_large_entries_flush_and_compact_body);
}

fn full_memtables_of_large_entries_flush_and_compact_body() {
    let mut db = new_db();
    let mut c = Box::new(BigCompaction::new());
    let n = 6000;
    let mut b = Box::new(WriteBatch::<16, 128, 64>::new());
    for i in 0..n {
        b.put(format!("k{i:06}").as_bytes(), &[b'x'; 100])
            .expect("op");
        if b.len() == 64 || i + 1 == n {
            match block_on(db.write(&b)) {
                Ok(_) => {}
                Err(
                    horton::Error::WalFull | horton::Error::TableFull | horton::Error::ArenaFull,
                ) => {
                    settle(&mut db, &mut c);
                    block_on(db.write(&b)).expect("write after flush");
                }
                Err(e) => panic!("write: {e:?}"),
            }
            b.clear();
        }
    }
    settle(&mut db, &mut c);
    reads_back(&db, n);
}

horton::db_types! {
    block: B, key_max: 16, val_max: 128, memtable_entries: 1024;
    type Compaction = BigCompaction;
}

/// A differential run at one block size: random puts (values of 1 to
/// `val_max` bytes), deletes and range deletes against a `BTreeMap`,
/// with flushes and compaction to the end, checked with point reads and
/// forward and reverse scans.
macro_rules! differential {
    ($name:ident, $block:expr, $seed:expr) => {
        mod $name {
        use super::*;
        #[test]
        fn $name() {
            on_big_stack(body);
        }

        fn body() {
            const BL: usize = $block;
            horton::db_types! {
                block: BL, key_max: 16, val_max: 500, memtable_entries: 512;
                type Db = D; type Scan = S; type RevScan = R; type Compaction = C;
            }
            let blocks = D::<MemDevice<BL>>::MIN_DEVICE_BLOCKS;
            let mut db = Box::new(D::new(MemDevice::<BL>::new(), Config::whole_device(blocks)));
            block_on(db.open()).expect("open");
            let mut c = Box::new(C::new());
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut rng = Lcg::new($seed);
            let key = |i: usize| format!("k{i:05}").into_bytes();
            // Runs one write; when the memtable or the WAL is full, flushes,
            // compacts to the end and runs it again.
            macro_rules! op {
                ($what:literal, $e:expr) => {
                    match block_on($e) {
                        Ok(_) => {}
                        Err(
                            horton::Error::WalFull
                            | horton::Error::TableFull
                            | horton::Error::ArenaFull,
                        ) => {
                            block_on(db.flush()).expect("flush");
                            while db.compaction_pending() {
                                while block_on(db.compact_step(&mut c)).expect("compact")
                                    == Progress::More
                                {}
                            }
                            block_on($e).expect($what);
                        }
                        Err(e) => panic!("{}: {e:?}", $what),
                    }
                };
            }
            for round in 0..8 {
                for _ in 0..500 {
                    let k = key(rng.next_bounded(1500));
                    match rng.next_bounded(20) {
                        0 => {
                            op!("delete", db.delete(&k));
                            model.remove(&k);
                        }
                        1 => {
                            let end = key(rng.next_bounded(1500));
                            if k < end {
                                op!("delete_range", db.delete_range(&k, &end));
                                let gone: Vec<_> =
                                    model.range(k.clone()..end).map(|(k, _)| k.clone()).collect();
                                for g in gone {
                                    model.remove(&g);
                                }
                            }
                        }
                        _ => {
                            let len = 1 + rng.next_bounded(500);
                            #[allow(clippy::cast_possible_truncation)]
                            let v: Vec<u8> = (0..len).map(|j| (j * 7 + len) as u8).collect();
                            op!("put", db.put(&k, &v));
                            model.insert(k, v);
                        }
                    }
                }
                block_on(db.flush()).unwrap_or_else(|e| panic!("round {round}: flush: {e:?}"));
                while db.compaction_pending() {
                    while block_on(db.compact_step(&mut c))
                        .unwrap_or_else(|e| panic!("round {round}: compact: {e:?}"))
                        == Progress::More
                    {}
                }
            }
            let mut v = vec![0u8; 500];
            for i in 0..1500 {
                let k = key(i);
                let got = block_on(db.get(&k, &mut v)).expect("get");
                assert_eq!(got.map(|n| v[..n].to_vec()), model.get(&k).cloned(), "get {i}");
            }
            let mut kb = [0u8; 16];
            let mut fwd = Vec::new();
            let mut scan = S::new(&db);
            block_on(scan.seek(b"", None, u64::MAX)).expect("seek");
            while let Some((kl, vl)) = block_on(scan.next(&mut kb, &mut v)).expect("next") {
                fwd.push((kb[..kl].to_vec(), v[..vl].to_vec()));
            }
            let want: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            assert!(fwd == want, "forward scan: {} entries, model {}", fwd.len(), want.len());
            let mut rev = Vec::new();
            let mut scan = R::new(&db);
            block_on(scan.seek_prev(b"\xff", None, u64::MAX)).expect("seek_prev");
            while let Some((kl, vl)) = block_on(scan.prev(&mut kb, &mut v)).expect("prev") {
                rev.push((kb[..kl].to_vec(), v[..vl].to_vec()));
            }
            rev.reverse();
            assert!(rev == want, "reverse scan: {} entries, model {}", rev.len(), want.len());
        }
        }
    };
}

differential!(differential_at_64_kib_blocks, 64 * 1024, 1);
differential!(differential_at_65_540_byte_blocks, 65_540, 2);
differential!(differential_at_67_400_byte_blocks, 67_400, 3);
differential!(differential_at_128_kib_blocks, 128 * 1024, 4);
