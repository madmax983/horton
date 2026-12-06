//! Rdel blocks of 32,768 or more range tombstones (issue #79, ADR-0046).
//! An rdel block ends in a `u16` entry count, and the reader treats bit 15
//! as corruption because rdel blocks are never compressed. The writer used
//! to pack tombstones by bytes alone, so a block of 512 KiB or more could
//! take 32,768 of the smallest (16-byte) tombstones. Such a flush returned
//! `Ok`, and then every read and every compaction failed with
//! `CorruptBlock`, before and after a reopen. Past 65,535 (2 MiB blocks)
//! the flush itself failed with `TableTooLarge` on every retry: a write
//! wedge. The writer now seals an rdel block at 32,767 entries; the
//! 65,536 case is the `sstable` unit test
//! `rdel_blocks_seal_at_32_767_entries_at_any_block_size`.

// A `Db` of 1 MiB blocks is built on the stack before it is boxed; the
// tests run on a thread with a stack sized for it (`on_big_stack`).
#![allow(clippy::large_stack_frames)]

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Progress, WriteBatch};

const B: usize = 1024 * 1024;
horton::db_types! {
    block: B, key_max: 2, val_max: 4, memtable_entries: 70_000;
    type Db = BigRdelDb;
    type Compaction = BigRdelCompaction;
}

/// Runs `f` on a thread with a stack that fits a `Db` of 1 MiB blocks
/// while it is built.
fn on_big_stack(f: fn()) {
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(f)
        .expect("spawn")
        .join()
        .expect("test thread");
}

fn open(dev: MemDevice<B>) -> Box<BigRdelDb<MemDevice<B>>> {
    let blocks = BigRdelDb::<MemDevice<B>>::MIN_DEVICE_BLOCKS;
    let mut db = Box::new(BigRdelDb::new(dev, Config::whole_device(blocks)));
    block_on(db.open()).expect("open");
    db
}

/// `n` distinct range deletes over 2-byte keys, `[i, i+1)`, in batches of
/// 1,024: 16 bytes each on disk, the smallest a tombstone of these keys
/// gets. `n` stays under `0xFEFF`, so none reaches the live key `ff`.
fn tombstones(db: &mut BigRdelDb<MemDevice<B>>, n: u16) {
    let mut b = Box::new(WriteBatch::<2, 4, 1024>::new());
    for i in 0..n {
        let s = i.to_be_bytes();
        let e = (i + 1).to_be_bytes();
        b.range_delete(&s, &e).expect("op");
        if b.len() == 1024 || i + 1 == n {
            block_on(db.write(&b)).expect("write");
            b.clear();
        }
    }
}

fn live(db: &BigRdelDb<MemDevice<B>>) {
    let mut v = [0u8; 4];
    assert_eq!(block_on(db.get(b"\xff", &mut v)).expect("get"), Some(4));
    assert_eq!(&v, b"live");
    // The put under the first tombstone reads as deleted.
    assert_eq!(block_on(db.get(&[0, 0], &mut v)).expect("get"), None);
}

/// Flushes `n` tombstones and a live key, then checks the key reads back
/// after the flush, after a reopen, and after compaction runs to the end.
fn round_trip(n: u16) {
    let mut db = open(MemDevice::new());
    block_on(db.put(b"\xff", b"live")).expect("put");
    // A put under the first tombstone, older than it.
    block_on(db.put(&[0, 0], b"dead")).expect("put");
    tombstones(&mut db, n);
    block_on(db.flush()).expect("flush");
    live(&db);
    let dev = db.into_device();
    let mut db = open(dev);
    live(&db);
    let mut c = Box::new(BigRdelCompaction::new());
    loop {
        while block_on(db.compact_step(&mut c)).expect("compact") == Progress::More {}
        if !db.compaction_pending() {
            break;
        }
    }
    live(&db);
    db.check_invariants().expect("invariants");
}

/// Issue #79's repro: 32,768 tombstones of 16 bytes fit one 1 MiB block by
/// bytes. The writer seals the block at 32,767 and puts the last one in a
/// second block, so every read still works.
#[test]
fn a_flush_of_32_768_tombstones_stays_readable() {
    on_big_stack(|| round_trip(32_768));
}

/// The boundary below it, unchanged: one block of 32,767.
#[test]
fn a_flush_of_32_767_tombstones_stays_readable() {
    on_big_stack(|| round_trip(32_767));
}

/// Well past the boundary: 50,000 tombstones are 800,000 bytes, one 1 MiB
/// block by bytes, two by count.
#[test]
fn a_flush_of_50_000_tombstones_stays_readable() {
    on_big_stack(|| round_trip(50_000));
}
