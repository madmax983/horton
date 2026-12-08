//! A full memtable's flush fits one index block (issue #81, ADR-0047).
//! A table has one index block, with an entry of `18 + first key` bytes
//! per data block. Nothing tied the memtable's size to it: a memtable of
//! near-maximal entries could need more data blocks than the index names,
//! and its flush failed with `TableTooLarge` on every retry and reopen.
//! The store then took no writes. Every write path now refuses, with
//! `TableFull`, an entry that would take the flush past one index block,
//! so the caller flushes first.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error, GroupOp, Progress, WriteBatch};

// The smallest shape, every knob at its default (the README quick-start
// is 4096/64/256).
horton::db_types! { block: 512, key_max: 16, val_max: 64; type Db = Quick; type Compaction = QuickC; }
// Issue #81's first shape.
horton::db_types! { block: 512, key_max: 24, val_max: 64; type Db = Long; type Compaction = LongC; }
// Issue #81's 4 KiB shape.
horton::db_types! {
    block: 4096, key_max: 100, val_max: 28, memtable_entries: 1024;
    type Db = Wide;
    type Compaction = WideC;
}

macro_rules! open {
    ($ty:ident, $b:literal, $mul:literal) => {{
        let blocks = $ty::<MemDevice<$b>>::MIN_DEVICE_BLOCKS * $mul;
        let mut db = Box::new($ty::new(
            MemDevice::<$b>::new(),
            Config::whole_device(blocks),
        ));
        block_on(db.open()).expect("open");
        db
    }};
}

/// A full-length key: `prefix` and `i`, zero-padded to `len` bytes.
fn key(i: usize, len: usize) -> Vec<u8> {
    let mut k = format!("k{i}").into_bytes();
    k.resize(len, b'.');
    k
}

/// How a test writes one full-length entry.
#[derive(Clone, Copy, Debug)]
enum Path {
    Put,
    Ttl,
    Batch,
    Group,
}

/// Writes `n` full-length entries along `path`, flushing whenever the
/// store asks (`TableFull`, `ArenaFull`, `WalFull`). No flush may fail.
/// Returns the flushes it took.
macro_rules! fill {
    ($db:expr, $c:ident, $k:literal, $v:literal, $n:expr, $path:expr) => {{
        let db = &mut $db;
        let mut c = Box::new($c::new());
        // Flushes, compacting first whenever level 0 is full.
        macro_rules! flush {
            ($at:expr) => {
                loop {
                    match block_on(db.flush()) {
                        Ok(()) => break,
                        Err(Error::NeedsCompaction) => {
                            while block_on(db.compact_step(&mut c))
                                .unwrap_or_else(|e| panic!("{:?} compact {}: {e:?}", $path, $at))
                                == Progress::More
                            {}
                        }
                        Err(e) => panic!("{:?} flush {}: {e:?}", $path, $at),
                    }
                }
            };
        }
        let mut flushes = 0;
        for i in 0..$n {
            let k = key(i, $k);
            let v = [b'v'; $v];
            loop {
                let r = match $path {
                    Path::Put => block_on(db.put(&k, &v)).map(|_| ()),
                    Path::Ttl => block_on(db.put_with_ttl(&k, &v, u64::MAX - 1)).map(|_| ()),
                    Path::Batch => {
                        let mut b = WriteBatch::<$k, $v, 1>::new();
                        b.put_ttl(&k, &v, u64::MAX - 1).expect("op");
                        block_on(db.write(&b)).map(|_| ())
                    }
                    Path::Group => {
                        let op = [GroupOp::put_ttl(&k, &v, u64::MAX - 1)];
                        block_on(db.write_group(&[&op])).map(|_| ())
                    }
                };
                match r {
                    Ok(()) => break,
                    Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
                        flush!(format!("after {i}"));
                        flushes += 1;
                    }
                    Err(e) => panic!("{:?} write {i}: {e:?}", $path),
                }
            }
        }
        flush!("last");
        let mut out = [0u8; $v];
        for i in 0..$n {
            let got = block_on(db.get(&key(i, $k), &mut out)).expect("get");
            assert_eq!(got, Some($v), "{:?} key {i}", $path);
        }
        flushes
    }};
}

/// The smallest shape wedged on 64 full-length TTL puts: 101 bytes
/// each, 4 to a block, 16 blocks against an index block that names 14.
/// Each write path now asks for a flush in time, on every path.
#[test]
fn the_smallest_shape_flushes_full_length_ttl_puts() {
    for path in [Path::Put, Path::Ttl, Path::Batch, Path::Group] {
        let mut db = open!(Quick, 512, 4);
        let flushes = fill!(db, QuickC, 16, 64, 200, path);
        assert!(flushes >= 3, "{path:?}: {flushes} flushes");
    }
}

/// Issue #81's repro: 49 puts of 24-byte keys and 64-byte values at
/// 512-byte blocks. The 49th asks for a flush instead of being accepted
/// into a memtable that can never flush.
#[test]
fn issue_81_shape_asks_for_a_flush_before_it_wedges() {
    let mut db = open!(Long, 512, 1);
    let mut accepted = 0;
    for i in 0..49 {
        match block_on(db.put(&key(i, 24), &[b'v'; 64])) {
            Ok(_) => accepted += 1,
            Err(Error::TableFull) => break,
            Err(e) => panic!("put {i}: {e:?}"),
        }
    }
    assert!(accepted < 49, "accepted {accepted}");
    block_on(db.flush()).expect("flush");
    // And it keeps taking writes, flush after flush.
    for path in [Path::Put, Path::Ttl, Path::Batch, Path::Group] {
        fill!(db, LongC, 24, 64, 150, path);
    }
}

/// A batch that no empty memtable could flush is `BatchTooLarge`, not a
/// `TableFull` that no flush answers.
#[test]
fn a_batch_too_large_for_one_flush_is_batch_too_large() {
    let mut db = open!(Long, 512, 1);
    let mut b = Box::new(WriteBatch::<24, 64, 64>::new());
    for i in 0..60 {
        b.put(&key(i, 24), &[b'v'; 64]).expect("op");
    }
    assert!(matches!(
        block_on(db.write(&b)),
        Err(Error::BatchTooLarge { .. })
    ));
    let keys: Vec<Vec<u8>> = (0..60).map(|i| key(i, 24)).collect();
    let ops: Vec<GroupOp<'_>> = keys.iter().map(|k| GroupOp::put(k, &[b'v'; 64])).collect();
    assert!(matches!(
        block_on(db.write_group(&[&ops])),
        Err(Error::BatchTooLarge { .. })
    ));
    // Nothing landed.
    let mut out = [0u8; 64];
    assert_eq!(block_on(db.get(&key(0, 24), &mut out)).expect("get"), None);
}

/// Issue #81's 4 KiB shape wedged at 953 full-length entries.
#[test]
fn issue_81_wide_shape_flushes_every_memtable() {
    let mut db = open!(Wide, 4096, 32);
    fill!(db, WideC, 100, 28, 3000, Path::Put);
}
