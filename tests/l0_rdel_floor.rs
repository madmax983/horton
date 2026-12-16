//! A slot too small for compaction's own floor (issue #107, ADR-0068).
//!
//! `MIN_SLOT_BLOCKS` sized a slot for one flush. A compaction output also
//! needs its full-length bloom, index and footer, one key's worst case,
//! and a block for the range tombstones that reach into it. For shapes
//! with a small memtable that floor came to 6 blocks against a 5-block
//! flush bound, so at `MIN_DEVICE_BLOCKS` the first L0 job holding a range
//! tombstone failed `TableTooLarge` on every step, `flush` answered
//! `NeedsCompaction`, and the store took no more writes, across reopens.
//! The ESP32-S3 profile was one such shape. `MIN_SLOT_BLOCKS` now counts
//! the compaction floor too.

mod common;

use common::{MemDevice, block_on};
use horton::profile::{Esp32S3Compaction, Esp32S3Db};
use horton::{Config, Error, Progress};

horton::db_types! {
    block: 4096, key_max: 16, val_max: 16, memtable_entries: 16;
    type Db = Tiny;
    type Compaction = TinyC;
}

horton::db_types! {
    block: 4096, key_max: 24, val_max: 48, memtable_entries: 4;
    type Db = Mem4;
    type Compaction = Mem4C;
}

horton::db_types! {
    block: 4096, key_max: 24, val_max: 48, memtable_entries: 24;
    type Db = Mem24;
    type Compaction = Mem24C;
}

/// Issue #107's steps, for one shape at `blocks`: a range delete, then
/// three one-key flushes fill level 0. Every compaction step must
/// succeed, and the store must keep taking writes before and after a
/// reopen.
macro_rules! repro {
    ($db:ident, $c:ident, $blocks:expr) => {{
        let blocks: u64 = $blocks;
        let open = |dev: MemDevice<4096>| {
            let mut db = Box::new($db::new(dev, Config::whole_device(blocks)));
            block_on(db.open()).unwrap_or_else(|e| panic!("{blocks} blocks, open: {e:?}"));
            db
        };
        let mut c = Box::new($c::new());
        let mut db = open(MemDevice::new());
        let settle = |db: &mut Box<$db<MemDevice<4096>>>, c: &mut $c| {
            while db.compaction_pending() {
                while block_on(db.compact_step(c))
                    .unwrap_or_else(|e| panic!("{blocks} blocks, compact: {e:?}"))
                    == Progress::More
                {}
            }
        };
        let flush = |db: &mut Box<$db<MemDevice<4096>>>, c: &mut $c| loop {
            match block_on(db.flush()) {
                Ok(()) => return,
                Err(Error::NeedsCompaction) => settle(db, c),
                Err(e) => panic!("{blocks} blocks, flush: {e:?}"),
            }
        };
        block_on(db.put(b"a0", b"gone")).expect("put");
        block_on(db.delete_range(b"a", b"b")).expect("delete_range");
        flush(&mut db, &mut c);
        for k in [b"k1", b"k2", b"k3"] {
            block_on(db.put(k, b"v")).expect("put");
            flush(&mut db, &mut c);
        }
        settle(&mut db, &mut c);
        block_on(db.put(b"k4", b"v")).expect("put");
        flush(&mut db, &mut c);
        let check = |db: &Box<$db<MemDevice<4096>>>| {
            let mut v = [0u8; 16];
            assert_eq!(block_on(db.get(b"a0", &mut v)).expect("get"), None);
            for k in [b"k1", b"k2", b"k3", b"k4"] {
                assert_eq!(block_on(db.get(k, &mut v)).expect("get"), Some(1));
            }
            db.check_invariants().expect("invariants");
        };
        check(&db);
        let mut db = open(db.into_device());
        check(&db);
        // More range deletes over data already below level 0, and the
        // store keeps compacting them.
        for round in 0..24u8 {
            let lo = [b'k', b'0' + round % 10];
            let hi = [b'k', b'0' + round % 10 + 1];
            // Each write is retried after a flush whenever the store
            // asks for one.
            for put in [false, true] {
                loop {
                    let r = if put {
                        block_on(db.put(&[b'm', round], b"v")).map(|_| ())
                    } else {
                        block_on(db.delete_range(&lo, &hi)).map(|_| ())
                    };
                    match r {
                        Ok(()) => break,
                        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
                            flush(&mut db, &mut c);
                        }
                        Err(e) => panic!("{blocks} blocks, write: {e:?}"),
                    }
                }
            }
            flush(&mut db, &mut c);
        }
        settle(&mut db, &mut c);
        db.check_invariants().expect("invariants");
    }};
}

#[test]
fn the_esp32s3_profile_compacts_a_range_delete_at_its_minimum_device() {
    let min = Esp32S3Db::<MemDevice<4096>>::MIN_DEVICE_BLOCKS;
    repro!(Esp32S3Db, Esp32S3Compaction, min);
}

/// The issue's sweep: every size from the minimum up past the old 5-block
/// slot boundary.
#[test]
fn the_esp32s3_profile_compacts_a_range_delete_at_every_small_device() {
    let min = Esp32S3Db::<MemDevice<4096>>::MIN_DEVICE_BLOCKS;
    for blocks in min..min + 24 {
        repro!(Esp32S3Db, Esp32S3Compaction, blocks);
    }
}

#[test]
fn small_memtable_shapes_compact_a_range_delete_at_their_minimum_device() {
    repro!(Tiny, TinyC, Tiny::<MemDevice<4096>>::MIN_DEVICE_BLOCKS);
    repro!(Mem4, Mem4C, Mem4::<MemDevice<4096>>::MIN_DEVICE_BLOCKS);
    repro!(Mem24, Mem24C, Mem24::<MemDevice<4096>>::MIN_DEVICE_BLOCKS);
}

/// The minimum is still the minimum: one block less is refused at open,
/// never opened into a slot compaction cannot use.
#[test]
fn one_block_below_the_minimum_is_refused() {
    let min = Esp32S3Db::<MemDevice<4096>>::MIN_DEVICE_BLOCKS;
    let mut db = Box::new(Esp32S3Db::new(
        MemDevice::<4096>::new(),
        Config::whole_device(min - 1),
    ));
    assert!(matches!(block_on(db.open()), Err(Error::BadConfig)));
}
