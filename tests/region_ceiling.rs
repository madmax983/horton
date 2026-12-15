//! Where a bigger device stops helping (issue #109, ADR-0064).
//!
//! A table has one index block, which names each data block by its first
//! key, so the block size and the key length bound a table whatever its
//! slot. Snag's report found a shape (512-byte blocks, 24-byte keys, six
//! levels of one table) that hit `RegionFull` at about 430 sequential
//! puts at 2, 4, 8 and 16 times `MIN_DEVICE_BLOCKS`: every table ended at
//! the same size while its slot grew from 30 to 246 blocks, and the
//! README's `RegionFull` remedy said "a bigger region".
//! `Db::MAX_USEFUL_DEVICE_BLOCKS` and `Db::useful_device_blocks` now name
//! that size.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error, Progress};

// The report's shape, with a memtable small enough that its
// `MIN_DEVICE_BLOCKS` slot sits below what the index can fill.
horton::db_types! {
    block: 512,
    key_max: 24,
    val_max: 64,
    memtable_entries: 8,
    levels: 6,
    tables_per_level: 1;
    type Db = Snag;
    type Compaction = SnagC;
}
const SLOTS: u64 = 6;
type Dev = MemDevice<512>;
type Db = Snag<Dev>;
type DbError = Error<core::convert::Infallible>;

// The README's quick start.
horton::db_types! { block: 4096, key_max: 64, val_max: 256; type Db = Quick; }
// The flash-index shapes of issue #81.
horton::db_types! { block: 512, key_max: 16, val_max: 64; type Db = Small; }
horton::db_types! {
    block: 4096, key_max: 100, val_max: 28, memtable_entries: 1024;
    type Db = Wide;
}

/// The fill's keys: `key` and an eight-digit counter, 11 bytes each.
const KEY_LEN: usize = 11;

fn key(i: u64) -> Vec<u8> {
    let k = format!("key{i:08}").into_bytes();
    assert_eq!(k.len(), KEY_LEN);
    k
}

/// Puts sequential keys with 40-byte values into a fresh store of
/// `blocks` blocks, flushing and compacting whenever the store asks, until
/// an error that neither fixes. Returns the store, the keys it took and
/// that error.
fn fill(blocks: u64) -> (Box<Db>, u64, DbError) {
    let mut db = Box::new(Snag::new(Dev::new(), Config::whole_device(blocks)));
    block_on(db.open()).expect("open");
    let mut c = Box::new(SnagC::new());
    let value = [b'v'; 40];
    for i in 0..100_000 {
        loop {
            let e = match block_on(db.put(&key(i), &value)) {
                Ok(_) => break,
                Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
                    match block_on(db.flush()) {
                        Ok(()) => continue,
                        Err(e) => e,
                    }
                }
                Err(e) => e,
            };
            if e != Error::NeedsCompaction {
                return (db, i, e);
            }
            loop {
                match block_on(db.compact_step(&mut c)) {
                    Ok(Progress::More) => {}
                    Ok(_) => break,
                    Err(e) => return (db, i, e),
                }
            }
        }
    }
    panic!("the store never filled");
}

/// Blocks in each table slot of `db`'s layout.
const fn slot(db: &Db) -> u64 {
    let c = db.config();
    (c.tbl_end - c.tbl_start) / SLOTS
}

/// Blocks of the largest table in `db`. The fill writes no range
/// tombstones, so every table is point data.
fn biggest(db: &Db) -> u32 {
    (0..6)
        .flat_map(|l| db.tables(l).expect("level").iter())
        .inspect(|t| assert_eq!(t.rdel_blocks, 0, "the fill writes no range tombstones"))
        .map(|t| t.block_count)
        .max()
        .unwrap_or(0)
}

/// The ceiling is a pure function of the shape: never below the floor,
/// lower for longer keys, and clamped to `1..=KEY_MAX`.
#[test]
fn ceiling_is_at_least_the_floor_and_falls_as_keys_grow() {
    macro_rules! check {
        ($ty:ty, $kmax:expr) => {{
            let min = <$ty>::MIN_DEVICE_BLOCKS;
            let max = <$ty>::MAX_USEFUL_DEVICE_BLOCKS;
            assert!(max >= min, "{}: {max} < {min}", stringify!($ty));
            assert_eq!(max, <$ty>::useful_device_blocks(1));
            assert_eq!(<$ty>::useful_device_blocks(0), max);
            let mut last = max;
            for k in 1..=$kmax {
                let u = <$ty>::useful_device_blocks(k);
                assert!(u <= last, "{}: key {k}: {u} > {last}", stringify!($ty));
                assert!(u >= min, "{}: key {k}: {u} < {min}", stringify!($ty));
                last = u;
            }
            assert_eq!(<$ty>::useful_device_blocks($kmax + 1), last);
            assert_eq!(<$ty>::useful_device_blocks(usize::MAX), last);
        }};
    }
    check!(Db, 24);
    check!(Quick<MemDevice<4096>>, 64);
    check!(Small<MemDevice<512>>, 16);
    check!(Wide<MemDevice<4096>>, 100);
    check!(horton::profile::Esp32S3Db<MemDevice<4096>>, 32);
    // The report's shape is one where the ceiling binds: its smallest
    // device leaves room the index could still fill.
    assert!(Db::MIN_DEVICE_BLOCKS < Db::useful_device_blocks(KEY_LEN));
    assert!(Db::useful_device_blocks(KEY_LEN) < Db::MAX_USEFUL_DEVICE_BLOCKS);
}

/// A device at the ceiling opens like any other; below the floor it
/// still does not.
#[test]
fn ceiling_devices_open() {
    let mut db = Box::new(Snag::new(
        Dev::new(),
        Config::whole_device(Db::MAX_USEFUL_DEVICE_BLOCKS),
    ));
    block_on(db.open()).expect("open at the ceiling");
    assert!(slot(&db) > 0);
    let mut below = Box::new(Snag::new(
        Dev::new(),
        Config::whole_device(Db::MIN_DEVICE_BLOCKS - 1),
    ));
    assert!(matches!(block_on(below.open()), Err(Error::BadConfig)));
}

/// The report's workload. Below the ceiling a bigger device takes more
/// keys; from `useful_device_blocks(KEY_LEN)` up it takes no more, and no
/// table outgrows the slot that ceiling lays out, however large the slot.
#[test]
fn past_the_ceiling_a_bigger_device_takes_no_more_keys() {
    let ceiling = Db::useful_device_blocks(KEY_LEN);
    let (db, at_min, e) = fill(Db::MIN_DEVICE_BLOCKS);
    assert_eq!(e, Error::RegionFull);
    assert!(u64::from(biggest(&db)) <= slot(&db));

    let (db, at_ceiling, e) = fill(ceiling);
    assert_eq!(e, Error::RegionFull);
    let ceiling_slot = slot(&db);
    assert!(
        at_ceiling > at_min * 3 / 2,
        "below the ceiling a bigger device helps: {at_min} keys at the floor, \
         {at_ceiling} at the ceiling"
    );

    for blocks in [
        Db::MAX_USEFUL_DEVICE_BLOCKS,
        2 * ceiling,
        8 * ceiling,
        16 * Db::MIN_DEVICE_BLOCKS,
    ] {
        let (db, keys, e) = fill(blocks);
        assert_eq!(e, Error::RegionFull, "{blocks} blocks");
        assert!(slot(&db) >= ceiling_slot);
        let big = u64::from(biggest(&db));
        assert!(
            big <= ceiling_slot,
            "{blocks} blocks: a {big}-block table outgrew the ceiling's {ceiling_slot}-block slot"
        );
        // The WAL grows with the device and moves where flushes fall, so
        // the count wanders by a few keys; it never climbs with the slot.
        assert!(
            keys * 100 <= at_ceiling * 105,
            "{blocks} blocks took {keys} keys, the ceiling {at_ceiling}"
        );
    }
}

/// The numbers the README quotes.
#[test]
fn readme_numbers() {
    type Q = Quick<MemDevice<4096>>;
    type E = horton::profile::Esp32S3Db<MemDevice<4096>>;
    assert_eq!(Q::MIN_DEVICE_BLOCKS, 166);
    assert_eq!(Q::MAX_USEFUL_DEVICE_BLOCKS, 3988);
    assert_eq!(Q::useful_device_blocks(64), 989);
    assert_eq!(E::useful_device_blocks(32), 1574);
}
