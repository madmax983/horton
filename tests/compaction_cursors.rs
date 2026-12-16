//! ADR-0055: a `Compaction` holds `CURSORS` merge cursors (2 to
//! `COMPACTION_KMAX`). Fewer cursors change only how many small
//! bottom-level tables one consolidation job merges (at most `CURSORS`,
//! ADR-0062); every read answers the same.

mod common;

use common::{MemDevice, block_on};
use horton::{COMPACTION_KMAX, Compaction, Config, Error, Progress};

/// The bottom level of the shape below.
const BOTTOM: usize = 7;

horton::db_types! {
    block: 4096,
    key_max: 16,
    val_max: 32,
    memtable_entries: 8,
    memtable_arena: 512,
    levels: BOTTOM + 1,
    tables_per_level: 1,
    bloom_bytes: 32,
    cache_blocks: 0,
    compaction_cursors: 2;
    type Db = SmallDb;
    type Compaction = SmallCompaction;
}

/// Runs compaction until nothing is pending, noting the most tables a
/// job read.
fn settle<const CURSORS: usize>(
    db: &mut SmallDb<MemDevice<4096>>,
    c: &mut Compaction<4096, 16, 32, 32, CURSORS>,
    most: &mut usize,
) {
    // A small job can select and finish in one step, so the bottom
    // level's table count tells too: a job that merged `k` of its tables
    // into one took it `k - 1` lower.
    let bottom = |db: &SmallDb<MemDevice<4096>>| db.level_tables(BOTTOM).map_or(0, <[_]>::len);
    while db.compaction_pending() {
        loop {
            let n = bottom(db);
            let p = block_on(db.compact_step(c)).unwrap();
            *most = (*most)
                .max(c.sources())
                .max(n.saturating_sub(bottom(db)) + 1);
            if p == Progress::Done {
                break;
            }
        }
    }
}

/// Flushes, compacting first when asked.
fn flush<const CURSORS: usize>(
    db: &mut SmallDb<MemDevice<4096>>,
    c: &mut Compaction<4096, 16, 32, 32, CURSORS>,
    most: &mut usize,
) {
    loop {
        match block_on(db.flush()) {
            Ok(()) => return,
            Err(Error::NeedsCompaction) => settle(db, c, most),
            Err(e) => panic!("flush: {e:?}"),
        }
    }
}

fn key(id: u64) -> Vec<u8> {
    format!("k{id:06}").into_bytes()
}

/// Fills the bottom level with full tables, deletes all but one key in
/// fifty, has every level rewritten (each bottom table shrinks on its
/// own), then asks for the bottom level once more: now its tables are
/// small and side by side, and consolidation merges runs of them.
/// Returns the most sources any job of that last request read, and the
/// store's answer for every key.
fn run<const CURSORS: usize>() -> (usize, Vec<Option<Vec<u8>>>) {
    const KEYS: u64 = 1_500;
    // 15-block slots: a full table fills about a third of one, so the
    // purged bottom tables come out small and side by side. (Three times
    // the minimum until ADR-0068 raised it for this shape.)
    let blocks: u64 = 141;
    assert!(blocks >= SmallDb::<MemDevice<4096>>::MIN_DEVICE_BLOCKS);
    let mut db = Box::new(SmallDb::new(
        MemDevice::<4096>::new(),
        Config::whole_device(blocks),
    ));
    block_on(db.open()).unwrap();
    let mut c = Box::new(Compaction::<4096, 16, 32, 32, CURSORS>::new());
    let mut most = 0;
    // Every key but one in ten expires at time 10.
    for id in 0..KEYS {
        let ttl = if id % 10 == 0 { u64::MAX - 1 } else { 10 };
        while let Err(e) = block_on(db.put_with_ttl(&key(id), b"value", ttl)) {
            assert!(
                matches!(e, Error::TableFull | Error::ArenaFull | Error::WalFull),
                "put: {e:?}"
            );
            flush(&mut db, &mut c, &mut most);
        }
    }
    flush(&mut db, &mut c, &mut most);
    db.request_compaction(0).unwrap();
    settle(&mut db, &mut c, &mut most);
    let before = db.level_tables(BOTTOM).unwrap().len();
    // The purge rewrites each bottom table, and a job takes small
    // neighbours along, as many as its cursors allow.
    c.purge_before = 100;
    most = 0;
    db.request_compaction(BOTTOM).unwrap();
    settle(&mut db, &mut c, &mut most);
    let after = db.level_tables(BOTTOM).unwrap().len();
    println!("{CURSORS} cursors: bottom {before} -> {after} tables, most sources {most}");
    db.check_invariants().unwrap();
    let mut out = [0u8; 32];
    let got = (0..KEYS)
        .map(|id| {
            block_on(db.get(&key(id), &mut out))
                .unwrap()
                .map(|n| out[..n].to_vec())
        })
        .collect();
    (most, got)
}

/// Two cursors cap a consolidation at two small tables, where eight let
/// it take more; the store answers the same either way.
#[test]
fn fewer_cursors_cap_consolidation_and_keep_every_answer() {
    let (most8, got8) = run::<COMPACTION_KMAX>();
    let (most2, got2) = run::<2>();
    let want: Vec<_> = (0..1_500u64)
        .map(|id| (id % 10 == 0).then(|| b"value".to_vec()))
        .collect();
    assert_eq!(got8, want, "8 cursors");
    assert_eq!(got2, want, "2 cursors");
    assert!(
        most8 > 1,
        "setup: 8 cursors merged at most {most8} tables at once"
    );
    assert_eq!(most2, 2, "2 cursors: a job read {most2} tables");
}

/// The alias `db_types!` builds names the cursor count, and fewer
/// cursors are smaller by whole cursors.
#[test]
fn compaction_cursors_sets_the_alias_and_its_size() {
    fn same(x: Compaction<4096, 16, 32, 32, 2>) -> SmallCompaction {
        x
    }
    let _ = same;
    let eight = core::mem::size_of::<Compaction<4096, 16, 32, 32>>();
    let three = core::mem::size_of::<SmallCompaction>();
    assert!(
        eight - three > 6 * 4096,
        "8 cursors {eight}, 2 cursors {three}"
    );
}

/// Puts `id` with `ttl`, flushing on a full memtable. On `RegionFull` it
/// runs the README's loop (`request_compaction(0)`, compact while
/// pending) once, then gives up with `Err`.
fn put_or_full<const CURSORS: usize>(
    db: &mut SmallDb<MemDevice<4096>>,
    c: &mut Compaction<4096, 16, 32, 32, CURSORS>,
    id: u64,
    ttl: u64,
) -> Result<(), ()> {
    while block_on(db.put_with_ttl(&key(id), b"value", ttl)).is_err() {
        let mut asked = false;
        loop {
            match block_on(db.flush()) {
                Ok(()) => break,
                Err(Error::NeedsCompaction) => {}
                Err(Error::RegionFull) if !asked => {
                    db.request_compaction(0).unwrap();
                    asked = true;
                }
                Err(_) => return Err(()),
            }
            while db.compaction_pending() {
                let _ = block_on(db.compact_step(c));
            }
        }
    }
    Ok(())
}

/// Logs time-series keys of which nine in ten expire, purges them as the
/// README shows, then appends new keys until `RegionFull`. Returns the
/// bottom level's entries per table after the purge and the puts that
/// fit afterwards.
fn purge_then_fill<const CURSORS: usize>() -> (Vec<u32>, u64) {
    let blocks = SmallDb::<MemDevice<4096>>::MIN_DEVICE_BLOCKS * 3;
    let mut db = Box::new(SmallDb::new(
        MemDevice::<4096>::new(),
        Config::whole_device(blocks),
    ));
    block_on(db.open()).unwrap();
    let mut c = Box::new(Compaction::<4096, 16, 32, 32, CURSORS>::new());
    for id in 0..1_500 {
        let ttl = if id % 10 == 0 { 0 } else { 10 };
        put_or_full(&mut db, &mut c, id, ttl).unwrap();
    }
    while let Err(e) = block_on(db.flush()) {
        assert_eq!(e, Error::NeedsCompaction);
        while db.compaction_pending() {
            block_on(db.compact_step(&mut *c)).unwrap();
        }
    }
    c.purge_before = 100;
    db.request_compaction(0).unwrap();
    while db.compaction_pending() {
        block_on(db.compact_step(&mut *c)).unwrap();
    }
    let bottom = db
        .level_tables(BOTTOM)
        .unwrap()
        .iter()
        .map(|t| t.entry_count)
        .collect();
    let mut more = 0;
    while more < 100_000 && put_or_full(&mut db, &mut c, 1_000_000 + more, 0).is_ok() {
        more += 1;
    }
    db.check_invariants().unwrap();
    (bottom, more)
}

/// Issue #108: with two cursors a bottom rewrite has no level below to
/// read, so it uses both for sources. The purged small bottom tables
/// merge as they do with eight, and the store holds as much afterwards.
#[test]
fn two_cursors_consolidate_the_bottom_and_hold_as_much_as_eight() {
    let (bottom8, more8) = purge_then_fill::<COMPACTION_KMAX>();
    let (bottom2, more2) = purge_then_fill::<2>();
    let (bottom3, more3) = purge_then_fill::<3>();
    println!("8 cursors: bottom {bottom8:?}, then {more8} puts");
    println!("3 cursors: bottom {bottom3:?}, then {more3} puts");
    println!("2 cursors: bottom {bottom2:?}, then {more2} puts");
    assert_eq!(
        bottom2.len(),
        bottom8.len(),
        "2 cursors left {bottom2:?}, 8 left {bottom8:?}"
    );
    assert!(
        more2 * 10 >= more8 * 9,
        "2 cursors took {more2} puts, 8 took {more8}"
    );
    assert!(
        more3 * 10 >= more8 * 9,
        "3 cursors took {more3} puts, 8 took {more8}"
    );
}
