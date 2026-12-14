//! ADR-0055: a `Compaction` holds `CURSORS` merge cursors (2 to
//! `COMPACTION_KMAX`). Fewer cursors change only how many small
//! bottom-level tables one consolidation job merges; every read answers
//! the same.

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

/// Four cursors cap a consolidation at three small tables, where eight
/// let it take more; the store answers the same either way.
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
    assert_eq!(most2, 1, "2 cursors: a job read {most2} tables");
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
