//! A wall filled in by `stamp_table` while a compaction job is reading
//! the table must hold for all of that table's versions: the ones still
//! in it, the ones the job has already moved into a committed output, and
//! the tombstones the job had a chance to drop (issue #135, ADR-0076).
//!
//! The oracle: table T holds node 1's newest writes, and its seal wall
//! (100) is above every other table's. Once T is stamped, a key T wrote
//! reads as T left it, whenever the stamp landed.
mod common;
use common::{MemDevice, TestDb, block_on, noop_waker, tight_config};
use core::task::{Context, Poll};
use horton::{BlockDevice, Compaction, Config, Lane};

const BLOCK: usize = 4096;
type Dev = MemDevice<BLOCK>;
type Scratch = Compaction<BLOCK, 256, 1024, 1024>;
/// With two levels every merge into level 1 is bottommost and may drop
/// tombstones; with three, a merge into level 2.
type Db<const LEVELS: usize> = horton::Db<Dev, BLOCK, 256, 1024, 64, 4096, LEVELS, 7, 1024, 8>;

const FOREIGN_WALL: u64 = 80;
const T_WALL: u64 = 100;
/// The keys T writes, spread over the job's whole key range.
const T_KEYS: u32 = 12;

const fn config(levels: usize) -> Config {
    // A slot of 10 blocks per table: a level-0 job writes two or three
    // outputs.
    let slots = levels as u64 * 7;
    Config::new(8, 136, 136, 136 + slots * 10, 0, 4).with_node_id(1)
}

fn t_key(i: u32) -> Vec<u8> {
    format!("k{:03}t", i * 11).into_bytes()
}

/// What T holds for key `i`, as a read should return it.
fn t_value(i: u32) -> Option<Vec<u8>> {
    match i % 3 {
        0 => Some(format!("new{i}").into_bytes()),
        // Deleted by a point (1) or a range (2) tombstone.
        _ => None,
    }
}

fn copy_block(from: &Dev, to: &mut Dev, src: u64, dst: u64) {
    let mut buf = [0u8; BLOCK];
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(
        from.poll_read_block(&mut cx, src, &mut buf),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        to.poll_write_block(&mut cx, dst, &buf),
        Poll::Ready(Ok(()))
    ));
}

/// Node 2 seals an old value for every key of T at `FOREIGN_WALL`; `db`
/// ingests the table.
fn ingest_foreign<const L: usize>(db: &mut Db<L>) {
    let mut src = TestDb::new(Dev::new(), tight_config());
    block_on(src.open()).unwrap();
    for i in 0..T_KEYS {
        block_on(src.put(&t_key(i), b"old")).unwrap();
    }
    block_on(src.flush()).unwrap();
    let id = src.tables(0).unwrap()[0].id;
    assert!(block_on(src.stamp_table(id, 2, FOREIGN_WALL)).unwrap());
    let plan = src.archive_plan(0, id).unwrap();
    let sealed = plan.sealed();
    let mut remote = Dev::new();
    for i in 0..u64::from(sealed.block_count) {
        copy_block(src.device(), &mut remote, plan.table.first_block + i, i);
    }
    assert!(
        block_on(db.ingest_table(&sealed, &remote, 0))
            .unwrap()
            .attached
    );
}

fn newest_own<const L: usize>(db: &Db<L>) -> u32 {
    let own = db.tables(0).unwrap().iter().filter(|t| t.node_id == 1);
    own.map(|t| t.id).max().unwrap()
}

/// Seals one table of filler, its keys `spread` apart, stamped at `wall`.
fn filler<const L: usize>(db: &mut Db<L>, round: u32, spread: u32, wall: u64) {
    // 16 records a round: every eighth flush finds the 128-block WAL
    // exactly full and wraps it.
    for i in 0..16u32 {
        let k = format!("k{:03}f{round:02}", i * spread + round % 8);
        block_on(db.put(k.as_bytes(), &[b'f'; 200])).unwrap();
    }
    block_on(db.flush()).unwrap();
    assert!(block_on(db.stamp_table(newest_own(db), 1, wall)).unwrap());
}

/// A store with a foreign table, enough stamped tables of its own at both
/// levels that a level-0 job writes several outputs, and T, unstamped.
fn store<const L: usize>() -> (Box<Db<L>>, u32) {
    let mut db = Box::new(Db::new(Dev::new(), config(L)));
    block_on(db.open()).unwrap();
    ingest_foreign(&mut db);
    let mut c = Box::new(Scratch::new());
    for round in 0..14 {
        // At three levels the first rounds, which end up at the bottom,
        // stop at key 67: a merge onto them need not reach what is left of
        // T, whose sequences would keep the tombstones on their own.
        let spread = if L > 2 && round < 8 { 4 } else { 8 };
        filler(&mut db, round, spread, 40 + u64::from(round));
        if round == 3 || round == 7 || (round == 11 && L == 2) {
            db.request_compaction(0).unwrap();
            settle(&mut db, &mut c);
        }
    }
    for i in 0..T_KEYS {
        let k = t_key(i);
        match i % 3 {
            0 => _ = block_on(db.put(&k, &t_value(i).unwrap())).unwrap(),
            1 => _ = block_on(db.delete(&k)).unwrap(),
            _ => {
                let mut end = k.clone();
                end.push(0);
                _ = block_on(db.delete_range(&k, &end)).unwrap();
            }
        }
    }
    block_on(db.flush()).unwrap();
    let t = newest_own(&db);
    db.request_compaction(0).unwrap();
    (db, t)
}

fn settle<const L: usize>(db: &mut Db<L>, c: &mut Scratch) {
    let mut n = 0;
    while db.compaction_pending() || c.wants_merge() {
        block_on(db.compact_step(c)).unwrap();
        n += 1;
        assert!(n < 2000, "never settled");
    }
}

fn assert_t_wins<const L: usize>(db: &Db<L>, when: &str) {
    db.check_invariants().unwrap();
    for i in 0..T_KEYS {
        let mut buf = [0u8; 1024];
        let got = block_on(db.get(&t_key(i), &mut buf)).unwrap();
        assert_eq!(
            got.map(|n| buf[..n].to_vec()),
            t_value(i),
            "key {i}, {when}"
        );
    }
}

/// What happens between the last step before the stamp and the stamp.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Before {
    Nothing,
    /// The job is abandoned; its committed outputs stay.
    Abort,
    /// Power is lost and the store reopened.
    Reopen,
}

/// Stamps T after every possible number of steps of its job. Returns
/// how many of those stamps found T narrowed (an output already
/// committed).
fn sweep(before: Before) -> u32 {
    let mut narrowed = 0;
    for steps in 0..2000 {
        let (mut db, t) = store::<2>();
        let first_key = db.manifest().find_table(t).unwrap().first_key;
        let mut c = Box::new(Scratch::new());
        for _ in 0..steps {
            block_on(db.compact_step(&mut c)).unwrap();
        }
        match before {
            Before::Nothing => {}
            Before::Abort => db.request_compaction(0).unwrap(),
            Before::Reopen => {
                let dev = db.device().clone();
                *db = Db::new(dev, config(2));
                block_on(db.open()).unwrap();
            }
        }
        let Some(live) = db.manifest().find_table(t) else {
            // The job is over: the stamp came too late and says so.
            assert_eq!(block_on(db.stamp_table(t, 1, T_WALL)), Ok(false));
            assert!(steps > 1, "the job took one step: nothing was tested");
            return narrowed;
        };
        narrowed += u32::from(live.first_key != first_key);
        assert_eq!(block_on(db.stamp_table(t, 1, T_WALL)), Ok(true));
        let when = format!("{before:?}, stamped after {steps} steps");
        assert_t_wins(&db, &format!("{when}, at once"));
        // The stamp is one manifest commit: a reopened store agrees.
        let mut again = Box::new(Db::<2>::new(db.device().clone(), config(2)));
        block_on(again.open()).unwrap();
        assert_t_wins(&again, &format!("{when}, reopened"));
        settle(&mut db, &mut c);
        assert_t_wins(&db, &format!("{when}, settled"));
        db.request_compaction(1).unwrap();
        settle(&mut db, &mut c);
        assert_t_wins(&db, &format!("{when}, rewritten"));
    }
    panic!("the job never ended");
}

#[test]
fn a_stamp_between_any_two_steps_holds() {
    assert!(
        sweep(Before::Nothing) > 0,
        "no stamp met a committed output"
    );
}

#[test]
fn a_stamp_after_the_job_was_abandoned_holds() {
    assert!(sweep(Before::Abort) > 0, "no stamp met a committed output");
}

#[test]
fn a_stamp_after_a_reopen_mid_job_holds() {
    assert!(sweep(Before::Reopen) > 0, "no stamp met a committed output");
}

/// The output that took T's first keys is merged again, into the bottom
/// level, while the rest of T still waits for its wall. That job does not
/// read T, but its input holds T's tombstones: none may drop.
#[test]
fn a_stamp_holds_after_the_output_was_merged_again() {
    let (mut db, t) = store::<3>();
    let mut c = Box::new(Scratch::new());
    let narrowed = |db: &Db<3>| {
        db.manifest().find_table(t).unwrap().first_key.as_slice() > b"k011t".as_slice()
    };
    while !narrowed(&db) {
        block_on(db.compact_step(&mut c)).unwrap();
    }
    db.request_compaction(1).unwrap();
    settle(&mut db, &mut c);
    assert!(narrowed(&db), "T stayed at level 0");
    assert!(db.tables(1).unwrap().iter().all(|t| t.node_id != 1));
    assert_eq!(block_on(db.stamp_table(t, 1, T_WALL)), Ok(true));
    assert_t_wins(&db, "after the second merge");
}

/// The stamp fills in walls only where T's versions can be: a table
/// sealed after T keeps its own wall to be stamped, and one sealed before
/// it keeps the wall it has.
#[test]
fn a_late_stamp_leaves_other_flushes_alone() {
    let mut db = Box::new(Db::<2>::new(Dev::new(), config(2)));
    block_on(db.open()).unwrap();
    let mut ids = Vec::new();
    for v in [b"1", b"2", b"3"] {
        block_on(db.put(b"k", v)).unwrap();
        block_on(db.flush()).unwrap();
        ids.push(newest_own(&db));
    }
    assert_eq!(block_on(db.stamp_table(ids[0], 1, 10)), Ok(true));
    assert_eq!(block_on(db.stamp_table(ids[1], 1, 20)), Ok(true));
    let wall = |db: &Db<2>, id| db.manifest().find_table(id).unwrap().seal_wall;
    assert_eq!(
        ids.iter().map(|&i| wall(&db, i)).collect::<Vec<_>>(),
        [10, 20, 0]
    );
    assert_eq!(block_on(db.stamp_table(ids[2], 1, 30)), Ok(true));
}

/// The issue's report, on the standard shape and with a job in each lane
/// API: the stamp lands on an input of a job that has started.
#[test]
fn stamp_mid_job_survives_the_job_in_a_lane() {
    type Seven = TestDb<Dev>;
    let mut db = Box::new(Seven::new(
        Dev::new(),
        common::test_config().with_node_id(1),
    ));
    block_on(db.open()).unwrap();
    for r in 0..3u32 {
        for i in 0..40u32 {
            let k = format!("f{:03}", i * 3 + r);
            block_on(db.put(k.as_bytes(), &[1; 60])).unwrap();
        }
        block_on(db.flush()).unwrap();
        let id = db.tables(0).unwrap().iter().map(|t| t.id).max().unwrap();
        if r < 2 {
            assert_eq!(block_on(db.stamp_table(id, 1, 60 + u64::from(r))), Ok(true));
        } else {
            db.request_compaction(0).unwrap();
            let mut c = Box::new(Scratch::new());
            while !c.wants_merge() {
                block_on(db.compact_step_in(Lane::Second, &mut c)).unwrap();
            }
            assert_eq!(block_on(db.stamp_table(id, 1, T_WALL)), Ok(true));
            while db.compaction_pending() {
                block_on(db.compact_step_in(Lane::Second, &mut c)).unwrap();
            }
        }
    }
    let tables: Vec<_> = (0..7).flat_map(|l| db.tables(l).unwrap()).collect();
    assert_eq!(tables.len(), 1, "the job merged its three inputs");
    assert_eq!((tables[0].node_id, tables[0].seal_wall), (1, T_WALL));
}
