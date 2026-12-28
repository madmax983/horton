//! Table claims while a compaction scratch is lent (issues #133, #134).
//!
//! A host with a compaction thread per lane lends a job's scratch to it,
//! with a copy of the manifest, and the thread merges without the `Db`
//! (`Compaction::merge_detached`). A sweeper stamps every fresh flush
//! meanwhile (`Db::stamp_table`, `docs/tiered-sweeper.md` §4). Claiming a
//! legacy table ends the jobs in flight, and the thread cannot know: its
//! next quanta still write to the slot its job had. Issue #133 lost
//! flushed writes when that slot had a new table in it by then.
//!
//! This is a seeded sweep of that schedule, with either lane or both
//! lent. A key always has the same value and nothing is deleted, so no
//! rule about which version wins can hide or excuse a wrong read: a
//! flushed key that does not read back is lost.

use core::cell::RefCell;
use core::convert::Infallible;
use core::task::{Context, Poll};
use std::collections::BTreeSet;
use std::rc::Rc;

mod common;
use common::{Lcg, MemDevice, block_on};
use horton::{BlockDevice, Compaction, Detached, Error, Lane, Manifest};

/// A handle to a memory device that other handles share.
struct Handle(Rc<RefCell<MemDevice<4096>>>);

impl BlockDevice for Handle {
    type Error = Infallible;
    const BLOCK: usize = 4096;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Infallible>> {
        self.0.borrow().poll_read_block(cx, id, buf)
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Infallible>> {
        self.0.borrow_mut().poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.0.borrow_mut().poll_flush(cx)
    }
}

/// Twelve slots: few enough that a freed slot is soon taken again.
type Db = horton::Db<Handle, 4096, 256, 1024, 64, 4096, 3, 4, 1024, 8>;
type Scratch = Compaction<4096, 256, 1024, 1024>;

const KEYS: usize = 200;
const OPS: usize = 300;
/// The unoptimized build runs these about forty times slower, so the
/// release run of `cargo xtask test` does the wide sweep.
const SEEDS: u64 = if cfg!(debug_assertions) { 10 } else { 1000 };

fn key(i: usize) -> Vec<u8> {
    format!("key-{i:04}").into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    vec![b'a' + u8::try_from(i % 26).unwrap(); 600 + i]
}

/// A compaction lane: its scratch and, while that is lent, the manifest
/// copy that went with it and the writes left until it is due back.
struct Worker {
    lane: Lane,
    /// Whether this lane's merges run detached.
    lends: bool,
    scratch: Box<Scratch>,
    lent: Option<(Manifest<3, 4, 256>, usize)>,
}

/// What a run did, so a sweep can show it reached what it is about.
#[derive(Default)]
struct Tally {
    /// Claims made while a scratch was lent.
    claims_while_lent: u64,
    /// Detached quanta that merged on a manifest copy older than the `Db`'s.
    stale_quanta: u64,
}

struct Host {
    db: Box<Db>,
    storage: Rc<RefCell<MemDevice<4096>>>,
    merge: Handle,
    workers: [Worker; 2],
    rng: Lcg,
    wall: u64,
    tally: Tally,
    /// Compaction steps that failed on a live table.
    broken: Vec<String>,
}

impl Host {
    fn new(seed: u64, lends: [bool; 2]) -> Self {
        let storage = Rc::new(RefCell::new(MemDevice::new()));
        let mut db = Box::new(Db::new(Handle(Rc::clone(&storage)), Self::config()));
        block_on(db.open()).unwrap();
        let worker = |lane, lends| Worker {
            lane,
            lends,
            scratch: Box::new(Scratch::new()),
            lent: None,
        };
        Self {
            db,
            merge: Handle(Rc::clone(&storage)),
            storage,
            workers: [
                worker(Lane::First, lends[0]),
                worker(Lane::Second, lends[1]),
            ],
            rng: Lcg::new(seed),
            wall: 0,
            tally: Tally::default(),
            broken: Vec::new(),
        }
    }

    const fn config() -> horton::Config {
        horton::Config::whole_device(Db::MIN_DEVICE_BLOCKS * 4)
    }

    /// One step of lane `w` with the `Db`. A lane that lends then lends
    /// its scratch if the job is in its merge.
    fn step(&mut self, w: usize) {
        let worker = &mut self.workers[w];
        assert!(worker.lent.is_none(), "a lent scratch was stepped");
        match block_on(self.db.compact_step_in(worker.lane, &mut worker.scratch)) {
            Ok(_) | Err(Error::RegionFull) => {}
            // The `Db`'s own step reads live tables only, so this is one
            // that was overwritten.
            Err(e) => self.broken.push(format!("{:?} step: {e:?}", worker.lane)),
        }
        if worker.lends && worker.scratch.wants_merge() {
            let hold = 1 + self.rng.next_bounded(150);
            worker.lent = Some((*self.db.manifest(), hold));
        }
    }

    /// One detached quantum of lane `w`; false when the merge stops.
    fn quantum(&mut self, w: usize) -> bool {
        let worker = &mut self.workers[w];
        let Some((manifest, _)) = &worker.lent else {
            return false;
        };
        let ids = |m: &Manifest<3, 4, 256>| -> Vec<u32> {
            (0..3)
                .flat_map(|l| m.level(l).unwrap().iter().map(|t| t.id))
                .collect()
        };
        let stale = ids(manifest) != ids(self.db.manifest());
        // A job that ended may read blocks that were reused since, so an
        // error only ends the merge. The reads at the end judge the data.
        let more = matches!(
            block_on(worker.scratch.merge_detached(&mut self.merge, manifest)),
            Ok(Detached::More)
        );
        self.tally.stale_quanta += u64::from(more && stale);
        more
    }

    /// Lane `w`'s thread finishes its merge, and the scratch comes back.
    fn give_back(&mut self, w: usize) {
        while self.quantum(w) {}
        self.workers[w].lent = None;
        self.step(w);
    }

    /// Makes room: the lanes at home step first, and a scratch that is
    /// out is waited for only when none is at home.
    fn make_room(&mut self) {
        let home = (0..2).find(|&w| self.workers[w].lent.is_none());
        match home {
            Some(w) if self.rng.next_bounded(8) != 0 => self.step(w),
            _ => {
                let w = self.rng.next_bounded(2);
                self.give_back(w);
            }
        }
    }

    /// Flushes, with room made as the error asks.
    fn flush(&mut self) {
        for _ in 0..10_000 {
            match block_on(self.db.flush()) {
                Ok(()) => return,
                Err(Error::NeedsCompaction) => self.make_room(),
                Err(e) => panic!("flush: {e:?}"),
            }
        }
        panic!("a flush never found room");
    }

    /// The sweeper's poll: stamps every unstamped table at level 0.
    fn claim_fresh(&mut self) {
        let fresh: Vec<u32> = self
            .db
            .tables(0)
            .unwrap()
            .iter()
            .filter(|t| (t.node_id, t.seal_wall) == (0, 0))
            .map(|t| t.id)
            .collect();
        for id in fresh {
            self.wall += 1;
            let lent = self.workers.iter().any(|w| w.lent.is_some());
            assert_eq!(block_on(self.db.stamp_table(id, 7, self.wall)), Ok(true));
            self.tally.claims_while_lent += u64::from(lent);
        }
    }

    fn run(&mut self) -> BTreeSet<usize> {
        let mut written = BTreeSet::new();
        for _ in 0..OPS {
            let i = self.rng.next_bounded(KEYS);
            loop {
                match block_on(self.db.put(&key(i), &value(i))) {
                    Ok(_) => break,
                    Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => self.flush(),
                    Err(e) => panic!("put: {e:?}"),
                }
            }
            written.insert(i);
            // The sweeper polls on its own time, not at each flush: level
            // 0 is often full by then, and its job lent.
            if self.rng.next_bounded(10) == 0 {
                self.claim_fresh();
            }
            // Either lane may come first, so each gets jobs to lend.
            let first = self.rng.next_bounded(2);
            for w in [first, 1 - first] {
                match &mut self.workers[w].lent {
                    Some((_, 0)) => self.give_back(w),
                    Some((_, left)) => {
                        *left -= 1;
                        if self.rng.next_bounded(32) == 0 {
                            self.quantum(w);
                        }
                    }
                    None if self.db.compaction_pending() => self.step(w),
                    None => {}
                }
            }
        }
        self.flush();
        for w in 0..2 {
            if self.workers[w].lent.is_some() {
                self.give_back(w);
            }
        }
        written
    }

    /// The written keys that do not read back, live and after a reopen.
    fn lost(&self, written: &BTreeSet<usize>) -> (Vec<usize>, Vec<usize>) {
        let mut again = Box::new(Db::new(Handle(Rc::clone(&self.storage)), Self::config()));
        block_on(again.open()).unwrap();
        (unread(&self.db, written), unread(&again, written))
    }
}

/// The keys of `written` that `db` does not read back with their value.
fn unread(db: &Db, written: &BTreeSet<usize>) -> Vec<usize> {
    db.check_invariants().unwrap();
    let mut buf = [0u8; 1024];
    written
        .iter()
        .copied()
        .filter(|&i| {
            let v = value(i);
            let got = block_on(db.get(&key(i), &mut buf));
            got != Ok(Some(v.len())) || buf[..v.len()] != v[..]
        })
        .collect()
}

/// Runs every seed with the lanes in `lends` lent, and fails with every
/// seed that lost a write.
fn sweep(lends: [bool; 2]) {
    let (mut claimed, mut stale) = (0, 0);
    let mut failures = Vec::new();
    for seed in 0..SEEDS {
        let mut host = Host::new(seed, lends);
        let written = host.run();
        let (live, reopened) = host.lost(&written);
        if !live.is_empty() || !reopened.is_empty() || !host.broken.is_empty() {
            failures.push(format!(
                "seed {seed}: lost {live:?} live, {reopened:?} after a reopen; {:?}",
                host.broken
            ));
        }
        claimed += host.tally.claims_while_lent;
        stale += host.tally.stale_quanta;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    // The sweep must reach the schedule it is about.
    assert!(claimed > SEEDS, "{claimed} claims while lent");
    assert!(stale > SEEDS, "{stale} stale quanta");
}

#[test]
fn claims_while_the_first_lane_is_lent_lose_no_write() {
    sweep([true, false]);
}

#[test]
fn claims_while_the_second_lane_is_lent_lose_no_write() {
    sweep([false, true]);
}

#[test]
fn claims_while_both_lanes_are_lent_lose_no_write() {
    sweep([true, true]);
}
