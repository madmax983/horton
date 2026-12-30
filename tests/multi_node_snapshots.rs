//! Held snapshots over a multi-node store (Snag #128, ADR-0067).
//!
//! `Db::get_at` promises that a snapshot sees only the mutations with
//! `seq <= max_seq`, however much is compacted afterwards. A store that
//! holds tables stamped by several nodes compacts them in pure-node jobs
//! whose ranges overlap, so each held snapshot is compared here with a
//! frozen copy of the model from the moment it was taken: by point read,
//! by forward scan and by reverse scan, while TTL values expire, the
//! README purge runs and nodes delete ranges of their own keys.
//!
//! Compaction is driven two ways: to completion with `compact_step`, and
//! through both lanes with every merge quantum detached, where the views
//! are also checked with jobs half done. (Stores this small seldom have
//! work for both lanes at once; `compaction_lanes.rs` covers that.)
//!
//! The nodes' keys interleave but never collide, so table-level origin is
//! exact (`docs/tiered-sweeper.md` §7) and so is the model.

mod common;

use core::cell::RefCell;
use core::convert::Infallible;
use core::task::{Context, Poll};
use std::collections::BTreeMap;
use std::rc::Rc;

use common::{Lcg, MemDevice, block_on};
use horton::{BlockDevice, COMPACTION_LANES, Config, Detached, Error, Lane};

/// One of several handles to the same memory device: the `Db` has one,
/// the detached merges another.
struct Handle(Rc<RefCell<MemDevice<512>>>);

impl BlockDevice for Handle {
    type Error = Infallible;
    const BLOCK: usize = 512;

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

/// Key -> value and expiry (0: none), as one view should read.
type Model = BTreeMap<Vec<u8>, (Vec<u8>, u64)>;

/// Keys in the pool, and how many neighbours in a row one node owns.
const POOL: usize = 90;
const RUN: usize = 3;

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

#[derive(Clone, Copy, Debug)]
struct Case {
    seed: u64,
    nodes: usize,
    mult: u64,
    ttl: bool,
    max_held: usize,
    /// Both lanes with detached quanta, not `compact_step`.
    lanes: bool,
}

/// What a run exercised, so that a test can tell it was not vacuous.
#[derive(Default, Debug)]
struct Seen {
    /// Held views compared after tables changed under them.
    held_views: u64,
    /// Held views compared while a job was in flight.
    mid_job: u64,
    /// Merge quanta run without the `Db`.
    detached: u64,
    /// Held views compared over tables that several nodes share.
    mixed: u64,
}

macro_rules! harness {
    ($shape:ident, $($extra:tt)*) => {
        mod $shape {
            use super::*;

            horton::db_types! {
                block: 512, key_max: 24, val_max: 64 $($extra)*;
                type Db = S;
                type Compaction = C;
                type Scan = Sc;
                type RevScan = Rs;
            }

            struct Run {
                case: Case,
                db: Box<S<Handle>>,
                merge: Handle,
                scratch: [Box<C>; COMPACTION_LANES],
                /// Lanes whose job something else may have aborted: their
                /// next step must be the `Db`'s, not a detached quantum.
                stale: [bool; COMPACTION_LANES],
                rng: Lcg,
                now: u64,
                wall: u64,
                live: Model,
                held: Vec<(u64, Model)>,
                seen: Seen,
            }

            impl Run {
                fn new(case: Case) -> Self {
                    let storage = Rc::new(RefCell::new(MemDevice::new()));
                    let blocks = S::<Handle>::MIN_DEVICE_BLOCKS * case.mult;
                    // A one-node store names itself: its stamp only fills in
                    // the wall, and jobs run on. With more nodes every stamp
                    // claims a legacy table, which aborts the jobs in flight.
                    let own = u32::from(case.nodes == 1);
                    let config = Config::whole_device(blocks).with_node_id(own);
                    let mut db = Box::new(S::new(Handle(Rc::clone(&storage)), config));
                    block_on(db.open()).unwrap();
                    Self {
                        case,
                        db,
                        merge: Handle(storage),
                        scratch: core::array::from_fn(|_| Box::new(C::new())),
                        stale: [false; COMPACTION_LANES],
                        rng: Lcg::new(case.seed),
                        now: 1,
                        wall: 1000,
                        live: Model::new(),
                        held: Vec::new(),
                        seen: Seen::default(),
                    }
                }

                /// One compaction step; false when the region is full and
                /// no snapshot is left to release.
                fn tick(&mut self, lane: usize) -> bool {
                    let scratch = &mut *self.scratch[lane];
                    let stepped = if self.case.lanes {
                        if scratch.wants_merge() && !self.stale[lane] {
                            let manifest = *self.db.manifest();
                            let merged =
                                block_on(scratch.merge_detached(&mut self.merge, &manifest));
                            self.seen.detached += 1;
                            if merged.unwrap() == Detached::More {
                                return true;
                            }
                        }
                        self.stale[lane] = false;
                        block_on(self.db.compact_step_in(Lane::ALL[lane], scratch))
                    } else {
                        block_on(self.db.compact_step(scratch))
                    };
                    self.db.check_invariants().unwrap();
                    match stepped {
                        Ok(_) => true,
                        // The snapshots pin old versions: let them go.
                        Err(Error::RegionFull) if !self.held.is_empty() => {
                            for (seq, _) in self.held.drain(..) {
                                self.db.release_snapshot(seq);
                            }
                            true
                        }
                        Err(Error::RegionFull) => false,
                        Err(e) => panic!("{:?}: compact {e:?}", self.case),
                    }
                }

                fn jobs(&self) -> usize {
                    let busy = |l: &&Lane| self.db.lane_target(**l).is_some();
                    Lane::ALL.iter().filter(busy).count()
                }

                fn settle(&mut self) {
                    for _ in 0..10_000 {
                        for lane in 0..if self.case.lanes { COMPACTION_LANES } else { 1 } {
                            if !self.db.compaction_pending() || !self.tick(lane) {
                                return;
                            }
                        }
                    }
                    panic!("{:?}: compaction never settles", self.case);
                }

                /// README, "To give deleted and expired space back".
                fn purge(&mut self) {
                    for scratch in &mut self.scratch {
                        scratch.purge_before = self.now;
                    }
                    self.db.request_compaction(0).unwrap();
                    self.stale = [true; COMPACTION_LANES];
                }

                /// Seals the memtable as `node`'s table.
                fn seal(&mut self, node: usize) {
                    let before = self.db.level_tables(0).unwrap().last().map(|t| t.id);
                    let mut flushed = block_on(self.db.flush());
                    for _ in 0..3 {
                        if flushed.is_ok() {
                            break;
                        }
                        self.purge();
                        self.settle();
                        flushed = block_on(self.db.flush());
                        if flushed.is_err() {
                            for (seq, _) in self.held.drain(..) {
                                self.db.release_snapshot(seq);
                            }
                        }
                    }
                    flushed.unwrap_or_else(|e| {
                        for (l,t) in (0..8).flat_map(|l| self.db.level_tables(l).unwrap_or(&[]).iter().map(move |t|(l,t))) {
                            eprintln!("L{l} {t:?}");
                        }
                        panic!("{:?}: flush {e:?} pending {}", self.case, self.db.compaction_pending())
                    });
                    let Some(t) = self.db.level_tables(0).unwrap().last().copied() else {
                        return;
                    };
                    if Some(t.id) == before {
                        return; // An empty memtable makes no table.
                    }
                    self.wall += 1;
                    let id = u32::try_from(node).unwrap();
                    assert!(block_on(self.db.stamp_table(t.id, id, self.wall)).unwrap());
                    if self.case.nodes > 1 {
                        self.stale = [true; COMPACTION_LANES];
                    }
                }

                /// One write to a key `node` owns, sealing first when full.
                fn write(&mut self, node: usize, round: u32) {
                    let runs = POOL / RUN / self.case.nodes;
                    let first = (self.rng.next_bounded(runs) * self.case.nodes + node - 1) * RUN;
                    let i = first + self.rng.next_bounded(RUN);
                    let k = key(i);
                    let val = format!("r{round}n{node}k{i}").into_bytes();
                    let expire = if self.case.ttl && self.rng.next_bounded(2) == 0 {
                        self.now + 1 + self.rng.next() % 20
                    } else {
                        0
                    };
                    let kind = self.rng.next_bounded(10);
                    // To the end of the run: never another node's key.
                    let end = key(first + RUN);
                    for _ in 0..3 {
                        let wrote = block_on(async {
                            match kind {
                                0 => self.db.delete(&k).await,
                                1 => self.db.delete_range(&k, &end).await,
                                _ => self.db.put_with_ttl(&k, &val, expire).await,
                            }
                        });
                        match wrote {
                            Ok(_) => {
                                match kind {
                                    0 => drop(self.live.remove(&k)),
                                    1 => self.live.retain(|x, _| *x < k || *x >= end),
                                    _ => drop(self.live.insert(k, (val, expire))),
                                }
                                return;
                            }
                            Err(Error::WalFull | Error::TableFull | Error::ArenaFull) => {
                                self.seal(node);
                            }
                            Err(e) => panic!("{:?}: write {e:?}", self.case),
                        }
                    }
                    panic!("{:?}: a write never found room", self.case);
                }

                /// Every view against its model, by the three read paths.
                fn check(&mut self) {
                    self.seen.held_views += self.held.len() as u64;
                    if self.db.manifest().tables().iter().any(|t| t.is_mixed()) {
                        self.seen.mixed += self.held.len() as u64;
                    }
                    if self.jobs() > 0 {
                        self.seen.mid_job += self.held.len() as u64;
                    }
                    let views = self.held.iter().map(|(seq, m)| (*seq, m));
                    for (seq, model) in views.chain([(u64::MAX, &self.live)]) {
                        let at = format!("{:?} now {} view {seq}", self.case, self.now);
                        let want: Vec<(Vec<u8>, Vec<u8>)> = model
                            .iter()
                            .filter(|(_, (_, e))| *e == 0 || *e > self.now)
                            .map(|(k, (v, _))| (k.clone(), v.clone()))
                            .collect();
                        let (mut kb, mut vb) = ([0u8; 24], [0u8; 64]);
                        let mut got = Vec::new();
                        for i in 0..POOL {
                            let k = key(i);
                            let read = self.db.get_at_with_time(&k, &mut vb, seq, self.now);
                            if let Some(n) = block_on(read).unwrap() {
                                got.push((k, vb[..n].to_vec()));
                            }
                        }
                        assert_eq!(got, want, "{at}: point reads");
                        got.clear();
                        let mut scan = Sc::new(&self.db);
                        block_on(scan.seek_with_time(b"", None, seq, self.now)).unwrap();
                        while let Some((k, v)) = block_on(scan.next(&mut kb, &mut vb)).unwrap() {
                            got.push((kb[..k].to_vec(), vb[..v].to_vec()));
                        }
                        assert_eq!(got, want, "{at}: forward scan");
                        got.clear();
                        let mut scan = Rs::new(&self.db);
                        block_on(scan.seek_prev_with_time(b"", None, seq, self.now)).unwrap();
                        while let Some((k, v)) = block_on(scan.prev(&mut kb, &mut vb)).unwrap() {
                            got.push((kb[..k].to_vec(), vb[..v].to_vec()));
                        }
                        got.reverse();
                        assert_eq!(got, want, "{at}: reverse scan");
                    }
                }

                fn round(&mut self, round: u32) {
                    let node = 1 + round as usize % self.case.nodes;
                    self.now += 1;
                    for _ in 0..=self.rng.next_bounded(8) {
                        self.write(node, round);
                        // A snapshot may fall between two writes of a table.
                        if self.held.len() < self.case.max_held && self.rng.next_bounded(8) == 0 {
                            let seq = self.db.snapshot().unwrap();
                            self.held.push((seq, self.live.clone()));
                        }
                    }
                    self.seal(node);
                    if !self.held.is_empty() && self.rng.next_bounded(6) == 0 {
                        let at = self.rng.next_bounded(self.held.len());
                        let (seq, _) = self.held.swap_remove(at);
                        self.db.release_snapshot(seq);
                    }
                    if self.rng.next_bounded(4) == 0 {
                        self.purge();
                    }
                    if self.case.lanes {
                        // Leave jobs half done, and look at the views then.
                        for _ in 0..self.rng.next_bounded(12) {
                            let lane = self.rng.next_bounded(COMPACTION_LANES);
                            if self.db.compaction_pending() {
                                self.tick(lane);
                            }
                        }
                    } else {
                        self.settle();
                    }
                    // The reads cost most of a debug run.
                    if !cfg!(debug_assertions) || round % 3 == 0 {
                        self.check();
                    }
                }
            }

            pub fn run(case: Case, rounds: u32) -> Seen {
                let mut run = Run::new(case);
                for round in 0..rounds {
                    run.round(round);
                }
                run.settle();
                run.check();
                run.seen
            }
        }
    };
}

// The default 4 levels of 4 tables, 4 levels of 2 with three merge
// cursors, and 4 levels of one table, where two nodes already have to
// share mixed tables (#127, ADR-0092).
harness!(slots16,);
harness!(slots8, , tables_per_level: 2, compaction_cursors: 3);
harness!(slots4, , tables_per_level: 1, compaction_cursors: 2);

/// Node counts, region sizes, TTL on and off, few and many snapshots.
fn matrix(run: fn(Case, u32) -> Seen, lanes: bool) -> Seen {
    // CI samples the matrix, a debug build (which compacts slowly) one
    // corner of it; `SEEDS=6` in release is the report's size (over a
    // minute).
    let debug = cfg!(debug_assertions);
    let seeds = std::env::var("SEEDS").ok().and_then(|v| v.parse().ok());
    let rounds = match (debug, seeds) {
        (true, _) => 50,
        (false, None) => 100,
        (false, Some(_)) => 150,
    };
    let seeds: u64 = seeds.unwrap_or(1);
    let mut all = Seen::default();
    for seed in 0x5000..0x5000 + seeds {
        for nodes in [1, 2, 3, 15, 30] {
            for (mult, ttl) in [(2, false), (2, true), (4, false), (4, true)] {
                for max_held in [2, 8] {
                    if debug && (nodes, mult, ttl, max_held) != (3, 2, true, 8) {
                        continue;
                    }
                    let case = Case {
                        seed,
                        nodes,
                        mult,
                        ttl,
                        max_held,
                        lanes,
                    };
                    let seen = run(case, rounds);
                    assert!(seen.held_views > 0, "{case:?} held no snapshot");
                    all.held_views += seen.held_views;
                    all.mid_job += seen.mid_job;
                    all.detached += seen.detached;
                    all.mixed += seen.mixed;
                }
            }
        }
    }
    all
}

#[test]
fn snapshots_hold_across_multi_node_jobs_16_slots() {
    matrix(slots16::run, false);
}

#[test]
fn snapshots_hold_across_multi_node_jobs_8_slots() {
    matrix(slots8::run, false);
}

/// The report's next charter: detached quanta in two lanes.
#[test]
fn snapshots_hold_across_detached_lanes_16_slots() {
    let seen = matrix(slots16::run, true);
    assert!(seen.mid_job > 0 && seen.detached > 0, "{seen:?}");
}

#[test]
fn snapshots_hold_across_detached_lanes_8_slots() {
    let seen = matrix(slots8::run, true);
    assert!(seen.mid_job > 0 && seen.detached > 0, "{seen:?}");
}

#[test]
fn snapshots_hold_across_multi_node_jobs_4_slots() {
    let seen = matrix(slots4::run, false);
    assert!(seen.mixed > 0, "{seen:?}");
}

#[test]
fn snapshots_hold_across_detached_lanes_4_slots() {
    let seen = matrix(slots4::run, true);
    assert!(seen.mixed > 0 && seen.detached > 0, "{seen:?}");
}
