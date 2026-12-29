//! `archive_commit` where tables of several nodes, held snapshots and
//! two compaction lanes meet (charters 2 and 3 of issue #140).
//!
//! The report swept archives on a single-node store with one lane. Two
//! things it did not reach decide whether an archive is safe: on a store
//! with tables of several nodes the winner of a key depends on the seal
//! wall and not only the sequence, and with two lanes a table can be an
//! input of one job, an output one of them already committed, or neither.
//!
//! The oracles, at the live view and at every held snapshot:
//!
//! - an archive changes a read only where the archived table held the
//!   value it returned (checked by ingesting that table alone into an
//!   empty store), and never turns a missing key into a value;
//! - a refused archive changes nothing;
//! - archive then ingest is a round trip;
//! - compaction, in either lane, changes no read, also when the archive
//!   landed in the middle of its job;
//! - point reads, forward and reverse scans agree.
//!
//! Values here carry no TTL: archiving an expired value is issue #139.
//!
//! Every commit is followed by a full read of every view, so the tests
//! run in release builds only (`cargo xtask test` runs both profiles).

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, block_on};
use horton::{Config, Error, Lane, Progress, SealedTable, TableRef};

horton::db_types! {
    block: 512, key_max: 16, val_max: 64,
    levels: LEVELS, tables_per_level: 3;
    type Db = S;
    type Compaction = C;
    type Scan = Sc;
    type RevScan = Rs;
}

const LEVELS: usize = 4;
/// The node the store under test writes as.
const OWN: u32 = 1;

type Device = MemDevice<512>;
type Store = Box<S<Device>>;
type Reads = BTreeMap<Vec<u8>, Vec<u8>>;

fn open(node: u32, mult: u64) -> Store {
    let config = Config::whole_device(S::<Device>::MIN_DEVICE_BLOCKS * mult);
    let mut db = Box::new(S::new(Device::new(), config.with_node_id(node)));
    block_on(db.open()).unwrap();
    db
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

/// Every key as of `view`, with the three read paths held to one answer:
/// both scans in full, and point reads of about a hundred of the `pool`
/// keys.
fn reads(db: &Store, pool: usize, view: u64) -> Reads {
    let mut value = [0u8; 64];
    let mut found = [0u8; 16];
    let mut forward = Reads::new();
    let mut scan = Sc::new(db);
    block_on(scan.seek(b"", None, view)).unwrap();
    while let Some((k, v)) = block_on(scan.next(&mut found, &mut value)).unwrap() {
        forward.insert(found[..k].to_vec(), value[..v].to_vec());
    }
    let mut reverse = Reads::new();
    let mut scan = Rs::new(db);
    block_on(scan.seek_prev(b"", None, view)).unwrap();
    while let Some((k, v)) = block_on(scan.prev(&mut found, &mut value)).unwrap() {
        reverse.insert(found[..k].to_vec(), value[..v].to_vec());
    }
    assert_eq!(reverse, forward, "the two scans differ as of {view}");
    for i in (0..pool).step_by(1 + pool / 100) {
        let got = block_on(db.get_at(&key(i), &mut value, view)).unwrap();
        assert_eq!(
            got.map(|n| &value[..n]),
            forward.get(&key(i)).map(Vec::as_slice),
            "a get and the scans differ on key {i} as of {view}"
        );
    }
    forward
}

/// A copy of table `t` off the device: the remote object an archive
/// uploads, or a shipper sends.
fn upload(db: &Store, level: usize, id: u32) -> (SealedTable<16>, Device) {
    let plan = db.archive_plan(level, id).unwrap();
    let first = usize::try_from(plan.table.first_block).unwrap();
    let count = usize::try_from(plan.table.block_count).unwrap();
    let mut remote = Device::new();
    remote
        .blocks_mut()
        .extend_from_slice(&db.device().blocks()[first..first + count]);
    (plan.sealed(), remote)
}

/// What a run did, so the tests can require that it reached the cases
/// it is for.
#[derive(Default, Debug)]
struct Seen {
    archived: u32,
    refused: u32,
    /// Archives of a table a foreign node sealed.
    foreign: u32,
    /// Archives with a job in flight in both lanes that ended the jobs
    /// (the table was an input) and that left both running.
    ended_two_jobs: u32,
    spared_two_jobs: u32,
    /// Archives of a table in the level a half-done job writes to, not
    /// an input of it: the job runs on without what it committed there.
    beside_half_done: u32,
    /// Steps that left a job in flight in both lanes.
    side_by_side: u32,
    round_trips: u32,
    /// Reads that changed because the archived table held the value.
    left_with_table: u32,
    /// Runs that ended early in a full region.
    full: u32,
}

impl Seen {
    const fn add(&mut self, one: &Self) {
        self.archived += one.archived;
        self.refused += one.refused;
        self.foreign += one.foreign;
        self.ended_two_jobs += one.ended_two_jobs;
        self.spared_two_jobs += one.spared_two_jobs;
        self.beside_half_done += one.beside_half_done;
        self.side_by_side += one.side_by_side;
        self.round_trips += one.round_trips;
        self.left_with_table += one.left_with_table;
        self.full += one.full;
    }
}

/// The mix of one run.
#[derive(Clone, Copy, Debug)]
struct Mix {
    /// Nodes writing: `OWN`, and the rest through `ingest_table`.
    nodes: u32,
    /// Every node writes every key. Else each key has one writer, and
    /// compaction must not change a read. (With shared keys a merge may:
    /// an output takes its job's greatest wall. That is the documented
    /// limit of a table-level origin, `docs/tiered-sweeper.md` §7.)
    shared_keys: bool,
    lanes: usize,
    mult: u64,
    /// Keys in the pool, over all nodes, and the most a batch writes.
    pool: usize,
    batch: usize,
    /// One write in this many is a delete, and one in four of those a
    /// range delete. Few, and most archives go through.
    delete_every: usize,
}

struct Rig {
    mix: Mix,
    label: String,
    rng: Lcg,
    db: Store,
    lanes: [Box<C>; 2],
    /// One primary for each foreign node, with its node id.
    peers: Vec<(u32, Store)>,
    /// Lanes whose job in flight has committed an output already.
    half_done: [bool; 2],
    /// The live view and every held snapshot, with its reads.
    views: Vec<(u64, Reads)>,
    wall: u64,
    serial: u32,
    seen: Seen,
}

impl Rig {
    fn new(seed: u64, mix: Mix) -> Self {
        Self {
            mix,
            label: format!("seed {seed:#x} {mix:?}"),
            rng: Lcg::new(seed),
            db: open(OWN, mix.mult),
            lanes: [Box::new(C::new()), Box::new(C::new())],
            peers: (1..=mix.nodes)
                .filter(|&n| n != OWN)
                .map(|n| (n, open(n, 4)))
                .collect(),
            half_done: [false; 2],
            views: vec![(u64::MAX, Reads::new())],
            wall: 1000,
            serial: 0,
            seen: Seen::default(),
        }
    }

    /// Reads every view anew: after a write, which may change them.
    fn settle_views(&mut self) {
        for (view, was) in &mut self.views {
            *was = reads(&self.db, self.mix.pool, *view);
        }
    }

    /// Every view reads as it did.
    fn check(&self, what: &str) {
        self.db
            .check_invariants()
            .unwrap_or_else(|e| panic!("{}: {what}: {e}", self.label));
        for (view, was) in &self.views {
            let now = reads(&self.db, self.mix.pool, *view);
            assert_eq!(&now, was, "{}: {what} changed view {view}", self.label);
        }
    }

    /// Every live table, with its level.
    fn tables(&self) -> Vec<(usize, TableRef<16>)> {
        (0..LEVELS)
            .flat_map(|l| self.db.tables(l).unwrap().iter().map(move |t| (l, *t)))
            .collect()
    }

    /// One compaction step. `false` when the region is full.
    fn step(&mut self, lane: usize) -> bool {
        let before = self.tables();
        let stepped = block_on(
            self.db
                .compact_step_in(Lane::ALL[lane], &mut self.lanes[lane]),
        );
        match stepped {
            Ok(Progress::More | Progress::Done) => {}
            Err(Error::RegionFull) => return false,
            Err(e) => panic!("{}: step: {e:?}", self.label),
        }
        let changed = self.tables() != before;
        self.half_done[lane] =
            self.db.lane_target(Lane::ALL[lane]).is_some() && (changed || self.half_done[lane]);
        let both = Lane::ALL.iter().all(|l| self.db.lane_target(*l).is_some());
        self.seen.side_by_side += u32::from(both);
        let cut_in = both || self.half_done[lane];
        // A step that commits nothing leaves the tables, and the reads,
        // as they were.
        if changed {
            if self.mix.shared_keys {
                self.settle_views();
            } else {
                self.check("a compaction step");
            }
        }
        // The archives this sweep is for: in the middle of a job.
        if cut_in && self.rng.next_bounded(16) == 0 {
            self.archive();
        }
        true
    }

    /// Makes room as a host would: compacts, lets the snapshots go, then
    /// archives. `false` when nothing helps.
    fn make_room(&mut self) -> bool {
        for _ in 0..400 {
            if !self.db.compaction_pending() {
                return true;
            }
            for lane in 0..self.mix.lanes {
                if !self.step(lane) {
                    self.release_all();
                    return (0..8).any(|_| self.archive());
                }
            }
        }
        true
    }

    fn release_all(&mut self) {
        for (view, _) in self.views.drain(1..) {
            self.db.release_snapshot(view);
        }
    }

    /// The node that owns key `i` when keys are not shared: every third
    /// key, so ranges of the nodes interleave.
    const fn owns(&self, node: u32, i: usize) -> bool {
        self.mix.shared_keys || i % (self.mix.nodes as usize) == (node - 1) as usize
    }

    /// Writes a few records of `node` into `db` (its own store).
    fn write_some(&mut self, node: u32, peer: Option<usize>) {
        let count = 1 + self.rng.next_bounded(self.mix.batch);
        for _ in 0..count {
            let mut i = self.rng.next_bounded(self.mix.pool);
            while !self.owns(node, i) {
                i = (i + 1) % self.mix.pool;
            }
            self.serial += 1;
            let delete = self.rng.next_bounded(self.mix.delete_every) == 0;
            let kind = self.rng.next_bounded(4);
            let width = if self.mix.shared_keys {
                1 + self.rng.next_bounded(5)
            } else {
                1
            };
            let pad = self.rng.next_bounded(40);
            let value = format!("n{node}-{}-{}", self.serial, "x".repeat(pad));
            let db = match peer {
                Some(p) => &mut self.peers[p].1,
                None => &mut self.db,
            };
            let wrote = match kind {
                0 if delete => block_on(db.delete_range(&key(i), &key(i + width))),
                _ if delete => block_on(db.delete(&key(i))),
                _ => block_on(db.put(&key(i), value.as_bytes())),
            };
            match wrote {
                Ok(_) => {}
                // The batch ends early: a flush is next.
                Err(Error::WalFull | Error::TableFull | Error::ArenaFull) => break,
                Err(e) => panic!("{}: write: {e:?}", self.label),
            }
        }
    }

    /// Flushes and stamps the store's own memtable. `false` when the
    /// region stays full.
    fn seal(&mut self) -> bool {
        self.settle_views();
        for _ in 0..12 {
            match block_on(self.db.flush()) {
                Ok(()) => {
                    self.wall += 1;
                    let newest = self.db.tables(0).unwrap().iter().max_by_key(|t| t.id);
                    if let Some(t) = newest.copied().filter(|t| t.seal_wall == 0) {
                        block_on(self.db.stamp_table(t.id, OWN, self.wall)).unwrap();
                    }
                    self.check("a flush");
                    return true;
                }
                Err(Error::NeedsCompaction | Error::RegionFull) => {
                    if !self.make_room() {
                        return false;
                    }
                }
                Err(e) => panic!("{}: flush: {e:?}", self.label),
            }
        }
        false
    }

    /// A foreign primary seals a table and ships it here.
    fn receive(&mut self) -> bool {
        let p = self.rng.next_bounded(self.peers.len());
        let node = self.peers[p].0;
        self.write_some(node, Some(p));
        self.wall += 1;
        let peer = &mut self.peers[p].1;
        block_on(peer.flush()).unwrap();
        let newest = peer.tables(0).unwrap().iter().max_by_key(|t| t.id);
        let Some(t) = newest.copied().filter(|t| t.seal_wall == 0) else {
            return true;
        };
        block_on(peer.stamp_table(t.id, node, self.wall)).unwrap();
        let (sealed, remote) = upload(peer, 0, t.id);
        let mut scratch = Box::new(C::new());
        while peer.compaction_pending() {
            block_on(peer.compact_step(&mut scratch)).unwrap();
        }
        self.attach(&sealed, &remote)
    }

    fn attach(&mut self, sealed: &SealedTable<16>, remote: &Device) -> bool {
        for _ in 0..12 {
            match block_on(self.db.ingest_table(sealed, remote, 0)) {
                Ok(_) => {
                    self.settle_views();
                    return true;
                }
                Err(Error::NeedsCompaction | Error::RegionFull) => {
                    if !self.make_room() {
                        return false;
                    }
                }
                Err(e) => panic!("{}: ingest: {e:?}", self.label),
            }
        }
        false
    }

    /// Archives a random table and holds the outcome to the oracles.
    /// `true` when it freed a slot.
    fn archive(&mut self) -> bool {
        let live = self.tables();
        if live.is_empty() {
            return false;
        }
        let (level, table) = live[self.rng.next_bounded(live.len())];
        let (sealed, remote) = upload(&self.db, level, table.id);
        let jobs = |db: &Store| Lane::ALL.map(|l| db.lane_target(l));
        let before = jobs(&self.db);
        match block_on(self.db.archive_commit(level, table.id)) {
            Ok(done) => assert!(done, "{}: the table was live", self.label),
            Err(Error::WouldResurrect { .. }) => {
                self.seen.refused += 1;
                assert_eq!(jobs(&self.db), before, "{}: a refusal", self.label);
                self.check("a refused archive");
                return false;
            }
            Err(e) => panic!("{}: archive: {e:?}", self.label),
        }
        self.seen.archived += 1;
        self.seen.foreign += u32::from(table.node_id != OWN);
        if before.iter().all(Option::is_some) {
            if jobs(&self.db) == before {
                self.seen.spared_two_jobs += 1;
            } else {
                self.seen.ended_two_jobs += 1;
            }
        }
        for lane in 0..2 {
            let target = self.db.lane_target(Lane::ALL[lane]);
            if self.half_done[lane] && target == Some(level) {
                self.seen.beside_half_done += 1;
            }
        }
        self.db.check_invariants().unwrap();

        // The table alone says what it held.
        let mut alone = open(0, 1);
        block_on(alone.ingest_table(&sealed, &remote, 0)).unwrap();
        let mut old = Vec::new();
        for (view, was) in &mut self.views {
            let held = reads(&alone, self.mix.pool, *view);
            let now = reads(&self.db, self.mix.pool, *view);
            for i in 0..self.mix.pool {
                let k = key(i);
                if now.get(&k) == was.get(&k) {
                    continue;
                }
                assert!(
                    was.contains_key(&k),
                    "{}: archiving {table:?} brought key {i} back in view {view}: {:?}",
                    self.label,
                    now.get(&k)
                );
                assert_eq!(
                    held.get(&k),
                    was.get(&k),
                    "{}: archiving {table:?} changed key {i} in view {view}, \
                     which it did not hold",
                    self.label
                );
                self.seen.left_with_table += 1;
            }
            old.push(core::mem::replace(was, now));
        }

        // Sometimes the table comes straight back, and so do the reads.
        // (An ingest ends the jobs, so not every time.) Not with shared
        // keys: the old table then merges with newer ones and takes their
        // wall, and once a node's older version has the later wall, a get
        // and a scan can pick different winners
        // (issue #171, reached without an archive too).
        if !self.mix.shared_keys && self.rng.next_bounded(4) == 0 {
            match block_on(self.db.ingest_table(&sealed, &remote, 0)) {
                Ok(_) => {
                    for ((_, was), old) in self.views.iter_mut().zip(old) {
                        *was = old;
                    }
                    self.check("archive then ingest");
                    self.seen.round_trips += 1;
                    return false;
                }
                Err(Error::NeedsCompaction | Error::RegionFull) => {}
                Err(e) => panic!("{}: ingest: {e:?}", self.label),
            }
        }
        true
    }

    fn run(mut self, ops: usize) -> Seen {
        for _ in 0..ops {
            let went = match self.rng.next_bounded(20) {
                0..=4 => {
                    self.write_some(OWN, None);
                    self.seal()
                }
                5..=6 if !self.peers.is_empty() => self.receive(),
                7..=8 => {
                    if self.mix.lanes == 1 || self.rng.next_bounded(4) == 0 {
                        self.archive();
                    }
                    true
                }
                9..=10 => {
                    if self.views.len() < 4 {
                        let view = self.db.snapshot().unwrap();
                        self.views
                            .push((view, reads(&self.db, self.mix.pool, view)));
                    }
                    true
                }
                11 => {
                    if self.views.len() > 1 {
                        let (view, _) = self.views.remove(1);
                        self.db.release_snapshot(view);
                    }
                    true
                }
                // Unflushed writes: an archive must weigh them too.
                12 => {
                    self.write_some(OWN, None);
                    self.settle_views();
                    true
                }
                _ => {
                    let lane = self.rng.next_bounded(self.mix.lanes);
                    if self.db.compaction_pending() && !self.step(lane) {
                        self.make_room()
                    } else {
                        true
                    }
                }
            };
            if !went {
                self.seen.full += 1;
                break;
            }
        }
        self.seen
    }
}

/// Seeds per mix: `SEEDS` overrides it for a longer sweep.
fn seeds() -> u64 {
    std::env::var("SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2)
}

fn sweep(base: u64, mix: Mix) -> Seen {
    let mut all = Seen::default();
    for seed in 0..seeds() {
        let one = Rig::new(base + seed, mix).run(400);
        all.add(&one);
    }
    println!("{mix:?}: {all:?}");
    all
}

#[test]
#[cfg_attr(debug_assertions, ignore = "release only: too slow unoptimized")]
fn archive_on_a_multi_node_store() {
    let mut all = Seen::default();
    for shared_keys in [false, true] {
        for mult in [1, 2] {
            let mix = Mix {
                nodes: 3,
                shared_keys,
                lanes: 1,
                mult,
                pool: 48,
                batch: 12,
                delete_every: 5,
            };
            all.add(&sweep(0x1400, mix));
        }
    }
    assert!(all.foreign > 0 && all.refused > 0, "{all:?}");
    assert!(all.round_trips > 0 && all.left_with_table > 0, "{all:?}");
}

#[test]
#[cfg_attr(debug_assertions, ignore = "release only: too slow unoptimized")]
fn archive_beside_two_lanes() {
    let mut all = Seen::default();
    for nodes in [1, 3] {
        for delete_every in [20, 400] {
            let mix = Mix {
                nodes,
                shared_keys: false,
                lanes: 2,
                mult: 2,
                pool: 800,
                batch: 60,
                delete_every,
            };
            all.add(&sweep(0x1480, mix));
        }
    }
    assert!(all.refused > 0 && all.round_trips > 0, "{all:?}");
    assert!(all.ended_two_jobs > 0, "{all:?}");
    assert!(all.spared_two_jobs > 0, "{all:?}");
    assert!(all.beside_half_done > 0, "{all:?}");
}
