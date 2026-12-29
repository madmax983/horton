// The driver for one store shape. `tests/dst.rs` includes this file once
// per shape, inside a module that declares the shape's types (`SimDb`,
// `SimCompaction`, `SimTables`, `SimProbe`, `SimScratch`), its sizes
// (`BLOCK`, `KEY_MAX`, `VAL_MAX`, `DEVICE_BLOCKS`) and its `config()`.

use core::cell::Cell;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::rc::Rc;

use horton::{Detached, Error, OpenReport, Progress, WriteBatch};

use crate::model::{Effect, Model};
use crate::rng::Rng;
use crate::world::{Faults, Shared, SimDevice, SimError, World};
use crate::{Plan, Summary, noop_waker, trace};

type SimBatch = WriteBatch<KEY_MAX, VAL_MAX, 8>;
type DbBox<D> = Box<SimDb<D>>;
type Res<T, D> = Result<T, Error<<D as horton::BlockDevice>::Error>>;
type Task<T> = Pin<Box<dyn Future<Output = T>>>;
/// The writer op in flight: it holds the `Db` and hands it back.
type WriterTask<D> = Task<(DbBox<D>, Out<D>)>;
/// A detached merge quantum: it holds the scratch and hands it back.
type MergeTask<D> = Task<(Box<SimCompaction>, Option<Res<Detached, D>>)>;
/// Tells a task to drop the call it is driving.
type DropFlag = Rc<Cell<bool>>;

/// Keys the workload writes; reads also probe two it never writes.
const KEYS: usize = 40;
/// Snapshots the workload holds at most.
const SNAPS: usize = 3;
/// Dropped or failed mutations with an open fate the workload lets gather.
const MAYBES: usize = 4;
/// Polls one writer op may take before the run counts as hung.
const POLL_LIMIT: u64 = 2_000_000;

fn key(i: usize) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

fn all_keys() -> Vec<Vec<u8>> {
    let mut keys: Vec<Vec<u8>> = (0..KEYS).map(key).collect();
    keys.push(b"absent-a".to_vec());
    keys.push(b"zz".to_vec());
    keys
}

/// A writer op: the only kind of task that holds the `Db`.
enum Op {
    Open,
    Put(Vec<u8>, Vec<u8>),
    PutTtl(Vec<u8>, Vec<u8>, u64),
    Delete(Vec<u8>),
    DeleteRange(Vec<u8>, Vec<u8>),
    Batch(Box<SimBatch>),
    Flush,
    Compact(Box<SimCompaction>),
    Get { key: Vec<u8>, max_seq: u64, now: u64 },
}

impl Op {
    fn name(&self) -> String {
        let s = |k: &[u8]| String::from_utf8_lossy(k).into_owned();
        match self {
            Self::Open => "open".into(),
            Self::Put(k, v) => format!("put {} ({} B)", s(k), v.len()),
            Self::PutTtl(k, v, e) => format!("put_with_ttl {} ({} B) expire {e}", s(k), v.len()),
            Self::Delete(k) => format!("delete {}", s(k)),
            Self::DeleteRange(a, b) => format!("delete_range {}..{}", s(a), s(b)),
            Self::Batch(b) => format!("write batch of {}", b.len()),
            Self::Flush => "flush".into(),
            Self::Compact(_) => "compact_step".into(),
            Self::Get { key, max_seq, now } => format!("get {} at {max_seq} now {now}", s(key)),
        }
    }
}

enum Out<D: SimDevice> {
    Open(Res<OpenReport, D>),
    Seq(Res<u64, D>),
    Unit(Res<(), D>),
    Compact(Box<SimCompaction>, Res<Progress, D>),
    Get(Res<Option<Vec<u8>>, D>),
    /// The call was dropped at a device wait; a `compact_step` hands its
    /// scratch back.
    Dropped(Option<Box<SimCompaction>>),
}

/// Drives `f` until it finishes, or until `dropped` is set between two
/// polls: then drops it, as a timeout would, and returns `None`.
#[allow(clippy::future_not_send)] // the harness runs on one thread
async fn unless_dropped<F: Future>(f: F, dropped: DropFlag) -> Option<F::Output> {
    let mut f = Some(Box::pin(f));
    core::future::poll_fn(move |cx| {
        if dropped.get() {
            f = None;
        }
        f.as_mut()
            .map_or(Poll::Ready(None), |f| f.as_mut().poll(cx).map(Some))
    })
    .await
}

fn writer<D: SimDevice + 'static>(mut db: DbBox<D>, op: Op, dropped: DropFlag) -> WriterTask<D> {
    Box::pin(async move {
        // The scratch stays out here, so a dropped step leaves it behind.
        let mut op = op;
        let out = unless_dropped(call(&mut db, &mut op), dropped).await;
        let scratch = match op {
            Op::Compact(c) => Some(c),
            _ => None,
        };
        let out = match (out, scratch) {
            (None, c) => Out::Dropped(c),
            (Some(Called::Step(r)), Some(c)) => Out::Compact(c, r),
            (Some(Called::Out(out)), _) => out,
            (Some(Called::Step(_)), None) => unreachable!("a step has a scratch"),
        };
        (db, out)
    })
}

/// What [`call`] returned: a step's result still lacks its scratch.
enum Called<D: SimDevice> {
    Out(Out<D>),
    Step(Res<Progress, D>),
}

/// The one `Db` call of `op`.
#[allow(clippy::future_not_send)] // the harness runs on one thread
async fn call<D: SimDevice>(db: &mut SimDb<D>, op: &mut Op) -> Called<D> {
        Called::Out(match op {
            Op::Open => Out::Open(db.open().await),
            Op::Put(k, v) => Out::Seq(db.put(k, v).await),
            Op::PutTtl(k, v, e) => Out::Seq(db.put_with_ttl(k, v, *e).await),
            Op::Delete(k) => Out::Seq(db.delete(k).await),
            Op::DeleteRange(a, b) => Out::Seq(db.delete_range(a, b).await),
            Op::Batch(b) => Out::Seq(db.write(b).await),
            Op::Flush => Out::Unit(db.flush().await),
            Op::Compact(c) => return Called::Step(db.compact_step(c).await),
            Op::Get { key, max_seq, now } => {
                let mut buf = vec![0u8; VAL_MAX];
                let r = db.get_at_with_time(key, &mut buf, *max_seq, *now).await;
                Out::Get(r.map(|n| n.map(|n| buf[..n].to_vec())))
            }
        })
}

/// A detached point read (ADR-0018): the probe was taken from the `Db`;
/// the table phase runs here over its own handle and manifest copy.
struct Reader<D: SimDevice> {
    key: Vec<u8>,
    want: Option<Vec<u8>>,
    task: Task<Res<Option<Vec<u8>>, D>>,
}

fn reader<D: SimDevice + 'static>(
    world: &Shared,
    db: &SimDb<D>,
    key: &[u8],
    max_seq: u64,
    now: u64,
) -> Task<Res<Option<Vec<u8>>, D>> {
    let probe: SimProbe = db.probe_memtable(key, max_seq).expect("probe");
    let manifest = Box::new(*db.manifest());
    let dev = D::open(world);
    Box::pin(async move {
        let mut scratch = Box::new(SimScratch::new());
        let mut buf = vec![0u8; VAL_MAX];
        let view = SimTables::new(&dev, &manifest, None);
        let r = view.resolve(&probe, &mut scratch, &mut buf, now).await;
        r.map(|n| n.map(|n| buf[..n].to_vec()))
    })
}

/// A detached merge quantum (ADR-0024) over its own handle.
fn merger<D: SimDevice + 'static>(
    world: &Shared,
    db: &SimDb<D>,
    mut c: Box<SimCompaction>,
    dropped: DropFlag,
) -> MergeTask<D> {
    let manifest = Box::new(*db.manifest());
    let mut dev = D::open(world);
    Box::pin(async move {
        let r = unless_dropped(c.merge_detached(&mut dev, &manifest), dropped).await;
        (c, r)
    })
}

/// A mutation in flight or failed, whose fate only a reopen tells.
#[derive(Clone)]
struct Maybe {
    base: u64,
    effects: Vec<Effect>,
    what: String,
}

/// One seed's run against one shape.
struct Sim<D: SimDevice> {
    plan: Plan,
    world: Shared,
    rng: Rng,
    model: Model,
    now: u64,
    tag: u32,
    /// Mutations whose fate is open, oldest first: at most
    /// [`MAYBES`] before the workload must flush.
    maybe: Vec<Maybe>,
    /// The writer op in flight, as a mutation, until it returns.
    inflight: Option<Maybe>,
    /// Writes are held back until a flush succeeds.
    must_flush: bool,
    /// Compaction runs to `Done` before anything else.
    must_compact: bool,
    snaps: Vec<u64>,
    scratch: Option<Box<SimCompaction>>,
    /// The scratch's last `compact_step` returned `More`.
    job_active: bool,
    db: Option<DbBox<D>>,
    writer: Option<WriterTask<D>>,
    readers: Vec<Reader<D>>,
    merge: Option<MergeTask<D>>,
    /// Set to drop the writer op, or the merge quantum, in flight.
    drop_writer: DropFlag,
    drop_merge: DropFlag,
    /// The attached read in flight: its key and what it must return.
    get_want: Option<(Vec<u8>, Option<Vec<u8>>)>,
    ops: u64,
    /// Flushes refused in a row for want of room.
    no_room: u32,
    summary: Summary,
}

fn is_sim<D: SimDevice>(e: &Error<D::E>, want: SimError) -> bool {
    matches!(e, Error::Device(d) if D::sim_error(d) == Some(want))
}

impl<D: SimDevice + 'static> Sim<D> {
    fn new(plan: Plan) -> Self {
        let world = World::new(
            BLOCK,
            DEVICE_BLOCKS,
            plan.medium,
            plan.faults,
            plan.seed ^ 0x5EED_FA17,
        );
        Self {
            rng: Rng::new(plan.seed),
            plan,
            world,
            model: Model::default(),
            now: 1,
            tag: 0,
            maybe: Vec::new(),
            inflight: None,
            must_flush: false,
            must_compact: false,
            snaps: Vec::new(),
            scratch: Some(Box::new(SimCompaction::new())),
            job_active: false,
            db: None,
            writer: None,
            readers: Vec::new(),
            merge: None,
            drop_writer: DropFlag::default(),
            drop_merge: DropFlag::default(),
            get_want: None,
            ops: 0,
            no_room: 0,
            summary: Summary::default(),
        }
    }

    /// Whether a read-side error is one the planted faults explain: a
    /// transient device error, or, with read flips on, a check that
    /// caught one.
    fn tolerable(&self, e: &Error<D::E>) -> bool {
        is_sim::<D>(e, SimError::Transient)
            || self.plan.faults.read_flip > 0
                && matches!(
                    e,
                    Error::CorruptBlock { .. } | Error::CorruptWal { .. } | Error::CorruptManifest
                )
    }

    fn cov(&mut self, what: &'static str) {
        *self.summary.coverage.entry(what).or_default() += 1;
    }

    fn powered(&self) -> bool {
        self.world.borrow().powered
    }

    fn db(&self) -> &SimDb<D> {
        self.db.as_deref().expect("the Db is home")
    }

    fn db_mut(&mut self) -> &mut SimDb<D> {
        self.db.as_deref_mut().expect("the Db is home")
    }

    /// Runs `f` with faults off, so the harness's own reads see the
    /// medium as it is.
    fn calm<T>(&self, f: impl FnOnce() -> T) -> T {
        let armed = self.world.borrow().armed;
        self.world.borrow_mut().armed = false;
        let t = f();
        self.world.borrow_mut().armed = armed;
        t
    }

    // ---- values ------------------------------------------------------

    /// A value no other put used: a tag, then filler.
    fn value(&mut self) -> Vec<u8> {
        self.tag += 1;
        let top = if self.rng.below(2) == 0 { 16 } else { VAL_MAX };
        let len = 4 + self.rng.index(top - 3);
        let mut v = vec![0u8; len];
        v[..4].copy_from_slice(&self.tag.to_le_bytes());
        let fill = self.tag.to_le_bytes()[0];
        for (i, b) in v.iter_mut().enumerate().skip(4) {
            *b = fill.wrapping_add(u8::try_from(i % 256).expect("small"));
        }
        v
    }

    const fn expire_at(&mut self) -> u64 {
        match self.rng.below(4) {
            0 => self.now,
            1 => self.now + 1 + self.rng.below(5),
            2 => self.now + 20 + self.rng.below(100),
            _ => 1 + self.rng.below(self.now),
        }
    }

    // ---- reading the store -------------------------------------------

    /// What the store answers for `key` at `max_seq`, faults off.
    fn read(&self, key: &[u8], max_seq: u64) -> Result<Option<Vec<u8>>, String> {
        let db = self.db();
        let now = self.now;
        self.calm(|| {
            let mut buf = vec![0u8; VAL_MAX];
            crate::block_on(db.get_at_with_time(key, &mut buf, max_seq, now))
                .map(|n| n.map(|n| buf[..n].to_vec()))
                .map_err(|e| format!("{e:?}"))
        })
    }

    /// Every key at the live view.
    fn observe(&self) -> BTreeMap<Vec<u8>, Result<Option<Vec<u8>>, String>> {
        all_keys()
            .into_iter()
            .map(|k| {
                let r = self.read(&k, u64::MAX);
                (k, r)
            })
            .collect()
    }

    fn matches(
        model: &Model,
        seen: &BTreeMap<Vec<u8>, Result<Option<Vec<u8>>, String>>,
        now: u64,
    ) -> Option<String> {
        for (k, got) in seen {
            let want = model.expect(k, u64::MAX, now);
            if got.as_ref() != Ok(&want) {
                return Some(format!(
                    "key {}: store {:?}, model {:?}",
                    String::from_utf8_lossy(k),
                    got.as_ref().map(|o| o.as_ref().map(|v| short(v))),
                    want.as_ref().map(|v| short(v)),
                ));
            }
        }
        None
    }

    /// The full check: every key at the live view and at every snapshot.
    fn check_all(&self, ctx: &str) {
        if let Some(diff) = Self::matches(&self.model, &self.observe(), self.now) {
            fail(ctx, &diff);
        }
        for &snap in &self.snaps {
            for k in all_keys() {
                let got = self.read(&k, snap);
                let want = self.model.expect(&k, snap, self.now);
                if got != Ok(want.clone()) {
                    fail(
                        ctx,
                        &format!(
                            "key {} at snapshot {snap}: store {got:?}, model {want:?}",
                            String::from_utf8_lossy(&k)
                        ),
                    );
                }
            }
        }
        if let Err(e) = self.db().check_invariants() {
            fail(ctx, &format!("check_invariants: {e}"));
        }
    }

    // ---- the run -----------------------------------------------------

    fn run(mut self) -> Summary {
        trace::note(format!("plan {:?}", self.plan));
        while self.ops < self.plan.steps {
            self.generation();
        }
        self.finish();
        self.summary.ops = self.ops;
        self.summary.stats = self.world.borrow().stats;
        self.summary
    }

    /// From power-on to the next power cut.
    fn generation(&mut self) {
        self.summary.generations += 1;
        let cut = {
            let mut w = self.world.borrow_mut();
            let span = match w.rng().below(10) {
                0..=2 => 8,
                3..=6 => 96,
                _ => 600,
            };
            let at = w.rng().below(span);
            let cut = (w.rng().below(10) < 8).then_some(at);
            w.arm_cut(cut);
            cut
        };
        trace::note(format!("power on; cut after {cut:?} media writes"));
        if !self.open() {
            return;
        }
        let quota = self.ops + 20 + self.rng.below(120);
        while self.powered() && self.ops < quota.min(self.plan.steps) {
            self.tick();
        }
        if self.powered() {
            // Quiesce, then pull the plug between ops.
            while self.powered() && (self.writer.is_some() || !self.readers.is_empty() || self.merge.is_some()) {
                self.poll_one();
            }
        }
        self.crash();
    }

    /// Drops everything the dead store held, and the power comes back.
    fn crash(&mut self) {
        if self.powered() {
            trace::note("power cut between ops".into());
            self.world.borrow_mut().power_off_now();
        }
        if let Some(m) = self.inflight.take() {
            trace::note(format!("{} was in flight: its fate is open", m.what));
            self.maybe.push(m);
        }
        self.writer = None;
        self.readers.clear();
        self.merge = None;
        self.db = None;
        self.snaps.clear();
        self.scratch = Some(Box::new(SimCompaction::new()));
        self.job_active = false;
        self.must_compact = false;
        self.get_want = None;
        self.world.borrow_mut().restart();
    }

    /// Opens a fresh `Db` on the world. False when the power died again.
    fn open(&mut self) -> bool {
        let mut transient = 0;
        let report = loop {
            let db = Box::new(SimDb::<D>::new(
                D::open(&self.world),
                config().with_compression_from_level(self.plan.compress_from),
            ));
            // Read flips strike during open too: recovery reads a block
            // that fails its check again before it believes it (ADR-0061,
            // issue #112).
            let (db, out) = Self::drive_alone(writer(db, Op::Open, DropFlag::default()));
            if !self.powered() {
                trace::note("power died during open".into());
                self.crash();
                return false;
            }
            let Out::Open(r) = out else { unreachable!() };
            match r {
                Ok(rep) => {
                    self.db = Some(db);
                    break rep;
                }
                Err(e) if self.tolerable(&e) && transient < 50 => {
                    transient += 1;
                    trace::note(format!("open: {e:?}, retrying"));
                }
                Err(e) => fail("open after a crash", &format!("{e:?}")),
            }
        };
        trace::note(format!("open: {report:?}"));
        self.cov("open");
        if report.recovered_records > 0 {
            self.cov("open: replayed the WAL");
        }
        let deep = (2..8).any(|l| self.db().manifest().level(l).is_some_and(|t| !t.is_empty()));
        if deep {
            self.cov("open: tables below level 1");
        }
        self.resolve_maybe();
        self.must_flush = false;
        self.check_all("after reopen");
        true
    }

    /// Decides the open mutations' fates from what the reopened store
    /// holds: each landed whole or not at all, never in part.
    fn resolve_maybe(&mut self) {
        let open = core::mem::take(&mut self.maybe);
        if open.is_empty() {
            return;
        }
        let seen = self.observe();
        let mut why = String::new();
        // Every subset of them, the one where none landed first.
        for landed in 0u32..1 << open.len() {
            let mut model = self.model.clone();
            for (i, m) in open.iter().enumerate() {
                if landed & (1 << i) != 0 {
                    model.apply(m.base, &m.effects);
                }
            }
            let Some(diff) = Self::matches(&model, &seen, self.now) else {
                for (i, m) in open.iter().enumerate() {
                    if landed & (1 << i) == 0 {
                        self.cov("open fate: did not land");
                        trace::note(format!("{} did not land", m.what));
                    } else {
                        self.cov("open fate: landed");
                        trace::note(format!("{} landed", m.what));
                    }
                }
                self.model = model;
                return;
            };
            let _ = write!(why, "\n  with fates {landed:#b}: {diff}");
        }
        let what: Vec<&str> = open.iter().map(|m| m.what.as_str()).collect();
        fail(
            "reopen",
            &format!("{what:?} landed in part, or acknowledged data is gone{why}"),
        );
    }

    /// Polls one task, chosen by the seed, to completion of the poll.
    fn poll_one(&mut self) {
        let n = usize::from(self.writer.is_some()) + self.readers.len() + usize::from(self.merge.is_some());
        if n == 0 {
            return;
        }
        let mut pick = self.rng.index(n);
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        if self.writer.is_some() {
            if pick == 0 {
                self.summary.polls += 1;
                if let Poll::Ready((db, out)) = self.writer.as_mut().expect("some").as_mut().poll(&mut cx) {
                    self.writer = None;
                    self.db = Some(db);
                    self.writer_done(out);
                } else if self.drops() {
                    self.drop_writer.set(true);
                }
                return;
            }
            pick -= 1;
        }
        if pick < self.readers.len() {
            self.summary.polls += 1;
            if let Poll::Ready(r) = self.readers[pick].task.as_mut().poll(&mut cx) {
                let rd = self.readers.swap_remove(pick);
                self.reader_done(&rd, r);
            }
            return;
        }
        self.summary.polls += 1;
        if let Poll::Ready((c, r)) = self.merge.as_mut().expect("some").as_mut().poll(&mut cx) {
            self.merge = None;
            self.merge_done(c, r);
        } else if self.drops() {
            self.drop_merge.set(true);
        }
    }

    /// Whether the caller drops the call that just returned `Pending`.
    /// Draws nothing in a seed that drops none, so those replay as before.
    const fn drops(&mut self) -> bool {
        self.plan.drop_call > 0 && self.rng.below(1000) < self.plan.drop_call as u64
    }

    /// Runs one future alone to completion (or until the power dies).
    fn drive_alone<T>(mut task: Task<T>) -> T {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        for _ in 0..POLL_LIMIT {
            if let Poll::Ready(t) = task.as_mut().poll(&mut cx) {
                return t;
            }
        }
        fail("drive", "a future never finished");
    }

    fn tick(&mut self) {
        if self.writer.is_none() && self.rng.below(3) != 0 {
            self.start_something();
        }
        self.poll_one();
        let busy = self.writer.is_some() || !self.readers.is_empty() || self.merge.is_some();
        if busy {
            self.summary.idle = 0;
        } else {
            self.summary.idle += 1;
            if self.summary.idle > 10_000 {
                fail("scheduler", "nothing runs and nothing starts: the harness wedged");
            }
        }
    }

    /// Whether table writes may run: no detached reader holds a manifest
    /// copy (ADR-0018).
    const fn tables_free(&self) -> bool {
        self.readers.is_empty()
    }

    fn start(&mut self, op: Op, inflight: Option<(u64, Vec<Effect>)>) {
        let name = op.name();
        trace::note(format!("> {name}"));
        self.inflight = inflight.map(|(base, effects)| Maybe {
            base,
            effects,
            what: name,
        });
        let db = self.db.take().expect("the Db is home");
        self.drop_writer = DropFlag::default();
        self.writer = Some(writer(db, op, self.drop_writer.clone()));
    }

    /// Starts a writer op, a detached read or a detached merge.
    #[allow(clippy::too_many_lines)]
    fn start_something(&mut self) {
        if self.must_compact {
            if self.tables_free() && self.merge.is_none() {
                let c = self.scratch.take().expect("home");
                self.start(Op::Compact(c), None);
            }
            return;
        }
        if self.must_flush {
            if self.tables_free() {
                self.start(Op::Flush, None);
            }
            return;
        }
        if self.merge.is_none()
            && self.scratch.as_ref().is_some_and(|c| c.wants_merge())
            && self.rng.below(2) == 0
        {
            // The job's merge leaves the `Db` (ADR-0024).
            let c = self.scratch.take().expect("home");
            trace::note("detached merge quantum".into());
            self.drop_merge = DropFlag::default();
            self.merge = Some(merger(&self.world, self.db(), c, self.drop_merge.clone()));
            return;
        }
        let base = self.db().next_seq() + 1;
        let roll = self.rng.below(100);
        match roll {
            0..=24 => {
                let k = key(self.rng.index(KEYS));
                let v = self.value();
                let eff = vec![Effect::Put { key: k.clone(), val: v.clone(), expire_at: 0 }];
                self.start(Op::Put(k, v), Some((base, eff)));
            }
            25..=29 => {
                let k = key(self.rng.index(KEYS));
                let v = self.value();
                let e = self.expire_at();
                let eff = vec![Effect::Put { key: k.clone(), val: v.clone(), expire_at: e }];
                self.start(Op::PutTtl(k, v, e), Some((base, eff)));
            }
            30..=38 => {
                let k = key(self.rng.index(KEYS));
                let eff = vec![Effect::Delete { key: k.clone() }];
                self.start(Op::Delete(k), Some((base, eff)));
            }
            39..=42 => {
                let a = self.rng.index(KEYS);
                let b = a + 1 + self.rng.index(6);
                let (start, end) = (key(a), key(b));
                let eff = vec![Effect::DeleteRange { start: start.clone(), end: end.clone() }];
                self.start(Op::DeleteRange(start, end), Some((base, eff)));
            }
            43..=49 => {
                let mut batch = Box::new(SimBatch::new());
                let mut eff = Vec::new();
                for _ in 0..=self.rng.index(6) {
                    let k = key(self.rng.index(KEYS));
                    if self.rng.below(3) == 0 {
                        if batch.delete(&k).is_ok() {
                            eff.push(Effect::Delete { key: k });
                        }
                    } else {
                        let v = self.value();
                        if batch.put(&k, &v).is_ok() {
                            eff.push(Effect::Put { key: k, val: v, expire_at: 0 });
                        }
                    }
                }
                if !eff.is_empty() {
                    self.start(Op::Batch(batch), Some((base, eff)));
                }
            }
            50..=55 => {
                if self.tables_free() {
                    self.start(Op::Flush, None);
                }
            }
            56..=65 => {
                if self.tables_free() && self.scratch.is_some() {
                    let mut c = self.scratch.take().expect("home");
                    if !self.job_active {
                        c.purge_before = if self.rng.below(2) == 0 { self.now } else { 0 };
                    }
                    self.start(Op::Compact(c), None);
                }
            }
            66..=67 => {
                if self.merge.is_none() {
                    let level = self.rng.index(4);
                    let r = self.db_mut().request_compaction(level);
                    trace::note(format!("request_compaction({level}): {r:?}"));
                }
            }
            68..=71 => {
                if self.snaps.len() < SNAPS && self.rng.below(2) == 0 {
                    let s = self.db_mut().snapshot().expect("under the limit");
                    trace::note(format!("snapshot {s}"));
                    self.snaps.push(s);
                } else if !self.snaps.is_empty() {
                    let s = self.snaps.swap_remove(self.rng.index(self.snaps.len()));
                    trace::note(format!("release snapshot {s}"));
                    self.db_mut().release_snapshot(s);
                }
                self.prune();
            }
            72..=74 => {
                self.now += 1 + self.rng.below(15);
                trace::note(format!("clock {}", self.now));
            }
            75..=84 => {
                let (k, max_seq) = self.read_target();
                let now = self.now;
                self.get_want = Some((k.clone(), self.model.expect(&k, max_seq, now)));
                self.start(Op::Get { key: k, max_seq, now }, None);
            }
            85..=94 => {
                let (k, max_seq) = self.read_target();
                let want = self.model.expect(&k, max_seq, self.now);
                trace::note(format!("detached read {} at {max_seq}", String::from_utf8_lossy(&k)));
                let task = reader(&self.world, self.db(), &k, max_seq, self.now);
                self.readers.push(Reader { key: k, want, task });
            }
            _ => {}
        }
    }

    fn read_target(&mut self) -> (Vec<u8>, u64) {
        let keys = all_keys();
        let k = keys[self.rng.index(keys.len())].clone();
        let max_seq = if !self.snaps.is_empty() && self.rng.below(3) == 0 {
            self.snaps[self.rng.index(self.snaps.len())]
        } else {
            u64::MAX
        };
        (k, max_seq)
    }

    fn prune(&mut self) {
        let floor = self.snaps.iter().copied().min().unwrap_or(u64::MAX);
        self.model.prune(floor);
    }

    #[allow(clippy::too_many_lines)] // one arm per kind of writer op
    fn writer_done(&mut self, out: Out<D>) {
        self.ops += 1;
        let inflight = self.inflight.take();
        if !self.powered() {
            // The power died under this op; `crash` takes it from here.
            self.inflight = inflight;
            return;
        }
        match out {
            Out::Open(_) => unreachable!("open runs alone"),
            Out::Seq(r) => {
                let m = inflight.expect("a mutation");
                match r {
                    Ok(seq) => {
                        trace::note(format!("< {}: seq {seq}", m.what));
                        if seq != m.base {
                            fail(&m.what, &format!("numbered {seq}, expected {}", m.base));
                        }
                        self.cov("mutation acknowledged");
                        self.model.apply(m.base, &m.effects);
                        self.prune();
                        self.check_keys(&m.effects, &m.what);
                    }
                    Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
                        trace::note(format!("< {}: full, flush first", m.what));
                        self.must_flush = true;
                    }
                    Err(Error::BatchTooLarge { .. }) => {
                        trace::note(format!("< {}: batch too large", m.what));
                    }
                    Err(e) if is_sim::<D>(&e, SimError::Transient) => {
                        self.cov("mutation failed: device error");
                        trace::note(format!("< {}: {e:?}; fate open until a flush", m.what));
                        self.maybe.push(m);
                        self.must_flush = true;
                    }
                    Err(e) => fail(&m.what, &format!("{e:?}")),
                }
            }
            Out::Unit(r) => match r {
                Ok(()) => {
                    self.cov("flush ok");
                    trace::note("< flush: ok".into());
                    self.must_flush = false;
                    self.no_room = 0;
                    for m in core::mem::take(&mut self.maybe) {
                        self.cov("open fate: retired by a flush");
                        trace::note(format!("{} is past the WAL head: it did not land", m.what));
                    }
                }
                Err(Error::NeedsCompaction) => {
                    self.no_room += 1;
                    trace::note("< flush: needs compaction".into());
                    if self.no_room > 40 {
                        fail("flush", "NeedsCompaction forever: compaction frees no room");
                    }
                    self.must_flush = true;
                    self.must_compact = true;
                }
                Err(Error::RegionFull) => {
                    self.no_room += 1;
                    trace::note("< flush: region full".into());
                    if self.no_room > 40 {
                        fail("flush", "RegionFull with a small live set: a write wedge");
                    }
                    self.must_flush = true;
                    for s in core::mem::take(&mut self.snaps) {
                        self.db_mut().release_snapshot(s);
                    }
                    let _ = self.db_mut().request_compaction(0);
                    self.must_compact = true;
                }
                Err(e) if self.tolerable(&e) => {
                    trace::note(format!("< flush: {e:?}"));
                    self.must_flush = self.must_flush || !self.maybe.is_empty();
                }
                Err(e) => fail("flush", &format!("{e:?}")),
            },
            Out::Compact(c, r) => {
                self.scratch = Some(c);
                match r {
                    Ok(p) => {
                        self.cov(if p == Progress::More { "compact_step: more" } else { "compact_step: done" });
                        trace::note(format!("< compact_step: {p:?}"));
                        self.job_active = p == Progress::More;
                        if p == Progress::Done && !self.db().compaction_pending() {
                            self.must_compact = false;
                        }
                    }
                    Err(e) if self.tolerable(&e) => {
                        trace::note(format!("< compact_step: {e:?}"));
                        self.job_active = false;
                    }
                    Err(e) => fail("compact_step", &format!("{e:?}")),
                }
            }
            Out::Dropped(c) => {
                trace::note("< the call was dropped".into());
                self.get_want = None;
                if let Some(c) = c {
                    self.cov("compact_step: dropped");
                    self.scratch = Some(c);
                    self.job_active = false;
                } else if let Some(m) = inflight {
                    // As after a device error: a reopen tells.
                    self.cov("mutation dropped");
                    // Its keys read as if it never ran.
                    self.check_keys(&m.effects, &m.what);
                    self.maybe.push(m);
                    // Mostly the host writes on without a flush.
                    self.must_flush = self.maybe.len() >= MAYBES || self.rng.below(4) == 0;
                } else {
                    self.cov("flush or get: dropped");
                }
            }
            Out::Get(r) => {
                let (k, want) = self.get_want.take().expect("a get was in flight");
                match r {
                    Ok(got) if got == want => self.cov(if got.is_some() { "get: value" } else { "get: absent" }),
                    Ok(got) => fail(
                        "get",
                        &format!(
                            "key {}: store {:?}, model {:?}",
                            String::from_utf8_lossy(&k),
                            got.as_ref().map(|v| short(v)),
                            want.as_ref().map(|v| short(v))
                        ),
                    ),
                    Err(e) if self.tolerable(&e) => {}
                    Err(e) => fail("get", &format!("{e:?}")),
                }
            }
        }
    }

    /// After an acknowledged mutation, its keys read back as the model says.
    fn check_keys(&self, effects: &[Effect], what: &str) {
        for e in effects {
            let keys: Vec<Vec<u8>> = match e {
                Effect::Put { key, .. } | Effect::Delete { key } => vec![key.clone()],
                Effect::DeleteRange { start, .. } => vec![start.clone()],
            };
            for k in keys {
                let got = self.read(&k, u64::MAX);
                let want = self.model.expect(&k, u64::MAX, self.now);
                if got != Ok(want.clone()) {
                    fail(
                        what,
                        &format!(
                            "read back {}: store {got:?}, model {want:?}",
                            String::from_utf8_lossy(&k)
                        ),
                    );
                }
            }
        }
    }

    fn reader_done(&mut self, rd: &Reader<D>, r: Res<Option<Vec<u8>>, D>) {
        if !self.powered() {
            return;
        }
        match r {
            Ok(got) if got == rd.want => self.cov(if got.is_some() { "detached read: value" } else { "detached read: absent" }),
            Ok(got) => fail(
                "detached read",
                &format!(
                    "key {}: store {:?}, model at the probe {:?}",
                    String::from_utf8_lossy(&rd.key),
                    got.as_ref().map(|v| short(v)),
                    rd.want.as_ref().map(|v| short(v))
                ),
            ),
            Err(e) if self.tolerable(&e) => {}
            Err(e) => fail("detached read", &format!("{e:?}")),
        }
    }

    fn merge_done(&mut self, c: Box<SimCompaction>, r: Option<Res<Detached, D>>) {
        self.scratch = Some(c);
        if !self.powered() {
            return;
        }
        let Some(r) = r else {
            self.cov("detached merge quantum: dropped");
            trace::note("< the merge quantum was dropped".into());
            return;
        };
        match r {
            Ok(d) => {
                self.cov("detached merge quantum");
                trace::note(format!("< merge quantum: {d:?}"));
            }
            Err(e) if self.tolerable(&e) => {
                trace::note(format!("< merge quantum: {e:?}"));
            }
            Err(e) => fail("detached merge", &format!("{e:?}")),
        }
    }

    /// The end of the seed: faults off, everything settles, and a clean
    /// reopen must change nothing.
    fn finish(&mut self) {
        let lie = self.world.borrow().faults.lie;
        self.world.borrow_mut().faults = Faults { lie, ..Faults::NONE };
        self.world.borrow_mut().arm_cut(None);
        if !self.open() {
            fail("finish", "the power died with no cut armed");
        }
        self.check_all("final");
        let db = self.db.take().expect("home");
        let mut dev = db.into_device();
        let _ = crate::block_on(core::future::poll_fn(|cx| horton::BlockDevice::poll_flush(&mut dev, cx)));
        drop(dev);
        self.db = None;
        if !self.open() {
            fail("finish", "the power died with no cut armed");
        }
        self.check_all("final, after a clean reopen");
        if self.world.borrow().program_rule_broken {
            fail("finish", "a NOR program set a bit without an erase");
        }
    }
}

fn short(v: &[u8]) -> String {
    if v.len() >= 4 {
        format!("tag {} ({} B)", u32::from_le_bytes([v[0], v[1], v[2], v[3]]), v.len())
    } else {
        format!("{v:?}")
    }
}

fn fail(ctx: &str, msg: &str) -> ! {
    panic!("{ctx}: {msg}")
}

/// Runs one seed's plan on this shape.
pub fn run<D: SimDevice + 'static>(plan: Plan) -> Summary {
    Sim::<D>::new(plan).run()
}
