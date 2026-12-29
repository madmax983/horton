//! Deterministic simulation testing (ADR-0058).
//!
//! One seed fixes a whole run: the store's shape, the medium it sits on,
//! which faults strike and how often, the workload, the order the
//! scheduler polls its tasks in, every power cut and every torn byte.
//! The same seed replays the same run, failure included.
//!
//! What a run does, in a loop of power-on to power-cut generations:
//!
//! - **Opens** a fresh `Db` on the medium as the last cut left it.
//! - **Runs a workload** of puts, TTL puts, deletes, range deletes,
//!   batches, flushes, compaction steps, compaction requests, snapshots
//!   and reads. The writer's ops, detached point reads (ADR-0018) and
//!   detached merge quanta (ADR-0024) are separate tasks; a seeded
//!   scheduler picks which one to poll next, and the devices return
//!   `Pending` at random, so the store's futures are suspended at any
//!   I/O and interleaved with each other. The harness keeps the rules
//!   those ADRs give callers: no table writes while a detached reader
//!   holds a manifest copy, no `compact_step` while its scratch is out.
//! - **Strikes faults**: transient read, write and flush errors (a
//!   failed write lands nothing, all of it, or part of it), and a power
//!   cut at a seeded media write. The medium is a block device, with or
//!   without a volatile write cache (power loss lands an arbitrary
//!   subset of unflushed writes, each whole, torn or lost), or NOR flash
//!   through the library's `FlashBlockDevice`, where a cut erase leaves
//!   a partly erased sector and a cut program a partly programmed one.
//! - **Drops calls**: a future that returned `Pending` is sometimes
//!   dropped, as a timeout drops it, and the run carries on with the same
//!   `Db` and scratch (ADR-0088).
//! - **Checks against a model** (`dst/model.rs`, on
//!   `horton::model::model_visible_value`): every acknowledged mutation
//!   reads back; every read, attached or detached, returns what the
//!   model says at its watermark; after every reopen every key matches
//!   and the mutation that was in flight (or failed with a device error)
//!   landed whole or not at all; `check_invariants` holds; a clean
//!   reopen at the end changes nothing.
//!
//! Replay a failure with the seed it prints:
//!
//! ```text
//! HORTON_DST_SEED=0x1234 cargo test --test dst replay -- --nocapture
//! ```
//!
//! Sweeps: `HORTON_DST_SEEDS` (seeds per sweep test), `HORTON_DST_FROM`
//! (first seed) and `HORTON_DST_STEPS` (writer ops per seed), or
//! `cargo xtask dst`.

#[path = "dst/model.rs"]
mod model;
#[path = "dst/rng.rs"]
mod rng;
#[path = "dst/trace.rs"]
mod trace;
#[path = "dst/world.rs"]
mod world;

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use rng::Rng;
use world::{BlockHandle, Faults, Lie, Medium, NorHandle, Stats};

/// A waker that does nothing: the scheduler polls tasks itself.
fn noop_waker() -> Waker {
    Waker::noop().clone()
}

/// Polls `f` to completion. Devices may return `Pending`; they are ready
/// again on the next poll.
fn block_on<F: Future>(f: F) -> F::Output {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut f = pin!(f);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
}

/// The store shapes a seed picks from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// 4 KiB blocks, seven levels, a block cache: a host store.
    Host,
    /// 4 KiB blocks, short keys and values, a manifest ring: firmware.
    Firmware,
    /// 512-byte blocks: an SD card, batches that span WAL blocks.
    Small,
}

/// Everything a seed decides before the run starts.
#[derive(Debug, Clone, Copy)]
pub struct Plan {
    seed: u64,
    shape: Shape,
    medium: Medium,
    faults: Faults,
    steps: u64,
    /// `Config::compression_from_level`: 0 (every flush and compaction
    /// output compressed, issue #96) for a third of the seeds, else the
    /// default.
    compress_from: u8,
    /// How often, per thousand polls that return `Pending`, the caller
    /// drops the future and carries on (a timeout, or the losing arm of a
    /// `select`, ADR-0088). Needs `Faults::pending` to strike.
    drop_call: u32,
}

impl Plan {
    /// The plan for `seed`: swarm testing, so each seed turns on its own
    /// mix of faults at its own rates.
    fn new(seed: u64, steps: u64) -> Self {
        let mut r = Rng::new(seed ^ 0x0D57_0D57_0D57_0D57);
        let shape = match r.below(3) {
            0 => Shape::Host,
            1 => Shape::Firmware,
            _ => Shape::Small,
        };
        let medium = match (shape, r.below(3)) {
            (Shape::Small, _) | (_, 0) => Medium::Block {
                volatile: r.below(2) == 0,
            },
            (_, 1) => Medium::Block { volatile: true },
            _ => Medium::Nor,
        };
        let flips = r.below(4) == 0;
        let mut rate = |max: u64| {
            if r.below(2) == 0 {
                0
            } else {
                u32::try_from(1 + r.below(max)).expect("small")
            }
        };
        let mut faults = Faults {
            pending: rate(400),
            pending_starts: false,
            read_err: rate(15),
            write_err: rate(15),
            flush_err: rate(30),
            read_flip: if flips { rate(10) } else { 0 },
            lie: None,
        };
        // Drawn last, so the draws above keep their meaning for old seeds.
        let compress_from = if r.below(3) == 0 {
            0
        } else {
            horton::DEFAULT_COMPRESSION_FROM_LEVEL
        };
        let drop_call = if r.below(2) == 0 {
            0
        } else {
            u32::try_from(1 + r.below(100)).expect("small")
        };
        faults.pending_starts = drop_call > 0;
        Self {
            seed,
            shape,
            medium,
            faults,
            steps,
            compress_from,
            drop_call,
        }
    }
}

/// What a run did, to show the faults fired.
#[derive(Debug, Default, Clone)]
pub struct Summary {
    /// How often each interesting thing happened.
    coverage: std::collections::BTreeMap<&'static str, u64>,
    generations: u64,
    ops: u64,
    polls: u64,
    idle: u64,
    stats: Stats,
}

mod host {
    horton::db_types! {
        block: 4096,
        key_max: 32,
        val_max: 128,
        memtable_entries: 64,
        memtable_arena: 4096,
        levels: 7,
        tables_per_level: 4,
        bloom_bytes: 1024,
        cache_blocks: 8;
        pub type Db = SimDb;
        pub type Compaction = SimCompaction;
        pub type TableView = SimTables;
        pub type MemProbe = SimProbe;
        pub type ReadScratch = SimScratch;
    }
    pub const BLOCK: usize = 4096;
    pub const KEY_MAX: usize = 32;
    pub const VAL_MAX: usize = 128;
    pub const DEVICE_BLOCKS: u64 = 2 * SimDb::<crate::world::BlockHandle<BLOCK>>::MIN_DEVICE_BLOCKS;
    // A few hundred blocks: the narrowing is exact.
    #[allow(clippy::cast_possible_truncation)]
    pub const NOR_BLOCKS: usize = DEVICE_BLOCKS as usize;
    pub const fn config() -> horton::Config {
        horton::Config::whole_device(DEVICE_BLOCKS)
    }
    include!("dst/run.rs");
}

mod firmware {
    horton::db_types! {
        block: 4096,
        key_max: 16,
        val_max: 48,
        memtable_entries: 32,
        memtable_arena: 1536,
        levels: 4,
        tables_per_level: 4,
        bloom_bytes: 256,
        cache_blocks: 2;
        pub type Db = SimDb;
        pub type Compaction = SimCompaction;
        pub type TableView = SimTables;
        pub type MemProbe = SimProbe;
        pub type ReadScratch = SimScratch;
    }
    pub const BLOCK: usize = 4096;
    pub const KEY_MAX: usize = 16;
    pub const VAL_MAX: usize = 48;
    pub const DEVICE_BLOCKS: u64 =
        2 * SimDb::<crate::world::BlockHandle<BLOCK>>::MIN_DEVICE_BLOCKS + 8;
    // A few hundred blocks: the narrowing is exact.
    #[allow(clippy::cast_possible_truncation)]
    pub const NOR_BLOCKS: usize = DEVICE_BLOCKS as usize;
    pub const fn config() -> horton::Config {
        horton::Config::whole_device(DEVICE_BLOCKS).with_manifest_ring(4)
    }
    include!("dst/run.rs");
}

mod small {
    horton::db_types! {
        block: 512,
        key_max: 16,
        val_max: 48,
        memtable_entries: 16,
        memtable_arena: 1024,
        levels: 4,
        tables_per_level: 4,
        bloom_bytes: 64,
        cache_blocks: 2;
        pub type Db = SimDb;
        pub type Compaction = SimCompaction;
        pub type TableView = SimTables;
        pub type MemProbe = SimProbe;
        pub type ReadScratch = SimScratch;
    }
    pub const BLOCK: usize = 512;
    pub const KEY_MAX: usize = 16;
    pub const VAL_MAX: usize = 48;
    pub const DEVICE_BLOCKS: u64 = 2 * SimDb::<crate::world::BlockHandle<BLOCK>>::MIN_DEVICE_BLOCKS;
    pub const fn config() -> horton::Config {
        horton::Config::whole_device(DEVICE_BLOCKS)
    }
    include!("dst/run.rs");
}

/// Runs one seed. On failure, prints the seed, how to replay it and the
/// run's last events, then fails.
fn run_seed(seed: u64, steps: u64) -> Summary {
    try_seed(seed, steps).unwrap_or_else(|panic| resume_unwind(panic))
}

/// Runs one seed. On failure, prints one self-contained report (the
/// xtask parses it to file an issue: `gates::dst_failures`) and returns
/// the panic.
fn try_seed(seed: u64, steps: u64) -> std::thread::Result<Summary> {
    let plan = Plan::new(seed, steps);
    run_plan(plan).inspect_err(|panic| {
        let why = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("(no message)");
        // One `eprintln!` holds stderr's lock for the whole report, so
        // the sweeps running beside it cannot interleave lines into it.
        eprintln!(
            "\nDST seed {seed:#x} failed: {plan:?}\n\
             panic: {}\n\
             replay: HORTON_DST_SEED={seed:#x} HORTON_DST_STEPS={steps} \
             cargo test --release --test dst replay -- --nocapture\n\
             last events, oldest first:\n{}\
             DST end of seed {seed:#x}",
            why.replace('\n', "\n       "),
            trace::dump()
        );
    })
}

/// Runs `plan`, catching a failure.
fn run_plan(plan: Plan) -> std::thread::Result<Summary> {
    trace::clear();
    catch_unwind(AssertUnwindSafe(|| match (plan.shape, plan.medium) {
        (Shape::Host, Medium::Nor) => host::run::<NorHandle<4096, { host::NOR_BLOCKS }>>(plan),
        (Shape::Host, _) => host::run::<BlockHandle<4096>>(plan),
        (Shape::Firmware, Medium::Nor) => {
            firmware::run::<NorHandle<4096, { firmware::NOR_BLOCKS }>>(plan)
        }
        (Shape::Firmware, _) => firmware::run::<BlockHandle<4096>>(plan),
        (Shape::Small, _) => small::run::<BlockHandle<512>>(plan),
    }))
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    let v = v.trim();
    let parsed = v
        .strip_prefix("0x")
        .map_or_else(|| v.parse(), |hex| u64::from_str_radix(hex, 16));
    Some(parsed.unwrap_or_else(|_| panic!("{name}={v} is not a number")))
}

/// Writer ops per seed.
fn steps() -> u64 {
    env_u64("HORTON_DST_STEPS").unwrap_or(if cfg!(debug_assertions) { 300 } else { 1_500 })
}

/// Runs sweep `part` of [`PARTS`]: its share of the seeds.
fn sweep(part: u64) {
    if std::env::var_os("HORTON_DST_SEED").is_some() {
        return; // replaying one seed: `replay` runs it.
    }
    let seeds =
        env_u64("HORTON_DST_SEEDS").unwrap_or(if cfg!(debug_assertions) { 24 } else { 200 });
    let from = env_u64("HORTON_DST_FROM").unwrap_or(0xD57_0000);
    let steps = steps();
    // Nightly runs keep going past a failing seed, so one run reports
    // every seed that fails (`cargo xtask dst --file-issues`).
    let keep_going = std::env::var_os("HORTON_DST_KEEP_GOING").is_some();
    let mut failed = Vec::new();
    let mut total = Summary::default();
    for i in 0..seeds {
        let seed = from + i * PARTS + part;
        let s = if keep_going {
            let Ok(s) = try_seed(seed, steps) else {
                failed.push(seed);
                continue;
            };
            s
        } else {
            run_seed(seed, steps)
        };
        total.generations += s.generations;
        total.ops += s.ops;
        total.polls += s.polls;
        total.stats.pendings += s.stats.pendings;
        total.stats.transient += s.stats.transient;
        total.stats.cuts += s.stats.cuts;
        total.stats.flips += s.stats.flips;
        total.stats.writes += s.stats.writes;
        for (k, v) in s.coverage {
            *total.coverage.entry(k).or_default() += v;
        }
    }
    eprintln!(
        "dst sweep {part}: {seeds} seeds from {from:#x}, {} ops, {} power cuts, \
         {} transient faults, {} read flips, {} pendings, {} media writes",
        total.ops,
        total.stats.cuts,
        total.stats.transient,
        total.stats.flips,
        total.stats.pendings,
        total.stats.writes
    );
    for (k, v) in &total.coverage {
        eprintln!("  {k}: {v}");
    }
    assert!(
        failed.is_empty(),
        "dst sweep {part}: {} seeds failed: {failed:#x?}",
        failed.len()
    );
    assert!(
        total.stats.cuts > seeds,
        "power cuts should fire in most generations"
    );
}

/// The sweep is split so the test harness runs the parts in parallel.
const PARTS: u64 = 4;

#[test]
fn sweep_0() {
    sweep(0);
}

#[test]
fn sweep_1() {
    sweep(1);
}

#[test]
fn sweep_2() {
    sweep(2);
}

#[test]
fn sweep_3() {
    sweep(3);
}

/// Seeds that found bugs, kept as regressions. Four struck a manifest
/// commit that failed with a device error but landed, then cut the power
/// while the next flush or compaction rewrote the slot that manifest
/// named (ADR-0058, `tests/manifest_commit_error.rs`). Three flipped a
/// bit in a read during `open`, which recovery took for a torn block
/// (ADR-0061, `tests/read_glitch_at_open.rs`).
/// One cut the power inside two manifest commits in a row (ADR-0086,
/// `tests/manifest_commit_error.rs`).
#[test]
fn seeds_that_found_bugs() {
    // The first four found the failed manifest commit that landed
    // (ADR-0058); the next three, read flips during open (ADR-0061);
    // the last, two torn manifest commits in a row (ADR-0086).
    for seed in [
        0x100_0054, 0x100_0073, 0x100_0079, 0x100_00b6, 0x200_003c, 0x200_0005, 0x200_0043,
        0xd57_011c,
    ] {
        run_seed(seed, 1_500);
    }
}

/// Replays the one seed in `HORTON_DST_SEED`.
#[test]
fn replay() {
    if let Some(seed) = env_u64("HORTON_DST_SEED") {
        let s = run_seed(seed, steps());
        eprintln!("seed {seed:#x}: {s:?}");
    }
}

/// The harness is not vacuous: over a device that breaks its contract,
/// as a broken store would break its own, some seed fails.
fn catches(lie: Lie, medium: Medium) {
    let caught = (0..16).find(|&i| {
        let mut plan = Plan::new(0xBAD_0000 + i, 300);
        plan.shape = Shape::Host;
        plan.medium = medium;
        plan.faults = Faults {
            lie: Some(lie),
            ..Faults::NONE
        };
        eprintln!("(a failure planted on purpose may print below)");
        run_plan(plan).is_err()
    });
    assert!(caught.is_some(), "no seed noticed a device that {lie:?}");
}

#[test]
fn harness_catches_a_flush_that_lands_nothing() {
    catches(Lie::Flush, Medium::Block { volatile: true });
}

#[test]
fn harness_catches_a_write_that_lands_nothing() {
    catches(Lie::DropWrite, Medium::Block { volatile: false });
}
