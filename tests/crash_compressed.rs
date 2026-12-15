//! Crash and torn writes inside compressed flushes and compressed
//! compaction seals (issue #96).
//!
//! ADR-0050 moved the compressor's staging into borrowed buffers: a flush
//! stages compressed blocks in the decompression scratch, and a compaction
//! seal stages them in its `raw` buffer. The crash suites
//! (`crash_flush.rs`, `crash_compact.rs`, `crash_torn.rs`) all run with
//! the default threshold, under which level 0 and level 1 tables are
//! raw, so none of their crash points ever lands inside a compressed
//! block. This file runs a mixed script with compression from level 0,
//! so every flush and every compaction output compresses, and tears or
//! drops every one of its block writes in turn.
//!
//! The oracle: after a reopen, the store holds exactly the model's state
//! after some prefix of the script's writes. That prefix includes every
//! write whose device writes all landed, and no write that started after
//! the fault. The reopened store passes `check_invariants`, compacts to
//! idle, takes a new write, flushes, and reopens again to the same state:
//! the orphaned compressed blocks of a lost job are reclaimed, never read.

mod common;

use std::collections::BTreeMap;
use std::future::poll_fn;

use common::{Lcg, MemDevice, TestDb, TornDevice, block_on, test_config};
use horton::{BlockDevice, Compaction, Config, Progress};

const BLOCK: usize = 4096;
/// The CRC trailer at the end of every block.
const CRC_LEN: usize = 4;
/// Keys in the script's pool: small enough that puts overwrite and
/// deletes hit live keys.
const KEYS: usize = 40;

type TestCompaction = Compaction<4096, 256, 1024, 1024>;

/// One step of the script.
#[derive(Clone, Debug)]
enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    DeleteRange(Vec<u8>, Vec<u8>),
    Flush,
    /// Drives compaction until nothing is pending.
    Compact,
}

impl Op {
    /// Whether the op changes the logical map.
    const fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Put(..) | Self::Delete(_) | Self::DeleteRange(..)
        )
    }
}

const fn config() -> Config {
    test_config().with_compression_from_level(0)
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

/// A value that compresses well and varies in size, so tables span
/// more than one data block.
fn value(i: usize, n: u64) -> Vec<u8> {
    let mut v = format!("value {i} version {n}:").into_bytes();
    let len = 160 + usize::try_from(n % 5).unwrap_or(0) * 60;
    v.resize(len, b'a' + u8::try_from(i % 26).unwrap_or(0));
    v
}

/// A deterministic script: rounds of a few writes, a flush, and a
/// compaction to idle, enough rounds that level 0 compacts into level 1
/// and level 1 into level 2.
fn script() -> Vec<Op> {
    let mut rng = Lcg::new(96);
    let mut ops = Vec::new();
    for round in 0..14u64 {
        for _ in 0..6 {
            let i = rng.next_bounded(KEYS);
            match rng.next_bounded(10) {
                0 => ops.push(Op::Delete(key(i))),
                1 if round % 3 == 2 => {
                    let j = (i + 1 + rng.next_bounded(4)).min(KEYS);
                    ops.push(Op::DeleteRange(key(i), key(j)));
                }
                _ => ops.push(Op::Put(key(i), value(i, rng.next()))),
            }
        }
        ops.push(Op::Flush);
        ops.push(Op::Compact);
    }
    ops
}

/// The model's map after each prefix of the script's mutating ops:
/// `states[k]` is the map after the first `k` of them.
fn model_states(ops: &[Op]) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    let mut map = BTreeMap::new();
    let mut states = vec![map.clone()];
    for op in ops {
        match op {
            Op::Put(k, v) => {
                map.insert(k.clone(), v.clone());
            }
            Op::Delete(k) => {
                map.remove(k);
            }
            Op::DeleteRange(a, b) => map.retain(|k, _| k < a || k >= b),
            Op::Flush | Op::Compact => continue,
        }
        states.push(map.clone());
    }
    states
}

/// Applies one op. An error means the fault has already struck (a
/// compaction read a block that never landed): the process is dead and
/// the caller stops.
fn apply<D: BlockDevice>(db: &mut TestDb<D>, c: &mut TestCompaction, op: &Op) -> Result<(), ()> {
    match op {
        Op::Put(k, v) => block_on(db.put(k, v)).map(drop).map_err(drop),
        Op::Delete(k) => block_on(db.delete(k)).map(drop).map_err(drop),
        Op::DeleteRange(a, b) => block_on(db.delete_range(a, b)).map(drop).map_err(drop),
        Op::Flush => block_on(db.flush()).map(drop).map_err(drop),
        Op::Compact => {
            while db.compaction_pending() {
                while block_on(db.compact_step(c)).map_err(drop)? == Progress::More {}
            }
            Ok(())
        }
    }
}

/// For each mutating op, in order: the device's attempted-write count
/// when it started and when it returned.
type Spans = Vec<(usize, usize)>;

/// Runs the script on a fault device until it ends or an op fails.
/// Returns the device, each completed or started mutating op's span (an
/// op that failed records `usize::MAX` as its end), and the writes
/// attempted.
fn run(
    ops: &[Op],
    torn_at: usize,
    torn_len: usize,
    in_place: bool,
) -> (MemDevice<BLOCK>, Spans, usize) {
    let inner = MemDevice::<BLOCK>::new();
    let dev = if in_place {
        TornDevice::<_, BLOCK>::in_place(inner, torn_at, torn_len)
    } else {
        TornDevice::<_, BLOCK>::new(inner, torn_at, torn_len)
    };
    let mut db = TestDb::new(dev, config());
    block_on(db.open()).expect("open on a blank device");
    let mut c = TestCompaction::new();
    let mut spans = Vec::new();
    for op in ops {
        let start = db.device().writes();
        let ok = apply(&mut db, &mut c, op).is_ok();
        if op.mutates() {
            let end = if ok { db.device().writes() } else { usize::MAX };
            spans.push((start, end));
        }
        if !ok {
            break;
        }
    }
    let writes = db.device().writes();
    (db.into_device().into_inner(), spans, writes)
}

/// Whether data block `id` is stored compressed: bit 15 of the restart
/// count, the last `u16` before the CRC (ADR-0008).
fn compressed<D: BlockDevice>(dev: &D, id: u64) -> bool
where
    D::Error: std::fmt::Debug,
{
    let mut buf = [0u8; BLOCK];
    block_on(poll_fn(|cx| dev.poll_read_block(cx, id, &mut buf))).expect("read");
    let at = BLOCK - CRC_LEN - 2;
    u16::from_le_bytes([buf[at], buf[at + 1]]) & 0x8000 != 0
}

/// Per level: (compressed data blocks, data blocks) over its tables.
fn census<D: BlockDevice>(db: &TestDb<D>) -> Vec<(usize, usize)>
where
    D::Error: std::fmt::Debug,
{
    (0..7)
        .map(|level| {
            let mut c = 0;
            let mut n = 0;
            for t in db.level_tables(level).unwrap_or(&[]) {
                let end = t.rdel_first().expect("rdel section");
                for id in t.first_block..end {
                    n += 1;
                    c += usize::from(compressed(db.device(), id));
                }
            }
            (c, n)
        })
        .collect()
}

fn live_map(db: &TestDb<MemDevice<BLOCK>>) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut map = BTreeMap::new();
    let mut buf = [0u8; 2048];
    for i in 0..=KEYS {
        let k = key(i);
        if let Some(n) = block_on(db.get(&k, &mut buf)).expect("get") {
            map.insert(k, buf[..n].to_vec());
        }
    }
    map
}

/// Reopens a faulted image and checks it against the model; then drives
/// it on to prove the store is usable and reopens it again.
fn check_recovery(
    dev: MemDevice<BLOCK>,
    spans: &Spans,
    landed: usize,
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    case: &str,
) {
    // Ops whose every write landed must survive; ops that started after
    // the fault cannot have.
    let durable = spans.iter().take_while(|&&(_, end)| end <= landed).count();
    let started = spans
        .iter()
        .take_while(|&&(start, _)| start <= landed)
        .count();

    let mut db = TestDb::new(dev, config());
    block_on(db.open()).unwrap_or_else(|e| panic!("{case}: reopen failed: {e:?}"));
    db.check_invariants()
        .unwrap_or_else(|e| panic!("{case}: invariant after reopen: {e}"));
    let map = live_map(&db);
    let Some(k) = (durable..=started).find(|&k| states[k] == map) else {
        panic!(
            "{case}: recovered map matches no prefix in {durable}..={started}\n\
             recovered keys: {:?}",
            map.keys()
                .map(|k| String::from_utf8_lossy(k))
                .collect::<Vec<_>>()
        );
    };

    // The store keeps working: compact to idle, write, flush, reopen.
    let mut c = TestCompaction::new();
    apply(&mut db, &mut c, &Op::Compact).unwrap_or_else(|()| panic!("{case}: compaction failed"));
    let mut want = states[k].clone();
    let (nk, nv) = (key(KEYS), value(KEYS, 7));
    block_on(db.put(&nk, &nv)).unwrap_or_else(|e| panic!("{case}: put failed: {e:?}"));
    block_on(db.flush()).unwrap_or_else(|e| panic!("{case}: flush failed: {e:?}"));
    want.insert(nk, nv);
    db.check_invariants()
        .unwrap_or_else(|e| panic!("{case}: invariant after recovery work: {e}"));
    assert_eq!(live_map(&db), want, "{case}: map after recovery work");

    let mut db = TestDb::new(db.into_device(), config());
    block_on(db.open()).unwrap_or_else(|e| panic!("{case}: second reopen failed: {e:?}"));
    db.check_invariants()
        .unwrap_or_else(|e| panic!("{case}: invariant after second reopen: {e}"));
    assert_eq!(live_map(&db), want, "{case}: map after second reopen");
}

/// The script's total block writes, with no fault.
fn total_writes(ops: &[Op]) -> usize {
    let (_, spans, writes) = run(ops, usize::MAX, BLOCK, false);
    assert_eq!(
        spans.len(),
        model_states(ops).len() - 1,
        "a clean run failed"
    );
    assert!(
        spans.iter().all(|&(_, end)| end != usize::MAX),
        "a clean run failed"
    );
    writes
}

/// The premise: with no fault, the script compresses data blocks at
/// level 0 and in compaction outputs deeper down, and ends at the
/// model's final state. Without this the sweeps below test raw blocks.
#[test]
fn the_script_compresses_flushes_and_compaction_outputs() {
    let ops = script();
    let states = model_states(&ops);
    let dev = TornDevice::<_, BLOCK>::new(MemDevice::<BLOCK>::new(), usize::MAX, BLOCK);
    let mut db = TestDb::new(dev, config());
    block_on(db.open()).expect("open");
    let mut c = TestCompaction::new();
    let mut seen_l0 = false;
    for op in &ops {
        apply(&mut db, &mut c, op).expect("clean run");
        if matches!(op, Op::Flush) {
            seen_l0 |= census(&db)[0].0 > 0;
        }
    }
    assert!(seen_l0, "no flush wrote a compressed level-0 data block");
    let mut db = TestDb::new(db.into_device().into_inner(), config());
    block_on(db.open()).expect("reopen");
    let deep: usize = census(&db)[1..].iter().map(|&(c, _)| c).sum();
    assert!(
        deep > 0,
        "no compaction output compressed: {:?}",
        census(&db)
    );
    let multi = (1..7).any(|l| db.level_tables(l).is_some_and(|t| !t.is_empty()));
    assert!(multi, "compaction never wrote below level 0");
    assert_eq!(&live_map(&db), states.last().expect("states"));
}

/// Every write of the script dropped in turn (the write and everything
/// after it never land), and torn at a few lengths, onto erased blocks.
#[test]
fn every_crash_and_tear_in_a_compressed_script_recovers() {
    sweep(false);
}

/// The same, tearing in place: a torn block keeps the old bytes past the
/// tear. Table slots are recycled, so a torn compressed block's tail is
/// often an older table's compressed data, and must still fail its CRC.
#[test]
fn every_in_place_tear_in_a_compressed_script_recovers() {
    sweep(true);
}

fn sweep(in_place: bool) {
    let ops = script();
    let states = model_states(&ops);
    let total = total_writes(&ops);
    assert!(
        total > 100,
        "script too small to reach compaction: {total} writes"
    );
    // 0: nothing of the boundary write lands (a drop, or an erase-only
    // tear); BLOCK: the boundary write lands whole and the fault strikes
    // just after it.
    let lens = [0, 1, BLOCK / 2, BLOCK - CRC_LEN, BLOCK];
    for torn_at in 0..=total {
        for &len in &lens {
            if in_place && (len == 0 || len == BLOCK) {
                continue; // the same images as the erased sweep
            }
            let (dev, spans, _) = run(&ops, torn_at, len, in_place);
            let landed = if len == BLOCK { torn_at + 1 } else { torn_at };
            let case = format!("torn_at={torn_at} len={len} in_place={in_place}");
            check_recovery(dev, &spans, landed, &states, &case);
        }
    }
}
