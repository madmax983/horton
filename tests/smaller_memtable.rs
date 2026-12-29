//! A firmware update may make the memtable smaller while writes are still
//! in the log (issue #147, ADR-0085). `open()` then writes the log to one
//! level-0 table instead of refusing the store. The oracle throughout is
//! the old build, opened on a copy of the same device.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{MemDevice, block_on};
use core::task::{Context, Poll};
use horton::{BlockDevice, Config, Error, Progress, WriteBatch};

const BLOCK: usize = 512;
type Mem = MemDevice<BLOCK>;

/// One shape at several memtable sizes; everything else is the same.
macro_rules! shape {
    ($db:ident, $comp:ident, $scan:ident, $entries:expr, $arena:expr) => {
        horton::db_types! {
            block: 512, key_max: 16, val_max: 64,
            memtable_entries: $entries, memtable_arena: $arena, bloom_bytes: 64;
            type Db = $db;
            type Compaction = $comp;
            type Scan = $scan;
        }
    };
}
shape!(Old, OldCompaction, OldScan, 64, 4096);
shape!(FewEntries, FewCompaction, FewScan, 5, 4096);
shape!(OneEntry, OneCompaction, OneScan, 1, 4096);
shape!(SmallArena, ArenaCompaction, ArenaScan, 64, 90);

const fn cfg() -> Config {
    Config::whole_device(4096)
}

/// `xorshift64*`: a fixed stream per seed.
struct Rng(u64);
impl Rng {
    const fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

fn key(i: u64) -> Vec<u8> {
    let mut k = format!("k{i:02}").into_bytes();
    k.resize(3 + usize::try_from(i % 5).unwrap() * 3, b'x');
    k
}
const KEYS: u64 = 24;

/// Everything a reader can see, at two clock times: every point read, and
/// a full scan.
macro_rules! contents {
    ($scan:ident, $db:expr) => {{
        let mut out: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        let mut v = [0u8; 64];
        for now in [0, 500] {
            for i in 0..KEYS {
                let n = block_on($db.get_with_time(&key(i), &mut v, now)).unwrap();
                out.push((key(i), n.map(|n| v[..n].to_vec())));
            }
        }
        let mut scan = Box::new($scan::new(&$db));
        block_on(scan.seek(b"", None, u64::MAX)).unwrap();
        let mut k = [0u8; 16];
        while let Some((kl, vl)) = block_on(scan.next(&mut k, &mut v)).unwrap() {
            out.push((k[..kl].to_vec(), Some(v[..vl].to_vec())));
        }
        out
    }};
}

fn old_contents(dev: Mem) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut db = Box::new(Old::new(dev, cfg()));
    block_on(db.open()).unwrap();
    contents!(OldScan, db)
}

/// Random writes of every kind under the old build, `tables` flushes of
/// them and then `tail` more left in the log.
fn old_build(rng: &mut Rng, tables: usize, tail: usize) -> Mem {
    let mut db = Box::new(Old::new(Mem::new(), cfg()));
    block_on(db.open()).unwrap();
    for t in 0..=tables {
        let ops = if t == tables { tail } else { 12 };
        for _ in 0..ops {
            let k = key(rng.below(KEYS));
            let v = vec![
                u8::try_from(rng.below(256)).unwrap();
                usize::try_from(rng.below(65)).unwrap()
            ];
            let r = match rng.below(10) {
                0 => block_on(db.delete(&k)),
                1 => {
                    let (a, b) = (key(rng.below(KEYS)), key(rng.below(KEYS)));
                    block_on(db.delete_range(&a, &b))
                }
                2 => block_on(db.put_with_ttl(&k, &v, 1 + rng.below(1000))),
                3 => {
                    // Wide enough to span WAL blocks.
                    let mut b = WriteBatch::<16, 64, 12>::new();
                    for _ in 0..12 {
                        b.put(&key(rng.below(KEYS)), &v).unwrap();
                    }
                    block_on(db.write(&b))
                }
                _ => block_on(db.put(&k, &v)),
            };
            // A full memtable ends the round: the log is as long as it gets.
            assert!(matches!(
                r,
                Ok(_) | Err(Error::TableFull | Error::ArenaFull)
            ));
        }
        if t < tables {
            block_on(db.flush()).unwrap();
        }
    }
    db.into_device()
}

/// Opens `dev` under a smaller build and checks it against the old one;
/// then that the store goes on: a write, and a second open.
macro_rules! check_update {
    ($db:ident, $scan:ident, $dev:expr) => {{
        let dev: Mem = $dev;
        let want = old_contents(dev.clone());
        let mut db = Box::new($db::new(dev, cfg()));
        let report = block_on(db.open()).unwrap();
        db.check_invariants().unwrap();
        assert_eq!(contents!($scan, db), want);
        let seq = block_on(db.put(b"new", b"write")).unwrap();
        assert_eq!(seq, report.max_seq + 1, "sequence numbers go on");
        let mut db = Box::new($db::new(db.into_device(), cfg()));
        block_on(db.open()).unwrap();
        let mut v = [0; 64];
        assert_eq!(block_on(db.get(b"new", &mut v)).unwrap(), Some(5));
        // The old build opens what the new one left, too.
        let mut back = Box::new(Old::new(db.into_device(), cfg()));
        block_on(back.open()).unwrap();
        block_on(back.delete(b"new")).unwrap();
        assert_eq!(contents!(OldScan, back), want);
    }};
}

/// The issue's reproduction.
#[test]
fn unflushed_writes_survive_a_smaller_memtable() {
    let mut old = Box::new(Old::new(Mem::new(), cfg()));
    block_on(old.open()).unwrap();
    for i in 0..6 {
        block_on(old.put(&key(i), &[7; 64])).unwrap();
    }
    let dev = old.into_device();
    for entries in [true, false] {
        let mut v = [0; 64];
        if entries {
            let mut db = Box::new(FewEntries::new(dev.clone(), cfg()));
            let r = block_on(db.open()).unwrap();
            assert_eq!((r.recovered_records, r.l0_tables), (6, 1));
            for i in 0..6 {
                assert_eq!(block_on(db.get(&key(i), &mut v)).unwrap(), Some(64));
            }
        } else {
            let mut db = Box::new(SmallArena::new(dev.clone(), cfg()));
            let r = block_on(db.open()).unwrap();
            assert_eq!((r.recovered_records, r.l0_tables), (6, 1));
            for i in 0..6 {
                assert_eq!(block_on(db.get(&key(i), &mut v)).unwrap(), Some(64));
            }
        }
    }
}

/// A log that fits the smaller memtable stays in it: no table is written.
#[test]
fn a_log_that_fits_is_replayed_as_before() {
    let mut old = Box::new(Old::new(Mem::new(), cfg()));
    block_on(old.open()).unwrap();
    for i in 0..5 {
        block_on(old.put(&key(i), &[7; 8])).unwrap();
    }
    let mut db = Box::new(FewEntries::new(old.into_device(), cfg()));
    let r = block_on(db.open()).unwrap();
    assert_eq!((r.recovered_records, r.l0_tables), (5, 0));
}

/// Every kind of write, over flushed tables, in logs of many lengths.
#[test]
fn every_kind_of_write_survives() {
    for seed in 1..=24u64 {
        let mut rng = Rng(seed);
        let tables = usize::try_from(seed % 3).unwrap();
        let tail = 6 + usize::try_from(seed % 20).unwrap();
        let dev = old_build(&mut rng, tables, tail);
        check_update!(FewEntries, FewScan, dev.clone());
        check_update!(OneEntry, OneScan, dev.clone());
        check_update!(SmallArena, ArenaScan, dev);
    }
}

/// A log of nothing but range tombstones makes a table with no points.
#[test]
fn a_log_of_range_tombstones_survives() {
    let mut old = Box::new(Old::new(Mem::new(), cfg()));
    block_on(old.open()).unwrap();
    for i in 0..KEYS {
        block_on(old.put(&key(i), &[1; 20])).unwrap();
    }
    block_on(old.flush()).unwrap();
    for i in (0..KEYS).step_by(3) {
        block_on(old.delete_range(&key(i), &key(i + 1))).unwrap();
    }
    check_update!(FewEntries, FewScan, old.into_device());
}

/// Fails, or silently drops, every write from the `stop`th on.
struct Cut {
    inner: Mem,
    writes: usize,
    stop: usize,
    fail: bool,
}

impl BlockDevice for Cut {
    type Error = ();
    const BLOCK: usize = BLOCK;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), ()>> {
        self.inner.poll_read_block(cx, id, buf).map_err(|_| ())
    }
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), ()>> {
        self.writes += 1;
        if self.writes > self.stop {
            return Poll::Ready(if self.fail { Err(()) } else { Ok(()) });
        }
        self.inner.poll_write_block(cx, id, buf).map_err(|_| ())
    }
    fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
        Poll::Ready(Ok(()))
    }
}

/// Power cut, or a device error, at every write of the open: the next
/// open under either build finds every record.
#[test]
fn a_cut_at_any_write_of_the_open_loses_nothing() {
    for seed in 1..=3u64 {
        let dev = old_build(&mut Rng(seed), 1, 18);
        let want = old_contents(dev.clone());
        for fail in [false, true] {
            let mut stop = 0;
            loop {
                let cut = Cut {
                    inner: dev.clone(),
                    writes: 0,
                    stop,
                    fail,
                };
                let mut db = Box::new(FewEntries::new(cut, cfg()));
                let opened = block_on(db.open());
                assert!(!fail || opened.is_err() || stop > 0);
                let cut = db.into_device();
                let done = cut.writes <= stop;
                assert_eq!(
                    old_contents(cut.inner.clone()),
                    want,
                    "old build, cut at {stop}"
                );
                check_update!(FewEntries, FewScan, cut.inner);
                if done {
                    assert!(opened.is_ok());
                    break;
                }
                stop += 1;
            }
            assert!(stop >= 5, "the open wrote a table and a manifest");
        }
    }
}

/// Flips one bit of the block returned by the `at`th read.
struct Glitch {
    inner: Mem,
    reads: std::cell::Cell<usize>,
    at: usize,
}

impl BlockDevice for Glitch {
    type Error = core::convert::Infallible;
    const BLOCK: usize = BLOCK;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        let r = self.inner.poll_read_block(cx, id, buf);
        self.reads.set(self.reads.get() + 1);
        if self.reads.get() == self.at {
            buf[30] ^= 4;
        }
        r
    }
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_write_block(cx, id, buf)
    }
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_flush(cx)
    }
}

/// A read glitch in any pass over the log loses nothing (ADR-0061).
#[test]
fn a_read_glitch_in_any_pass_loses_nothing() {
    let dev = old_build(&mut Rng(9), 1, 18);
    let want = old_contents(dev.clone());
    let mut at = 1;
    loop {
        let dev = Glitch {
            inner: dev.clone(),
            reads: std::cell::Cell::new(0),
            at,
        };
        let mut db = Box::new(FewEntries::new(dev, cfg()));
        block_on(db.open()).unwrap();
        let dev = db.into_device();
        assert_eq!(old_contents(dev.inner), want, "glitch at read {at}");
        if dev.reads.get() < at {
            break;
        }
        at += 1;
    }
    assert!(at > 40, "the open read the log several times");
}

/// Level 0 is full: `open()` names the remedy, `compact_step` runs on the
/// closed handle, and the next open succeeds. Nothing else runs until then.
#[test]
fn a_full_level_0_is_compacted_before_the_open() {
    for seed in 1..=20u64 {
        let dev = old_build(&mut Rng(seed), 4, 16);
        let want = old_contents(dev.clone());
        let mut db = Box::new(FewEntries::new(dev, cfg()));
        assert!(matches!(block_on(db.open()), Err(Error::NeedsCompaction)));
        assert!(db.compaction_pending());
        assert!(!db.is_open());
        let mut v = [0; 64];
        assert!(matches!(
            block_on(db.get(&key(0), &mut v)),
            Err(Error::NotOpen)
        ));
        assert!(matches!(block_on(db.put(b"k", b"v")), Err(Error::NotOpen)));
        assert!(matches!(block_on(db.flush()), Err(Error::NotOpen)));
        let mut scratch = Box::new(FewCompaction::new());
        while block_on(db.compact_step(&mut scratch)).unwrap() != Progress::Done {}
        block_on(db.open()).unwrap();
        db.check_invariants().unwrap();
        assert_eq!(contents!(FewScan, db), want);
    }
}

horton::db_types! {
    block: 512, key_max: 16, val_max: 32,
    memtable_entries: 64, memtable_arena: 4096, bloom_bytes: 64;
    type Db = ShortValues;
}

/// A value longer than a lowered `val_max` is intact data, not a corrupt
/// log: the error says so, and the former build still reads it.
#[test]
fn a_value_over_a_lowered_limit_is_not_called_corruption() {
    let mut old = Box::new(Old::new(Mem::new(), cfg()));
    block_on(old.open()).unwrap();
    block_on(old.put(b"k", &[1; 64])).unwrap();
    let mut db = Box::new(ShortValues::new(old.into_device(), cfg()));
    assert!(matches!(
        block_on(db.open()),
        Err(Error::ValueTooLarge { len: 64, max: 32 })
    ));
    let mut old = Box::new(Old::new(db.into_device(), cfg()));
    block_on(old.open()).unwrap();
    assert_eq!(block_on(old.get(b"k", &mut [0; 64])).unwrap(), Some(64));
}

/// `compact_step` still refuses a handle that was never opened.
#[test]
fn compaction_on_a_closed_handle_is_refused() {
    let mut db = Box::new(FewEntries::new(Mem::new(), cfg()));
    let mut scratch = Box::new(FewCompaction::new());
    assert!(matches!(
        block_on(db.compact_step(&mut scratch)),
        Err(Error::NotOpen)
    ));
}
