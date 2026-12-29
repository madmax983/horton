//! `WriteBatch`: atomic multi-op writes.
//!
//! RED suite for v0.11: every op in a batch becomes durable and visible
//! together, or none does — including across crashes at every block-write
//! position.

mod common;

use std::collections::BTreeMap;
use std::task::{Context, Poll};

use common::{CrashDevice, MemDevice, TestDb, block_on, test_config};
use horton::{BlockDevice, Error, WriteBatch};

const BLOCK: usize = 4096;
const KEY_MAX: usize = 256;
const VAL_MAX: usize = 1024;

type Batch<const OPS: usize> = WriteBatch<KEY_MAX, VAL_MAX, OPS>;

fn get(db: &TestDb<MemDevice<BLOCK>>, key: &[u8]) -> Option<Vec<u8>> {
    let mut buf = [0u8; 2048];
    block_on(db.get(key, &mut buf))
        .unwrap()
        .map(|n| buf[..n].to_vec())
}

fn open_db() -> TestDb<MemDevice<BLOCK>> {
    let mut db = TestDb::new(MemDevice::<BLOCK>::new(), test_config());
    block_on(db.open()).unwrap();
    db
}

#[test]
fn write_batch_happy_path() {
    let mut db = open_db();
    let mut b = Batch::<8>::new();
    assert!(b.is_empty());
    b.put(b"k1", b"v1").unwrap();
    b.put(b"k2", b"v2").unwrap();
    b.delete(b"k3").unwrap();
    assert_eq!(b.len(), 3);

    let base = block_on(db.write(&b)).unwrap();
    assert_eq!(base, 1, "first batch takes seqs 1..=3");

    assert_eq!(get(&db, b"k1"), Some(b"v1".to_vec()));
    assert_eq!(get(&db, b"k2"), Some(b"v2".to_vec()));
    assert_eq!(get(&db, b"k3"), None, "delete lands as a tombstone");

    // Seqs are consecutive: the next op takes base + len.
    let s = block_on(db.put(b"k4", b"v4")).unwrap();
    assert_eq!(s, base + 3);
}

#[test]
fn write_batch_duplicate_keys_last_wins() {
    let mut db = open_db();
    let mut b = Batch::<8>::new();
    b.put(b"k", b"old").unwrap();
    b.put(b"k", b"new").unwrap();
    let base = block_on(db.write(&b)).unwrap();
    assert_eq!(get(&db, b"k"), Some(b"new".to_vec()));
    // Both ops consumed seqs, in order.
    let s = block_on(db.put(b"z", b"z")).unwrap();
    assert_eq!(s, base + 2);
}

#[test]
fn write_batch_empty_is_seq_conserving_noop() {
    let mut db = open_db();
    let b = Batch::<8>::new();
    let r = block_on(db.write(&b)).unwrap();
    assert_eq!(r, 0, "empty batch returns next_seq without consuming");
    let s = block_on(db.put(b"k", b"v")).unwrap();
    assert_eq!(s, 1, "no seq was consumed by the empty batch");
}

/// Ops in [`spanning_batch`].
const SPAN_OPS: u8 = 62;

/// 62 ops of a 2-byte key and a 60-byte value: 85 bytes of WAL each,
/// 5,270 in all, so the batch spans two 4 KiB WAL blocks; 3,844 arena
/// bytes and 62 of `TestDb`'s 64 memtable slots.
fn spanning_batch(tag: u8) -> Batch<64> {
    let mut b = Batch::<64>::new();
    for i in 0..SPAN_OPS {
        b.put(&[tag, i], &[i; 60]).unwrap();
    }
    b
}

/// A batch larger than a WAL block spans blocks and commits whole
/// (ADR-0029), and reads back after a reopen.
#[test]
fn write_batch_spans_blocks() {
    let mut db = open_db();
    let before = block_on(db.put(b"a", b"1")).unwrap();
    let base = block_on(db.write(&spanning_batch(b'b'))).unwrap();
    assert_eq!(base, before + 1);
    let after = block_on(db.put(b"c", b"3")).unwrap();
    assert_eq!(after, base + 62, "the batch took 62 sequence numbers");
    for i in 0..SPAN_OPS {
        assert_eq!(get(&db, &[b'b', i]), Some(vec![i; 60]));
    }
    let dev = db.into_device();
    let mut db = TestDb::new(dev, test_config());
    let rep = block_on(db.open()).unwrap();
    assert_eq!(rep.recovered_records, 64);
    for i in 0..SPAN_OPS {
        assert_eq!(get(&db, &[b'b', i]), Some(vec![i; 60]));
    }
    assert_eq!(get(&db, b"c"), Some(b"3".to_vec()));
}

/// A batch even an empty memtable cannot hold is `BatchTooLarge`, not
/// `ArenaFull` (a flush would not make room), and leaves no trace.
#[test]
fn write_batch_beyond_an_empty_memtable_is_too_large() {
    let mut db = open_db();
    // Four max-size records: 4 * (256 + 1024) arena bytes, over 4096.
    let mut b = Batch::<4>::new();
    let big_v = [b'y'; VAL_MAX];
    for i in 0..4u8 {
        let mut k = [b'x'; KEY_MAX];
        k[0] = i;
        b.put(&k, &big_v).unwrap();
    }
    match block_on(db.write(&b)) {
        Err(Error::BatchTooLarge { bytes, max }) => {
            assert_eq!(bytes, 4 * (KEY_MAX + VAL_MAX));
            assert_eq!(max, 4096, "the arena");
        }
        other => panic!("expected BatchTooLarge, got {other:?}"),
    }
    // No trace: no WAL records, no staged bytes, no consumed seqs.
    let s = block_on(db.put(b"k", b"v")).unwrap();
    assert_eq!(s, 1);
    assert_eq!(get(&db, b"k"), Some(b"v".to_vec()));
}

/// A spanning batch the memtable cannot take beside what it holds is
/// `TableFull`, before any block is written; a flush makes room.
#[test]
fn write_batch_spanning_waits_for_room_with_no_trace() {
    let mut db = open_db();
    for k in [b"a", b"b", b"c"] {
        block_on(db.put(k, b"1")).unwrap();
    }
    let b = spanning_batch(b'b');
    assert_eq!(block_on(db.write(&b)), Err(Error::TableFull));
    assert_eq!(block_on(db.put(b"d", b"4")).unwrap(), 4, "no seq consumed");
    block_on(db.flush()).unwrap();
    block_on(db.write(&b)).unwrap();
    assert_eq!(get(&db, &[b'b', 61]), Some(vec![61; 60]));
}

#[test]
fn write_batch_rejected_when_memtable_full() {
    // TestDb CAP = 64 slots. Fill 63, then a 2-op batch must fail whole.
    let mut db = open_db();
    for i in 0..63u8 {
        block_on(db.put(&[i], &[i])).unwrap();
    }
    let mut b = Batch::<4>::new();
    b.put(b"x", b"1").unwrap();
    b.put(b"y", b"2").unwrap();
    match block_on(db.write(&b)) {
        Err(Error::TableFull) => {}
        other => panic!("expected TableFull, got {other:?}"),
    }
    // Nothing applied: batch keys absent, one slot still free for a put.
    assert_eq!(get(&db, b"x"), None);
    assert_eq!(get(&db, b"y"), None);
    block_on(db.put(b"z", b"3")).unwrap();
    assert_eq!(get(&db, b"z"), Some(b"3".to_vec()));
}

#[test]
fn write_batch_validates_at_build_time() {
    let mut b = Batch::<2>::new();
    assert_eq!(b.put(b"", b"v"), Err(Error::EmptyKey));
    assert_eq!(
        b.put(&[b'k'; KEY_MAX + 1], b"v"),
        Err(Error::KeyTooLarge {
            len: KEY_MAX + 1,
            max: KEY_MAX
        })
    );
    assert_eq!(
        b.put(b"k", &[b'v'; VAL_MAX + 1]),
        Err(Error::ValueTooLarge {
            len: VAL_MAX + 1,
            max: VAL_MAX
        })
    );
    b.put(b"a", b"1").unwrap();
    b.put(b"b", b"2").unwrap();
    assert_eq!(b.put(b"c", b"3"), Err(Error::BatchFull));
    assert_eq!(b.len(), 2);
    b.clear();
    assert!(b.is_empty());
    b.put(b"c", b"3").unwrap();
    assert_eq!(b.len(), 1);
}

#[test]
fn write_batch_then_flush_and_recover() {
    let mut db = open_db();
    let mut b = Batch::<8>::new();
    b.put(b"k1", b"v1").unwrap();
    b.put(b"k2", b"v2").unwrap();
    b.delete(b"k3").unwrap();
    block_on(db.write(&b)).unwrap();
    block_on(db.flush()).unwrap();
    let dev = db.into_device();

    let mut db2 = TestDb::new(dev, test_config());
    block_on(db2.open()).unwrap();
    assert_eq!(get(&db2, b"k1"), Some(b"v1".to_vec()));
    assert_eq!(get(&db2, b"k2"), Some(b"v2".to_vec()));
    assert_eq!(get(&db2, b"k3"), None);
}

/// Counts block writes; everything else passes through.
struct CountDevice<D> {
    inner: D,
    writes: usize,
}

impl<D: BlockDevice> BlockDevice for CountDevice<D> {
    type Error = D::Error;
    const BLOCK: usize = D::BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_read_block(cx, id, buf)
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.writes += 1;
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_flush(cx)
    }
}

fn batch_script_writes() -> usize {
    let dev = CountDevice {
        inner: MemDevice::<BLOCK>::new(),
        writes: 0,
    };
    let mut db = TestDb::new(dev, test_config());
    block_on(db.open()).unwrap();
    block_on(db.put(b"a", b"1")).unwrap();
    let mut b = Batch::<8>::new();
    b.put(b"b", b"2").unwrap();
    b.put(b"c", b"3").unwrap();
    b.delete(b"d").unwrap();
    block_on(db.write(&b)).unwrap();
    db.into_device().writes
}

/// Runs open + put(a,1) + write(batch b/c/d) with writes `>= crash_at`
/// dropped; returns the surviving device.
fn run_crashed(crash_at: usize) -> MemDevice<BLOCK> {
    let dev: CrashDevice<MemDevice<BLOCK>, BLOCK> =
        CrashDevice::new(MemDevice::<BLOCK>::new(), crash_at);
    let mut db = TestDb::new(dev, test_config());
    block_on(db.open()).unwrap();
    block_on(db.put(b"a", b"1")).unwrap();
    let mut b = Batch::<8>::new();
    b.put(b"b", b"2").unwrap();
    b.put(b"c", b"3").unwrap();
    b.delete(b"d").unwrap();
    block_on(db.write(&b)).unwrap();
    db.into_device().into_inner()
}

/// Exhaustive: every crash point of put + batch-write.
///
/// Write order: the first `open()`'s manifest=#0 (ADR-0086), WAL(a)=#1,
/// WAL(batch)=#2 — the batch commits as a single
/// block write, so recovery sees all of it or none of it, never a prefix.
#[test]
fn write_batch_crash_is_atomic() {
    let w = batch_script_writes();
    assert_eq!(w, 3, "write count changed; oracle below needs updating");

    for crash_at in 0..=w {
        let dev = run_crashed(crash_at);
        let mut db = TestDb::new(dev, test_config());
        let rep = block_on(db.open()).unwrap();

        let mut want = BTreeMap::new();
        if crash_at >= 2 {
            want.insert(b"a".to_vec(), b"1".to_vec());
        }
        let want_seq = if crash_at >= 3 {
            // All or nothing: the batch lands whole.
            want.insert(b"b".to_vec(), b"2".to_vec());
            want.insert(b"c".to_vec(), b"3".to_vec());
            4u64
        } else {
            u64::from(crash_at >= 2)
        };
        assert_eq!(rep.max_seq, want_seq, "crash_at={crash_at}");

        let mut map = BTreeMap::new();
        for key in [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()] {
            if let Some(v) = get(&db, key) {
                map.insert(key.to_vec(), v);
            }
        }
        assert_eq!(
            map, want,
            "crash_at={crash_at}: batch must be all-or-nothing"
        );

        // No seq reuse: the next write continues past every landed seq.
        let s = block_on(db.put(b"z", b"9")).unwrap();
        assert_eq!(s, want_seq + 1, "crash_at={crash_at}");
    }
}

/// A batch's device-free errors flow into any device's result type
/// through `Error::widen` (architecture review: `WriteBatch` returned a
/// different error type from `Db`).
/// A device that drops the writes whose numbers are in `lost` (a cache
/// that lost power before they reached the medium, in any order).
struct DropDevice {
    inner: MemDevice<BLOCK>,
    lost: Vec<usize>,
    writes: usize,
}

impl BlockDevice for DropDevice {
    type Error = <MemDevice<BLOCK> as BlockDevice>::Error;
    const BLOCK: usize = BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_read_block(cx, id, buf)
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        let n = self.writes;
        self.writes += 1;
        if self.lost.contains(&n) {
            return Poll::Ready(Ok(()));
        }
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_flush(cx)
    }
}

/// Exhaustive over a batch spanning two WAL blocks: put(a) is write #1
/// (after open's manifest), the batch's blocks #2 and #3, put(c) after it
/// #4. Whichever of the
/// batch's blocks a crash keeps, recovery replays all of it or none of
/// it, keeps `a`, and reads `c` only when the batch is there too (a write
/// lost before it ends the log).
#[test]
fn write_batch_spanning_crash_is_atomic() {
    for mask in 0..4usize {
        let lost: Vec<usize> = [2, 3]
            .into_iter()
            .filter(|&w| mask & (1 << (w - 2)) == 0)
            .collect();
        let dev = DropDevice {
            inner: MemDevice::<BLOCK>::new(),
            lost: lost.clone(),
            writes: 0,
        };
        let mut db = TestDb::new(dev, test_config());
        block_on(db.open()).unwrap();
        block_on(db.put(b"a", b"1")).unwrap();
        block_on(db.write(&spanning_batch(b'b'))).unwrap();
        block_on(db.put(b"c", b"3")).unwrap();
        assert_eq!(db.device().writes, 5, "write count changed");
        let dev = db.into_device().inner;
        let mut db = TestDb::new(dev, test_config());
        block_on(db.open()).unwrap();
        assert_eq!(get(&db, b"a"), Some(b"1".to_vec()), "lost {lost:?}");
        let present: Vec<bool> = (0..SPAN_OPS)
            .map(|i| get(&db, &[b'b', i]) == Some(vec![i; 60]))
            .collect();
        let whole = lost.is_empty();
        assert!(
            present.iter().all(|&p| p == whole),
            "lost {lost:?}: batch {present:?}"
        );
        assert_eq!(get(&db, b"c").is_some(), whole, "lost {lost:?}");
    }
}

#[test]
fn batch_errors_widen_into_device_results() {
    fn stage(batch: &mut WriteBatch<256, 1024, 1>) -> Result<(), Error<std::io::ErrorKind>> {
        batch.put(b"a", b"1").map_err(Error::widen)?;
        batch.put(b"b", b"2").map_err(Error::widen)?;
        Ok(())
    }
    let mut batch = WriteBatch::<256, 1024, 1>::new();
    assert_eq!(stage(&mut batch), Err(Error::BatchFull));
    assert_eq!(
        Error::<core::convert::Infallible>::KeyTooLarge { len: 9, max: 8 }.widen::<()>(),
        Error::KeyTooLarge { len: 9, max: 8 }
    );
}

#[test]
fn write_batch_put_ttl_and_range_delete() {
    let mut db = open_db();
    // Seed keys the range delete will shadow.
    let mut seed = Batch::<8>::new();
    seed.put(b"a", b"va").unwrap();
    seed.put(b"b", b"vb").unwrap();
    seed.put(b"c", b"vc").unwrap();
    seed.put(b"d", b"vd").unwrap();
    let base = block_on(db.write(&seed)).unwrap();
    assert_eq!(base, 1);

    let mut b = Batch::<8>::new();
    b.put(b"e", b"ve").unwrap();
    b.put_ttl(b"f", b"vf", 100).unwrap();
    b.delete(b"a").unwrap();
    b.range_delete(b"b", b"d").unwrap();
    assert_eq!(b.len(), 4);
    let base2 = block_on(db.write(&b)).unwrap();
    assert_eq!(base2, base + 4, "seqs consecutive across batches");

    assert_eq!(get(&db, b"e"), Some(b"ve".to_vec()));
    assert_eq!(get(&db, b"a"), None, "point tombstone wins");
    assert_eq!(get(&db, b"b"), None, "range tombstone shadows b");
    assert_eq!(get(&db, b"c"), None, "range tombstone shadows c");
    assert_eq!(get(&db, b"d"), Some(b"vd".to_vec()), "d outside [b, d)");

    // TTL expiry is read-time filtering over the stored expire_at.
    let mut buf = [0u8; 2048];
    let n = block_on(db.get_at_with_time(b"f", &mut buf, u64::MAX, 99))
        .unwrap()
        .expect("f visible at t=99");
    assert_eq!(&buf[..n], b"vf");
    assert!(
        block_on(db.get_at_with_time(b"f", &mut buf, u64::MAX, 100))
            .unwrap()
            .is_none(),
        "f expired at t=100"
    );
}

#[test]
fn write_batch_put_ttl_zero_expiry_is_plain_put() {
    let mut db = open_db();
    let mut b = Batch::<4>::new();
    b.put_ttl(b"k", b"v", 0).unwrap();
    block_on(db.write(&b)).unwrap();
    // A real TTL entry with expire_at == 0 would read as expired for any
    // now >= 0; a plain put stays visible forever.
    let mut buf = [0u8; 64];
    let n = block_on(db.get_at_with_time(b"k", &mut buf, u64::MAX, u64::MAX))
        .unwrap()
        .expect("zero-expiry TTL is a plain put");
    assert_eq!(&buf[..n], b"v");
}

#[test]
fn write_batch_range_delete_inverted_is_noop() {
    let mut db = open_db();
    let mut b = Batch::<4>::new();
    b.put(b"k", b"v").unwrap();
    // Empty and inverted ranges queue nothing (mirrors Db::delete_range).
    b.range_delete(b"z", b"a").unwrap();
    b.range_delete(b"k", b"k").unwrap();
    assert_eq!(b.len(), 1);
    let base = block_on(db.write(&b)).unwrap();
    assert_eq!(base, 1, "only the put consumed a seqnum");
    assert_eq!(get(&db, b"k"), Some(b"v".to_vec()));
}

#[test]
fn write_batch_range_delete_validates_bounds() {
    let mut b = Batch::<4>::new();
    // Empty start with a larger end is an error, not a no-op.
    assert!(matches!(b.range_delete(b"", b"z"), Err(Error::EmptyKey)));
    // Overlong bounds are rejected like keys.
    assert!(matches!(
        b.range_delete(&[b'k'; KEY_MAX + 1], b"z"),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        b.range_delete(b"a", &[b'z'; KEY_MAX + 1]),
        Err(Error::KeyTooLarge { .. })
    ));
    // BatchFull still applies to range deletes.
    let mut full = Batch::<1>::new();
    full.put(b"k", b"v").unwrap();
    assert!(matches!(
        full.range_delete(b"a", b"z"),
        Err(Error::BatchFull)
    ));
}
