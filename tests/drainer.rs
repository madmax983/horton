//! Drainer integration tests (SPEC §§7, 9, 11, 13, 17).
//!
//! The drainer owns the [`Db`](horton::Db), drains the ring in ticket
//! order, batches through one flush per sweep, advances the `durable`
//! watermark only over the acknowledged prefix, and publishes the drain
//! watermark that snapshots pin (not the claim head).

#![cfg(feature = "multiwriter")]

mod common;

use common::{CrashDevice, MemDevice, block_on, noop_waker, test_config};
use core::sync::atomic::{AtomicU32, Ordering};
use core::task::{Context, Poll};
use horton::BlockDevice;
use horton::drainer::{Drainer, SweepOutcome, drain_watermark, is_ticket_durable, payload};
use horton::ring::{ForceReleaseOutcome, PublishOutcome, Ring};

/// Device wrapper that counts `poll_flush` calls.
struct FlushCount<D, const BLOCK: usize> {
    inner: D,
    flush_count: usize,
}

impl<D, const BLOCK: usize> FlushCount<D, BLOCK> {
    const fn new(inner: D) -> Self {
        Self {
            inner,
            flush_count: 0,
        }
    }

    const fn flushes(&self) -> usize {
        self.flush_count
    }
}

impl<D: BlockDevice, const BLOCK: usize> BlockDevice for FlushCount<D, BLOCK> {
    type Error = D::Error;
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
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.flush_count += 1;
        self.inner.poll_flush(cx)
    }
}

/// Test error for failure injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TestError;

/// Device wrapper whose flush always fails, after the one the first
/// `open()` makes for its manifest (ADR-0086).
struct FailFlush<const BLOCK: usize> {
    opened: bool,
}

impl<const BLOCK: usize> FailFlush<BLOCK> {
    const fn new() -> Self {
        Self { opened: false }
    }
}

impl<const BLOCK: usize> BlockDevice for FailFlush<BLOCK> {
    type Error = TestError;
    const BLOCK: usize = BLOCK;

    fn poll_read_block(
        &self,
        _cx: &mut Context<'_>,
        _id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        // Reads succeed (zeros): Db::open must succeed so the drainer
        // can attempt the write that fails at flush.
        buf.fill(0);
        Poll::Ready(Ok(()))
    }

    fn poll_write_block(
        &mut self,
        _cx: &mut Context<'_>,
        _id: u64,
        _buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if !self.opened {
            self.opened = true;
            return Poll::Ready(Ok(()));
        }
        Poll::Ready(Err(TestError))
    }
}

/// Device wrapper whose flush fails `failures` times with [`TestError`]
/// after the first `skip` flushes (the first `open()` makes one,
/// ADR-0086) pass through, then passes through to the
/// inner device. Lets a test fail one host-initiated `Drainer::flush`
/// (which issues several device flushes) while earlier sweep WAL flushes
/// succeed, then succeed on retry.
struct FailFlushNTimes<D> {
    inner: D,
    skip: usize,
    failures: usize,
}

impl<D> FailFlushNTimes<D> {
    const fn new(inner: D, skip: usize, failures: usize) -> Self {
        Self {
            inner,
            skip,
            failures,
        }
    }

    /// Returns the inner device, for a reopen.
    fn into_inner(self) -> D {
        self.inner
    }
}

impl<D: BlockDevice<Error = core::convert::Infallible>> BlockDevice for FailFlushNTimes<D> {
    type Error = TestError;
    const BLOCK: usize = D::BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_read_block(cx, id, buf) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => match e {},
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_write_block(cx, id, buf) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => match e {},
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.skip > 0 {
            self.skip -= 1;
        } else if self.failures > 0 {
            self.failures -= 1;
            return Poll::Ready(Err(TestError));
        }
        match self.inner.poll_flush(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => match e {},
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Device wrapper whose flush returns `Pending` a set number of times
/// before completing, after the one the first `open()` makes (ADR-0086). Lets a test observe the drainer mid-flush.
struct PendingFlush<D, const BLOCK: usize> {
    inner: D,
    pending: usize,
    opened: bool,
}

impl<D, const BLOCK: usize> PendingFlush<D, BLOCK> {
    const fn new(inner: D, pending: usize) -> Self {
        Self {
            inner,
            pending,
            opened: false,
        }
    }
}

impl<D: BlockDevice, const BLOCK: usize> BlockDevice for PendingFlush<D, BLOCK> {
    type Error = D::Error;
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
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if !self.opened {
            self.opened = true;
            self.inner.poll_flush(cx)
        } else if self.pending > 0 {
            self.pending -= 1;
            Poll::Pending
        } else {
            self.inner.poll_flush(cx)
        }
    }
}

fn setup<const N: usize>() -> (Ring<N>, AtomicU32) {
    (Ring::<N>::new(), AtomicU32::new(0))
}

/// Test Db consts: small enough for fast tests.
type TestDrainer<'r, const N: usize, const MAX_WRITES: usize> = Drainer<
    'r,
    FlushCount<MemDevice<512>, 512>,
    512,  // BLOCK
    32,   // KEY_MAX
    32,   // VAL_MAX
    16,   // CAP
    1024, // ARENA
    2,    // LEVELS
    4,    // TABLES
    64,   // BLOOM_BYTES
    0,    // CACHE
    N,
    MAX_WRITES,
>;

/// Builds a drainer owning a fresh Db over a flush-counting device.
fn make_drainer<'a, const N: usize, const MAX_WRITES: usize>(
    ring: &'a Ring<N>,
    durable: &'a AtomicU32,
) -> TestDrainer<'a, N, MAX_WRITES> {
    let device = FlushCount::<_, 512>::new(MemDevice::<512>::new());
    let mut db = horton::Db::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    Drainer::new(ring, db, durable)
}

fn put_payload(key: &[u8], val: &[u8]) -> [u8; 32] {
    payload::encode_put(key, val).expect("test payload must fit")
}

/// Claim, publish, and return the ticket.
fn publish(ring: &Ring<8>, key: &[u8], val: &[u8]) -> u32 {
    let t = ring.try_claim().expect("ring must have space");
    let p = put_payload(key, val);
    assert_eq!(
        ring.publish(t, &p),
        horton::ring::PublishOutcome::Published,
        "publish must succeed"
    );
    t
}

/// Claim, publish an arbitrary payload, and return the ticket.
fn publish_raw(ring: &Ring<8>, p: &[u8; 32]) -> u32 {
    let t = ring.try_claim().expect("ring must have space");
    assert_eq!(
        ring.publish(t, p),
        horton::ring::PublishOutcome::Published,
        "publish must succeed"
    );
    t
}

#[test]
fn sweep_drains_batch_with_one_flush() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    let t0 = publish(&ring, b"k0", b"v0");
    let t1 = publish(&ring, b"k1", b"v1");
    let t2 = publish(&ring, b"k2", b"v2");
    assert_eq!((t0, t1, t2), (0, 1, 2));

    // Before the sweep, nothing is durable.
    assert!(!is_ticket_durable(&durable, t0));

    let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 3 });

    // All three tickets are durable now (O1: flush was acknowledged).
    assert!(is_ticket_durable(&durable, t0));
    assert!(is_ticket_durable(&durable, t1));
    assert!(is_ticket_durable(&durable, t2));
    assert_eq!(durable.load(Ordering::Acquire), 3);

    // One flush for the whole sweep (SPEC §11).
    let db = drainer.into_db();
    // The first is the first `open()`'s manifest (ADR-0086).
    assert_eq!(db.device().flushes(), 1 + 1, "one flush per sweep");

    // The data is in the Db (memtable), visible via get.
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k0", &mut buf))
        .expect("get must succeed")
        .expect("k0 present");
    assert_eq!(&buf[..len], b"v0");
    let len = block_on(db.get(b"k1", &mut buf))
        .expect("get must succeed")
        .expect("k1 present");
    assert_eq!(&buf[..len], b"v1");
    let len = block_on(db.get(b"k2", &mut buf))
        .expect("get must succeed")
        .expect("k2 present");
    assert_eq!(&buf[..len], b"v2");
}

#[test]
fn sweep_applies_ttl_and_range_delete() {
    // Mixed op kinds through the ring land as one atomic Db::write, one
    // flush (SPEC §§11, 14, 16 Q3).
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    let t0 = publish(&ring, b"a", b"va");
    let t1 = publish(&ring, b"b", b"vb");
    let t2 = publish(&ring, b"c", b"vc");
    let t3 = publish(&ring, b"d", b"vd");
    let t4 = publish_raw(
        &ring,
        &payload::encode_put_ttl(b"e", b"ve", 100).expect("fits"),
    );
    // Range delete [b, d): shadows b and c, leaves a and d alone.
    let t5 = publish_raw(
        &ring,
        &payload::encode_range_delete(b"b", b"d").expect("fits"),
    );
    assert_eq!((t0, t1, t2, t3, t4, t5), (0, 1, 2, 3, 4, 5));

    let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 6 });
    for t in [t0, t1, t2, t3, t4, t5] {
        assert!(is_ticket_durable(&durable, t), "ticket {t} durable");
    }
    // Six ops queued, six sequence numbers consumed.
    assert_eq!(drainer.durable_seqnum(), 6);

    // One flush for the whole mixed sweep (SPEC §11).
    let db = drainer.into_db();
    // The first is the first `open()`'s manifest (ADR-0086).
    assert_eq!(db.device().flushes(), 1 + 1, "one flush per sweep");

    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"a", &mut buf))
        .expect("get must succeed")
        .expect("a present");
    assert_eq!(&buf[..len], b"va");
    assert!(
        block_on(db.get(b"b", &mut buf))
            .expect("get must succeed")
            .is_none(),
        "b range-tombstoned"
    );
    assert!(
        block_on(db.get(b"c", &mut buf))
            .expect("get must succeed")
            .is_none(),
        "c range-tombstoned"
    );
    let len = block_on(db.get(b"d", &mut buf))
        .expect("get must succeed")
        .expect("d present");
    assert_eq!(&buf[..len], b"vd");

    // TTL: visible before expiry, suppressed once expire_at <= now.
    let n = block_on(db.get_at_with_time(b"e", &mut buf, u64::MAX, 99))
        .expect("get must succeed")
        .expect("e visible at t=99");
    assert_eq!(&buf[..n], b"ve");
    assert!(
        block_on(db.get_at_with_time(b"e", &mut buf, u64::MAX, 100))
            .expect("get must succeed")
            .is_none(),
        "e expired at t=100"
    );
}

#[test]
fn sweep_inverted_range_delete_is_applied_noop() {
    // An inverted range encodes fine but applies as a no-op (SPEC §14):
    // the ticket resolves without queueing an op or consuming a seqnum.
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    let t0 = publish(&ring, b"k", b"v");
    let t1 = publish_raw(
        &ring,
        &payload::encode_range_delete(b"z", b"a").expect("fits"),
    );

    let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 2 });
    assert!(is_ticket_durable(&durable, t0));
    assert!(is_ticket_durable(&durable, t1));

    // Only the put consumed a sequence number.
    assert_eq!(drainer.durable_seqnum(), 1);

    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k", &mut buf))
        .expect("get must succeed")
        .expect("k present");
    assert_eq!(&buf[..len], b"v");
}

#[test]
fn sweep_is_idle_on_empty_ring() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    // No fence on an empty ring: the cursor must not be poisoned.
    for _ in 0..2000 {
        let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
        assert_eq!(outcome, SweepOutcome::Idle);
    }
    assert_eq!(durable.load(Ordering::Acquire), 0);

    // The ring still accepts claims after idle sweeps (fence refused the
    // unclaimed head ticket).
    let t = publish(&ring, b"k", b"v");
    assert_eq!(t, 0);
    let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 1 });
    assert!(is_ticket_durable(&durable, t));
}

#[test]
fn fenced_ticket_skipped_and_durable_advances() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    drainer.set_stall_budget(2);

    // t0 claimed but never published (stalled writer). t1 published.
    let t0 = ring.try_claim().expect("claim t0");
    let t1 = publish(&ring, b"k1", b"v1");
    assert_eq!((t0, t1), (0, 1));

    // Sweep: t0 is stalled → stall budget → fence kills t0 → t1 drains.
    // Run sweeps until t1 is durable (fence takes a few polls).
    for _ in 0..10 {
        let _ = block_on(drainer.sweep()).expect("sweep must succeed");
        if is_ticket_durable(&durable, t1) {
            break;
        }
    }

    // t0 was skipped (dead) — durable advanced past it without a WAL
    // record. t1 was drained and is durable.
    assert!(
        is_ticket_durable(&durable, t0),
        "fenced t0 must be resolved"
    );
    assert!(is_ticket_durable(&durable, t1), "t1 must be durable");
    assert_eq!(durable.load(Ordering::Acquire), 2);
    // Only t1 is in the Db (fenced tickets take no WAL records).
}

#[test]
fn batch_error_poisons_and_acks_nothing() {
    let (ring, durable) = setup::<8>();
    let device = FailFlush::<512>::new();
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 8, 8>::new(&ring, db, &durable);

    let t0 = publish(&ring, b"k0", b"v0");
    let _t1 = publish(&ring, b"k1", b"v1");

    let err = block_on(drainer.sweep()).expect_err("flush failure must error");
    assert_eq!(err, horton::Error::Device(TestError));
    assert!(drainer.is_poisoned());

    // O1: nothing was acknowledged — durable did not advance.
    assert!(!is_ticket_durable(&durable, t0));
    assert_eq!(durable.load(Ordering::Acquire), 0);

    // Subsequent sweeps stay stopped.
    let outcome = block_on(drainer.sweep()).expect("poisoned sweep stays idle");
    assert_eq!(outcome, SweepOutcome::Idle);
}

#[test]
fn payload_codec_roundtrip() {
    let p = payload::encode_put(b"key", b"value").expect("must fit");
    let payload::Decoded::Put { key, val } = payload::decode(&p).expect("valid put decodes") else {
        panic!("put decoded to wrong variant");
    };
    assert_eq!(key, b"key");
    assert_eq!(val, b"value");

    let p = payload::encode_delete(b"key").expect("must fit");
    let payload::Decoded::Delete { key } = payload::decode(&p).expect("valid delete decodes")
    else {
        panic!("delete decoded to wrong variant");
    };
    assert_eq!(key, b"key");

    // Oversize key rejected.
    assert!(payload::encode_put(&[b'x'; 30], b"v").is_none());
    // Empty key rejected.
    assert!(payload::encode_put(b"", b"v").is_none());
    // Key+value too large rejected.
    assert!(payload::encode_put(&[b'k'; 20], &[b'v'; 10]).is_none());
    // Max-size key+value (29 bytes) accepted.
    assert!(payload::encode_put(&[b'k'; 20], &[b'v'; 9]).is_some());
}

#[test]
fn payload_codec_roundtrip_range_delete_and_ttl() {
    // Range delete round-trips, bounds intact.
    let p = payload::encode_range_delete(b"a", b"z").expect("must fit");
    let payload::Decoded::RangeDelete { start, end } =
        payload::decode(&p).expect("valid range delete decodes")
    else {
        panic!("range delete decoded to wrong variant");
    };
    assert_eq!(start, b"a");
    assert_eq!(end, b"z");

    // Inverted ranges still encode (they apply as a no-op, SPEC §14).
    let p = payload::encode_range_delete(b"z", b"a").expect("must fit");
    assert!(matches!(
        payload::decode(&p),
        Ok(payload::Decoded::RangeDelete { .. })
    ));

    // Max-size bounds (29 bytes together) accepted; 30 rejected.
    assert!(payload::encode_range_delete(&[b'a'; 20], &[b'z'; 9]).is_some());
    assert!(payload::encode_range_delete(&[b'a'; 20], &[b'z'; 10]).is_none());
    // Empty bounds rejected.
    assert!(payload::encode_range_delete(b"", b"z").is_none());
    assert!(payload::encode_range_delete(b"a", b"").is_none());

    // TTL put round-trips, expiry intact.
    let p = payload::encode_put_ttl(b"key", b"value", 12345).expect("must fit");
    let payload::Decoded::PutTtl {
        key,
        val,
        expire_at,
    } = payload::decode(&p).expect("valid TTL put decodes")
    else {
        panic!("TTL put decoded to wrong variant");
    };
    assert_eq!(key, b"key");
    assert_eq!(val, b"value");
    assert_eq!(expire_at, 12345);

    // Max-size TTL payload (8 + key + value = 29) accepted; 30 rejected.
    assert!(payload::encode_put_ttl(&[b'k'; 10], &[b'v'; 11], 7).is_some());
    assert!(payload::encode_put_ttl(&[b'k'; 10], &[b'v'; 12], 7).is_none());
    assert!(payload::encode_put_ttl(b"", b"v", 7).is_none());

    // expire_at == 0 encodes a plain Put (mirrors wal::append_ttl):
    // byte-identical to encode_put, key and value intact.
    let p = payload::encode_put_ttl(b"key", b"value", 0).expect("must fit");
    assert_eq!(p, payload::encode_put(b"key", b"value").expect("must fit"));
    let payload::Decoded::Put { key, val } = payload::decode(&p).expect("decodes") else {
        panic!("zero-expiry TTL decoded to wrong variant");
    };
    assert_eq!(key, b"key");
    assert_eq!(val, b"value");
}

#[test]
fn payload_encode_never_panics_on_oversize() {
    // Adversarial lengths must return None, never panic (the old
    // `klen + vlen` u8 addition overflowed here in debug builds).
    assert!(payload::encode_put(b"k", &[0u8; 255]).is_none());
    assert!(payload::encode_put(&[0u8; 255], b"v").is_none());
    assert!(payload::encode_delete(&[0u8; 255]).is_none());
    assert!(payload::encode_range_delete(&[0u8; 255], b"z").is_none());
    assert!(payload::encode_range_delete(b"a", &[0u8; 255]).is_none());
    assert!(payload::encode_put_ttl(b"k", &[0u8; 255], 9).is_none());
    assert!(payload::encode_put_ttl(&[0u8; 255], b"v", 9).is_none());
}

#[test]
fn payload_decode_never_panics() {
    // Total over adversarial inputs: every op byte × hostile lengths
    // must yield Ok or Err, never a panic or out-of-bounds slice.
    for op in 0u8..=255 {
        for a in [0u8, 1, 21, 22, 29, 30, 255] {
            for b in [0u8, 1, 29, 30, 255] {
                let mut p = [0xABu8; 32];
                p[0] = op;
                p[1] = a;
                p[2] = b;
                let _ = payload::decode(&p);
            }
        }
    }
}

#[test]
fn payload_decode_rejects_malformed() {
    // Malformed payloads must Err, never silently become valid writes.
    // Bad op byte.
    let mut p = [0u8; 32];
    p[0] = 0xFF;
    p[1] = 1;
    p[3] = b'k';
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadOp));

    // Zero key length.
    let mut p = payload::encode_put(b"k", b"v").expect("fits");
    p[1] = 0;
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadKeyLen));

    // Overlong key length.
    let mut p = payload::encode_put(b"k", b"v").expect("fits");
    p[1] = 30;
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadKeyLen));

    // Key+value exceeding the 29-byte budget.
    let mut p = payload::encode_put(b"k", b"v").expect("fits");
    p[1] = 20;
    p[2] = 10; // 20 + 10 > 29
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadValLen));

    // Delete with nonzero value length.
    let mut p = payload::encode_delete(b"k").expect("fits");
    p[2] = 1;
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadValLen));

    // Range delete with bounds exceeding the 29-byte budget.
    let mut p = payload::encode_range_delete(b"a", b"z").expect("fits");
    p[1] = 20;
    p[2] = 10; // 20 + 10 > 29
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadValLen));

    // Range delete with an empty end bound.
    let mut p = payload::encode_range_delete(b"a", b"z").expect("fits");
    p[2] = 0;
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadKeyLen));

    // TTL put with 8 + key + value exceeding the 29-byte budget.
    let mut p = payload::encode_put_ttl(b"k", b"v", 9).expect("fits");
    p[1] = 21;
    p[2] = 1; // 8 + 21 + 1 > 29
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadValLen));

    // TTL put with zero key length.
    let mut p = payload::encode_put_ttl(b"k", b"v", 9).expect("fits");
    p[1] = 0;
    assert_eq!(payload::decode(&p), Err(payload::DecodeError::BadKeyLen));
}

#[test]
fn malformed_payload_poisons_drainer() {
    // A malformed payload is never silently written: the drainer poisons
    // and durable does not advance.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    // Craft a payload with a bad op byte and publish it directly.
    let mut bad = [0u8; 32];
    bad[0] = 0xFF;
    bad[1] = 1;
    bad[3] = b'k';
    let t = ring.try_claim().expect("ring has space");
    assert_eq!(ring.publish(t, &bad), PublishOutcome::Published);

    let err = block_on(drainer.sweep()).expect_err("malformed must error");
    assert_eq!(err, horton::Error::BadPayload);
    assert!(drainer.is_poisoned());
    assert_eq!(durable.load(Ordering::Acquire), 0);
}

#[test]
fn watermark_pins_drain_not_claim_head() {
    // SPEC §9: snapshots pin the drain watermark, not the claim head.
    // The claim head can run ahead of durability; a snapshot pinned at
    // the head would claim visibility of tickets that are not WAL-durable.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    // MAX_WRITES=2 so one sweep cannot drain everything claimed.
    let mut drainer = make_drainer::<8, 2>(&ring, &durable);

    for i in 0..5u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = payload::encode_put(&[b'k', b'0' + i], &[b'v', b'0' + i]).expect("fits");
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }

    let outcome = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 2 });
    assert_eq!(drainer.durable_watermark(), 2);

    // Claim two more (head advances to 7) but do not sweep.
    for _ in 0..2 {
        let t = ring.try_claim().expect("ring has space");
        let p = payload::encode_put(b"k9", b"v9").expect("fits");
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }

    // The watermark still pins the drain position: tickets 2..7 are
    // claimed but not durable. Pinning the head (7) would be wrong.
    assert_eq!(drain_watermark(&durable), 2);
    assert_eq!(drainer.durable_watermark(), 2);

    // The Db contains exactly the durable prefix: 2 records.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    // k0 and k1 were in the first sweep (tickets 0, 1).
    assert!(block_on(db.get(b"k0", &mut buf)).expect("get ok").is_some());
    assert!(block_on(db.get(b"k1", &mut buf)).expect("get ok").is_some());
}

#[test]
fn watermark_is_monotonic_across_sweeps() {
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    let mut prev = drainer.durable_watermark();
    assert_eq!(prev, 0);
    for batch in 0..3u8 {
        for i in 0..3u8 {
            let t = ring.try_claim().expect("ring has space");
            let n = batch * 3 + i;
            let p = payload::encode_put(&[b'k', b'0' + n], &[b'v', b'0' + n]).expect("fits");
            assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
        }
        block_on(drainer.sweep()).expect("sweep ok");
        let w = drainer.durable_watermark();
        assert!(w >= prev, "watermark must never move backward");
        prev = w;
    }
    // 9 tickets drained from a 0 base.
    assert_eq!(prev, 9);
}

#[test]
fn fenced_tickets_advance_watermark_without_wal_records() {
    // A fenced ticket is dead: it advances the watermark (the contiguous
    // resolved prefix) but leaves no WAL trace. A snapshot at the
    // watermark sees exactly the durable records.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    drainer.set_stall_budget(0);

    // t0 published; t1 claimed but never published (stalled writer).
    let t0 = ring.try_claim().expect("space");
    let p0 = payload::encode_put(b"k0", b"v0").expect("fits");
    assert_eq!(ring.publish(t0, &p0), PublishOutcome::Published);
    let _t1 = ring.try_claim().expect("space");

    // First sweep drains t0; the stalled t1 is not fenced yet (progress
    // was made). Second sweep sees only the stalled t1 and fences it.
    let outcome = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 1 });
    assert_eq!(drainer.durable_watermark(), 1);
    let outcome = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(outcome, SweepOutcome::Fenced { ticket: 1 });
    assert_eq!(drainer.durable_watermark(), 2);

    // The Db holds only t0's record; the fenced ticket left no trace.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k0", &mut buf))
        .expect("get ok")
        .expect("k0 present");
    assert_eq!(&buf[..len], b"v0");
}

#[test]
fn stalled_on_memtable_full_then_flush_and_retry() {
    // CAP=16: fill the memtable via the drainer, then verify Stalled,
    // flush, and successful retry with no ticket loss.
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 8>(&ring, &durable);

    // Publish 16 puts (fills the memtable: CAP=16).
    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = payload::encode_put(&[b'k', i], &[b'v', i]).expect("fits");
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    // Two sweeps drain all 16 (MAX_WRITES=8).
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 16);

    // Publish 2 more. The memtable is full, so the sweep stalls.
    for i in 16..18u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = payload::encode_put(&[b'k', i], &[b'v', i]).expect("fits");
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    let outcome = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(outcome, SweepOutcome::Stalled);
    // Nothing advanced; the tickets are buffered, not lost.
    assert_eq!(durable.load(Ordering::Acquire), 16);
    assert_eq!(drainer.pending(), 2);

    // Host flushes the memtable, then re-sweeps: the buffered tickets
    // are applied.
    block_on(drainer.flush()).expect("flush ok");
    let outcome = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 2 });
    assert_eq!(durable.load(Ordering::Acquire), 18);

    // All 18 keys are in the Db.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for i in 0..18u8 {
        let len = block_on(db.get(&[b'k', i], &mut buf))
            .expect("get ok")
            .expect("key present");
        assert_eq!(&buf[..len], &[b'v', i]);
    }
}

#[test]
fn stalled_sweep_drains_nothing_new() {
    // While tickets are stalled on a full memtable, later-published tickets
    // must wait: the sweep drains nothing new until the host flushes and the
    // stalled tickets are retried first (ticket order is preserved).
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 8>(&ring, &durable);

    // Fill the memtable (CAP=16) and drain it in two sweeps.
    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 16);

    // Two more tickets stall on the full memtable.
    for i in 16..18u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );
    assert_eq!(drainer.pending(), 2);

    // Publish two NEW tickets while stalled. The next sweep must not drain
    // them: the stalled pair still owns the head of the line.
    for i in 18..20u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );
    assert_eq!(
        drainer.pending(),
        2,
        "new tickets must not join the pending set while stalled"
    );
    assert_eq!(durable.load(Ordering::Acquire), 16);

    // Host flushes; the stalled pair retries first, then the new pair.
    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 18);
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 20);

    // All 20 keys landed with the right values, in ticket order.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for i in 0..20u8 {
        let len = block_on(db.get(&[b'k', i], &mut buf))
            .expect("get ok")
            .expect("key present");
        assert_eq!(&buf[..len], &[b'v', i]);
    }
}

#[test]
fn stalled_retry_applies_batch_exactly_once() {
    // After flush + retry, each stalled ticket is applied exactly once: the
    // watermark advances by exactly the pending count, the pending set
    // clears, and the next sweep is idle (nothing re-applied).
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 8>(&ring, &durable);

    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    let _ = block_on(drainer.sweep()).expect("sweep ok");
    let _ = block_on(drainer.sweep()).expect("sweep ok");
    for i in 16..18u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );

    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    // Exactly the two stalled tickets were acknowledged — no more, no less.
    assert_eq!(durable.load(Ordering::Acquire), 18);
    assert_eq!(drainer.pending(), 0);
    // Nothing left to re-apply: the retry did not duplicate the batch.
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Idle
    );
    assert_eq!(durable.load(Ordering::Acquire), 18);

    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for i in 0..18u8 {
        let len = block_on(db.get(&[b'k', i], &mut buf))
            .expect("get ok")
            .expect("key present");
        assert_eq!(&buf[..len], &[b'v', i]);
    }
}

#[test]
fn stalled_flush_failure_acks_nothing() {
    // A failed host flush while stalled acknowledges nothing: the pending
    // tickets stay buffered, the watermark does not move, the drainer is
    // not poisoned, and a retried flush + sweep completes normally.
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    // The two drain sweeps each issue one WAL flush first (probed). Fail
    // the next device flush — the first one inside `Db::flush`, which
    // aborts the whole host flush at once — then let the retry succeed.
    let device = FailFlushNTimes::new(MemDevice::<512>::new(), 1 + 2, 1);
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 32, 8>::new(&ring, db, &durable);

    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 }
    );
    for i in 16..18u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );
    assert_eq!(durable.load(Ordering::Acquire), 16);

    // The flush fails: nothing is acknowledged.
    let err = block_on(drainer.flush()).expect_err("flush must fail");
    assert_eq!(err, horton::Error::Device(TestError));
    assert!(!drainer.is_poisoned(), "flush failure must not poison");
    assert_eq!(drainer.pending(), 2, "pending tickets stay buffered");
    assert_eq!(durable.load(Ordering::Acquire), 16);

    // Retry the flush: it succeeds, and the stalled tickets drain.
    block_on(drainer.flush()).expect("retry flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 18);

    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for i in 0..18u8 {
        let len = block_on(db.get(&[b'k', i], &mut buf))
            .expect("get ok")
            .expect("key present");
        assert_eq!(&buf[..len], &[b'v', i]);
    }
}

#[test]
fn poison_with_fenced_ticket_interleaved() {
    // A malformed payload after a good put and a fenced (skipped) ticket.
    // The drainer writes and acknowledges the two tickets before it, then
    // poisons on it and keeps it pending (issue #48).
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    // t0: good put. t1: claimed then force-released (fenced → skipped).
    // t2: malformed payload.
    let t0 = ring.try_claim().expect("ring has space");
    let p0 = put_payload(b"k0", b"v0");
    assert_eq!(ring.publish(t0, &p0), PublishOutcome::Published);
    let t1 = ring.try_claim().expect("ring has space");
    assert_eq!(ring.force_release_slot(t1), ForceReleaseOutcome::Released);
    let t2 = ring.try_claim().expect("ring has space");
    let mut bad = [0u8; 32];
    bad[0] = 0xFF;
    bad[1] = 1;
    bad[3] = b'k';
    assert_eq!(ring.publish(t2, &bad), PublishOutcome::Published);
    assert_eq!((t0, t1, t2), (0, 1, 2));

    assert_eq!(
        block_on(drainer.sweep()).expect("the good prefix is written"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert!(is_ticket_durable(&durable, t0));
    assert!(is_ticket_durable(&durable, t1));
    let err = block_on(drainer.sweep()).expect_err("malformed must error");
    assert_eq!(err, horton::Error::BadPayload);
    assert!(drainer.is_poisoned());
    assert_eq!(drainer.bad_ticket(), Some(t2));
    assert_eq!(durable.load(Ordering::Acquire), 2);
    assert!(!is_ticket_durable(&durable, t2));
    // The bad ticket stays pending, not lost and not acked.
    assert_eq!(drainer.pending(), 1);

    // A poisoned drainer stays stopped.
    let outcome = block_on(drainer.sweep()).expect("poisoned sweep stays idle");
    assert_eq!(outcome, SweepOutcome::Idle);
    assert_eq!(durable.load(Ordering::Acquire), 2);
}

#[test]
fn ordered_prefix_durable_only_after_flush() {
    // Regression: t0 is WAL-bearing, t1 is skipped (dead). While t0's
    // flush is pending, durable must not advance at all — not even over
    // the skipped t1. After the flush succeeds, durable advances over
    // the entire contiguous resolved prefix (t0 and t1).
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);

    // Flush pends once: the device lets open's flush through, so the next flush
    // poll is the sweep's Db::write.
    let device = PendingFlush::<_, 512>::new(MemDevice::<512>::new(), 1);
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 8, 8>::new(&ring, db, &durable);

    // t0 published (WAL-bearing).
    let t0 = ring.try_claim().expect("space");
    let p0 = payload::encode_put(b"k0", b"v0").expect("fits");
    assert_eq!(ring.publish(t0, &p0), PublishOutcome::Published);
    // t1 claimed, then its writer died and the host force-released it:
    // the drainer will see it as Skipped.
    let t1 = ring.try_claim().expect("space");
    assert_eq!(ring.force_release_slot(t1), ForceReleaseOutcome::Released);

    // Hand-poll the sweep: the flush pends, so the sweep pends.
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    let outcome = {
        let mut sweep = core::pin::pin!(drainer.sweep());
        assert_eq!(
            sweep.as_mut().poll(&mut cx),
            Poll::Pending,
            "sweep must pend on the flush"
        );
        // O1: durable has not advanced — t0's batch is not flush-acknowledged,
        // and the skipped t1 must not resolve early.
        assert_eq!(durable.load(Ordering::Acquire), 0);
        assert!(!is_ticket_durable(&durable, t0));
        assert!(!is_ticket_durable(&durable, t1));

        // Second poll: the flush completes and the sweep resolves both tickets.
        match sweep.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(o)) => o,
            Poll::Ready(Err(e)) => panic!("sweep must succeed, got {e:?}"),
            Poll::Pending => panic!("sweep must complete after the flush"),
        }
    };
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 2 });
    assert_eq!(durable.load(Ordering::Acquire), 2);
    assert!(is_ticket_durable(&durable, t0));
    assert!(is_ticket_durable(&durable, t1));

    // t0's data is in the Db; the skipped t1 left no trace.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k0", &mut buf))
        .expect("get ok")
        .expect("k0 present");
    assert_eq!(&buf[..len], b"v0");
}

/// Seeded reopen across the 31-bit wrap: the ring is reseeded from the
/// recovered `durable` watermark (the `Drainer::new` contract), tickets
/// drain across `TICKET_MASK -> 0`, and the watermark advances through
/// the boundary with every ticket's data landing in the Db.
#[test]
fn sweep_advances_watermark_across_ticket_wrap() {
    use horton::ring::TICKET_MASK;

    let seed: u32 = TICKET_MASK - 2;
    let ring = Ring::<8>::new_seeded(seed);
    // Reopen: `durable` is recovered from the WAL, the ring reseeded from it.
    let durable = AtomicU32::new(seed);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    // Six tickets across the wrap: seed, seed+1, TICKET_MASK, 0, 1, 2.
    let mut tickets = [0u32; 6];
    for (i, t) in tickets.iter_mut().enumerate() {
        let key = [b'k', b'0' + u8::try_from(i).expect("six tickets")];
        *t = publish(&ring, &key, b"v");
    }
    assert_eq!(
        tickets,
        [seed, seed + 1, TICKET_MASK, 0, 1, 2],
        "tickets must cross the wrap in order"
    );
    for &t in &tickets {
        assert!(
            !is_ticket_durable(&durable, t),
            "t{t} not durable before sweep"
        );
    }

    let outcome = block_on(drainer.sweep()).expect("sweep must succeed");
    assert_eq!(outcome, SweepOutcome::Swept { tickets: 6 });

    // The watermark stepped through the wrap: TICKET_MASK -> 0 -> 1 -> 2 -> 3.
    assert_eq!(drain_watermark(&durable), 3);
    assert_eq!(durable.load(Ordering::Acquire), 3);
    for &t in &tickets {
        assert!(is_ticket_durable(&durable, t), "t{t} durable after sweep");
    }
    // A ticket from the far side of the wrap is not durable.
    assert!(!is_ticket_durable(&durable, 3));

    // Every ticket's data landed — including the pre-wrap tickets.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for i in 0..6usize {
        let key = [b'k', b'0' + u8::try_from(i).expect("six tickets")];
        let len = block_on(db.get(&key, &mut buf))
            .expect("get ok")
            .expect("key present");
        assert_eq!(&buf[..len], b"v", "k{i} must hold its value");
    }
}

/// `is_ticket_durable` is modular arithmetic: the wrap boundary must not
/// confuse "just durable" with "a whole lap behind".
#[test]
fn durable_check_wraps_modular() {
    use horton::ring::TICKET_MASK;

    // Just across the wrap: durable advanced past the boundary.
    let d = AtomicU32::new(0);
    assert!(is_ticket_durable(&d, TICKET_MASK), "dist 1 across the wrap");
    let d = AtomicU32::new(1);
    assert!(is_ticket_durable(&d, TICKET_MASK), "dist 2 across the wrap");
    assert!(is_ticket_durable(&d, 0), "dist 1");

    // The long way around is not durable.
    let d = AtomicU32::new(TICKET_MASK);
    assert!(!is_ticket_durable(&d, 0), "dist 2^31-1 is behind");
    assert!(!is_ticket_durable(&d, TICKET_MASK), "dist 0 is not durable");
    let d = AtomicU32::new(0);
    assert!(!is_ticket_durable(&d, 1), "dist 2^31-1 across the wrap");

    // A few ticks past the wrap still see the pre-wrap tickets as durable.
    let d = AtomicU32::new(5);
    assert!(is_ticket_durable(&d, TICKET_MASK - 1), "dist 6");
    assert!(!is_ticket_durable(&d, 6), "dist 2^31-1");

    // The watermark load masks to the 31-bit ticket space.
    let d = AtomicU32::new(0x8000_0005);
    assert_eq!(drain_watermark(&d), 5, "bit 31 is never a ticket");
}

#[test]
fn durable_seqnum_tracks_acked_prefix() {
    // Tickets and Db seqnums are independent counters (SPEC §13): the
    // drainer learns the mapping from Db::write's return. Each op in a
    // drained batch consumes exactly one seqnum; fenced tickets consume
    // none.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    // Fresh Db: no seqnums issued yet.
    assert_eq!(drainer.durable_seqnum(), 0);

    // 3 puts → seqnums 1..=3.
    for i in 0..3u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 3 }
    );
    assert_eq!(drainer.durable_seqnum(), 3);

    // A delete consumes a seqnum too; a fenced ticket consumes none.
    let t = ring.try_claim().expect("ring has space");
    let p = payload::encode_delete(b"k0").expect("fits");
    assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    let f = ring.try_claim().expect("ring has space");
    assert_eq!(ring.force_release_slot(f), ForceReleaseOutcome::Released);
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    // Only the delete took a seqnum: 3 → 4. The fence moved the ticket
    // watermark (durable == 5) but not the seqnum watermark.
    assert_eq!(drainer.durable_seqnum(), 4);
    assert_eq!(durable.load(Ordering::Acquire), 5);

    // An all-skipped sweep moves the ticket watermark but no seqnums.
    let f2 = ring.try_claim().expect("ring has space");
    assert_eq!(ring.force_release_slot(f2), ForceReleaseOutcome::Released);
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert_eq!(drainer.durable_seqnum(), 4);
    assert_eq!(durable.load(Ordering::Acquire), 6);
}

#[test]
fn durable_seqnum_frozen_while_stalled() {
    // A stalled sweep writes nothing, so the seqnum watermark does not
    // move until the host flushes and the retry lands.
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 8>(&ring, &durable);

    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    let _ = block_on(drainer.sweep()).expect("sweep ok");
    let _ = block_on(drainer.sweep()).expect("sweep ok");
    assert_eq!(drainer.durable_seqnum(), 16);

    for i in 16..18u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );
    assert_eq!(drainer.durable_seqnum(), 16);

    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert_eq!(drainer.durable_seqnum(), 18);
}

#[test]
fn snapshot_pins_acked_prefix() {
    // Drainer::snapshot pins the Db tip, which right after a sweep is
    // exactly durable_seqnum: reads at the snapshot see precisely the
    // acknowledged ticket prefix, however much is written afterwards.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);

    for i in 0..4u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 4 }
    );
    assert_eq!(drainer.durable_seqnum(), 4);

    let snap = drainer.snapshot().expect("snapshot ok");
    assert_eq!(snap, 4, "snapshot pins the acked seqnum watermark");

    // Write more through the drainer; the old snapshot must not see it.
    for i in 4..6u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert_eq!(drainer.durable_seqnum(), 6);

    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    // Acked prefix visible at the snapshot...
    let len = block_on(db.get_at(&[b'k', 2], &mut buf, snap))
        .expect("get_at ok")
        .expect("k2 visible at snapshot");
    assert_eq!(&buf[..len], &[b'v', 2]);
    // ...later writes invisible at the snapshot, visible at the tip.
    assert_eq!(
        block_on(db.get_at(&[b'k', 4], &mut buf, snap)).expect("get_at ok"),
        None
    );
    let len = block_on(db.get_at(&[b'k', 4], &mut buf, 6))
        .expect("get_at ok")
        .expect("k4 visible at tip");
    assert_eq!(&buf[..len], &[b'v', 4]);
}

// ── SPEC §17: recovery and initialization ─────────────────────────────
// The ring is RAM-only. A crash is modeled honestly: the ring, the
// drainer, and the Db are dropped at the end of a phase block — there
// is no Drop/close cleanup anywhere in src/, so leaving the block is
// exactly a dead process. Recovery is a fresh `Ring::new()` over
// `Db::open()` on the same device; ticket state is never reseeded,
// only the Db tip is recovered (§13).

/// Opens a test-geometry Db on `device` and returns a drainer over it.
/// The ten-consts annotation lives here once so reopen tests that swap
/// device wrappers (`CrashDevice`, …) don't repeat it at every site.
fn open_drainer<'r, D, const N: usize, const MAX_WRITES: usize>(
    ring: &'r Ring<N>,
    device: D,
    durable: &'r AtomicU32,
) -> Drainer<'r, D, 512, 32, 32, 16, 1024, 2, 4, 64, 0, N, MAX_WRITES>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
{
    let mut db = horton::Db::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    Drainer::new(ring, db, durable)
}

#[test]
fn reopen_recovers_acked_prefix() {
    // Phase 1 (healthy): three puts, swept and acked. Leaving the block
    // drops the ring, the drainer, and the Db: the crash.
    let device = {
        let ring = Ring::<8>::new();
        let durable = AtomicU32::new(0);
        let mut drainer = make_drainer::<8, 8>(&ring, &durable);
        publish(&ring, b"k0", b"v0");
        publish(&ring, b"k1", b"v1");
        publish(&ring, b"k2", b"v2");
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep ok"),
            SweepOutcome::Swept { tickets: 3 }
        );
        assert_eq!(durable.load(Ordering::Acquire), 3);
        drainer.into_db().into_device()
    };

    // Phase 2 (fresh boot): a brand-new ring from ticket 0 on the same
    // device. No ticket state is reseeded — only the Db tip is recovered.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = open_drainer::<_, 8, 8>(&ring, device, &durable);
    // durable_seqnum reseeds from the recovered Db tip: the three puts
    // took seqnums 1..=3 (§13 + §17).
    assert_eq!(drainer.durable_seqnum(), 3);
    // The fresh ring writes normally from ticket 0...
    publish(&ring, b"k3", b"v3");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert_eq!(durable.load(Ordering::Acquire), 1);
    assert_eq!(drainer.durable_seqnum(), 4);

    // ...and the acknowledged prefix survived the crash.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for (key, val) in [
        (b"k0", b"v0"),
        (b"k1", b"v1"),
        (b"k2", b"v2"),
        (b"k3", b"v3"),
    ] {
        let len = block_on(db.get(key, &mut buf))
            .expect("get ok")
            .expect("key present after reopen");
        assert_eq!(&buf[..len], val);
    }
}

#[test]
fn reopen_fenced_writes_absent() {
    // Phase 1: t0 published and acked; t1 claimed but never published, so
    // the second sweep fences it. The fenced ticket never reaches
    // Db::write and must leave no trace across the crash.
    let device = {
        let ring = Ring::<8>::new();
        let durable = AtomicU32::new(0);
        let mut drainer = make_drainer::<8, 8>(&ring, &durable);
        drainer.set_stall_budget(0);
        let t0 = ring.try_claim().expect("space");
        let p0 = put_payload(b"k0", b"v0");
        assert_eq!(ring.publish(t0, &p0), PublishOutcome::Published);
        let _t1 = ring.try_claim().expect("space");
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep ok"),
            SweepOutcome::Swept { tickets: 1 }
        );
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep ok"),
            SweepOutcome::Fenced { ticket: 1 }
        );
        assert_eq!(drainer.durable_watermark(), 2);
        drainer.into_db().into_device()
    };

    // Phase 2: reopen. The acked put is there; the fenced ticket — which
    // never even had a payload — left nothing behind.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let drainer = open_drainer::<_, 8, 8>(&ring, device, &durable);
    // One put took seqnum 1; the fenced ticket took none.
    assert_eq!(drainer.durable_seqnum(), 1);
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k0", &mut buf))
        .expect("get ok")
        .expect("acked k0 present after reopen");
    assert_eq!(&buf[..len], b"v0");
    assert_eq!(
        block_on(db.get(b"k1", &mut buf)).expect("get ok"),
        None,
        "fenced ticket left no trace"
    );
}

#[test]
fn reopen_drops_unacked() {
    // Phase 1: publish two puts but never sweep — they exist only in
    // RAM. The crash drops them; reopen must be clean and operational.
    let device = {
        let ring = Ring::<8>::new();
        let durable = AtomicU32::new(0);
        let drainer = make_drainer::<8, 8>(&ring, &durable);
        publish(&ring, b"k0", b"v0");
        publish(&ring, b"k1", b"v1");
        assert_eq!(durable.load(Ordering::Acquire), 0);
        drainer.into_db().into_device()
    };

    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = open_drainer::<_, 8, 8>(&ring, device, &durable);
    assert_eq!(drainer.durable_seqnum(), 0);
    // The reopened Db takes new writes from the fresh ring...
    publish(&ring, b"k2", b"v2");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    // ...while the unacked puts are gone.
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    assert_eq!(block_on(db.get(b"k0", &mut buf)).expect("get ok"), None);
    assert_eq!(block_on(db.get(b"k1", &mut buf)).expect("get ok"), None);
    let len = block_on(db.get(b"k2", &mut buf))
        .expect("get ok")
        .expect("k2 present");
    assert_eq!(&buf[..len], b"v2");
}

#[test]
fn crash_sweep_truncations_are_durably_linearizable() {
    // Crash the device at every block-write position of a sweep, then
    // reopen on the truncated prefix. `CrashDevice` reports Ok for
    // dropped writes — the lie a dying process tells itself — so the
    // crashed batch's ack is inside the crash window and means nothing.
    // What must hold at *every* truncation point is durable
    // linearizability: everything acked *before* the crash is present,
    // and the crashed batch is all-or-nothing (WAL groups replay whole;
    // a truncation can never surface a torn prefix of a batch).
    for crash_at in 0..16usize {
        // Phase 1 (healthy): ack k0..k2.
        let device = {
            let ring = Ring::<8>::new();
            let durable = AtomicU32::new(0);
            let mut drainer = open_drainer::<_, 8, 8>(&ring, MemDevice::<512>::new(), &durable);
            publish(&ring, b"k0", b"v0");
            publish(&ring, b"k1", b"v1");
            publish(&ring, b"k2", b"v2");
            assert_eq!(
                block_on(drainer.sweep()).expect("sweep ok"),
                SweepOutcome::Swept { tickets: 3 }
            );
            drainer.into_db().into_device()
        };

        // Phase 2 (crash): truncate block writes at `crash_at` during
        // the second sweep, then drop everything mid-flight.
        let device = {
            let ring = Ring::<8>::new();
            let durable = AtomicU32::new(0);
            let mut drainer = open_drainer::<_, 8, 8>(
                &ring,
                CrashDevice::<MemDevice<512>, 512>::new(device, crash_at),
                &durable,
            );
            publish(&ring, b"k3", b"v3");
            publish(&ring, b"k4", b"v4");
            publish(&ring, b"k5", b"v5");
            let _ = block_on(drainer.sweep()).expect("sweep ok");
            drainer.into_db().into_device().into_inner()
        };

        // Phase 3 (recovery): reopen on the truncated prefix.
        let ring = Ring::<8>::new();
        let durable = AtomicU32::new(0);
        let drainer = open_drainer::<_, 8, 8>(&ring, device, &durable);
        let db = drainer.into_db();
        let mut buf = [0u8; 32];
        for key in [b"k0", b"k1", b"k2"] {
            assert!(
                block_on(db.get(key, &mut buf)).expect("get ok").is_some(),
                "crash_at={crash_at}: acked key lost"
            );
        }
        let mut surfaced = 0;
        for key in [b"k3", b"k4", b"k5"] {
            if block_on(db.get(key, &mut buf)).expect("get ok").is_some() {
                surfaced += 1;
            }
        }
        assert!(
            surfaced == 0 || surfaced == 3,
            "crash_at={crash_at}: torn batch surfaced ({surfaced}/3)"
        );
    }
}

// ── Issue #47: capacity errors that a flush answers ───────────────────

horton::db_types! {
    block: 4096, key_max: 64, val_max: 256;
    type Db = QuickDb; type Compaction = QuickCompaction;
}

/// The README quickstart shape: 64 memtable entries, 78 WAL blocks.
type QuickDrainer<'r> = Drainer<
    'r,
    MemDevice<4096>,
    4096,
    64,
    256,
    64,
    { horton::defaults::memtable_arena(64, 64, 256) },
    4,
    4,
    256,
    0,
    8,
    8,
>;

/// The scratch for [`TestDrainer`]'s geometry.
type TestCompaction = horton::Compaction<512, 32, 32, 64>;

/// Returns a drainer on the quickstart shape and its WAL block count.
fn quick_drainer<'r>(ring: &'r Ring<8>, durable: &'r AtomicU32) -> (QuickDrainer<'r>, u32) {
    let mut db = QuickDb::new(MemDevice::<4096>::new(), horton::Config::whole_device(512));
    block_on(db.open()).expect("db open must succeed");
    let cfg = db.config();
    let wal = u32::try_from(cfg.wal_end - cfg.wal_start).expect("small WAL");
    // One flush at write CAP (64) must come before the WAL is full.
    assert!(wal > 64 && wal < 128, "geometry: {wal} WAL blocks");
    (Drainer::new(ring, db, durable), wal)
}

/// What [`settle`] did.
#[derive(Default)]
struct Settled {
    stalls: usize,
    compactions: usize,
}

/// Sweeps until `Swept`. On `Stalled` it flushes. If the flush returns
/// `NeedsCompaction`, it compacts, then flushes again. Every loop has a
/// limit, so a bug fails the test and does not hang it.
fn settle<
    D,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const CAP: usize,
    const ARENA: usize,
    const LEVELS: usize,
    const TABLES: usize,
    const BLOOM_BYTES: usize,
    const N: usize,
    const W: usize,
>(
    drainer: &mut Drainer<
        '_,
        D,
        BLOCK,
        KEY_MAX,
        VAL_MAX,
        CAP,
        ARENA,
        LEVELS,
        TABLES,
        BLOOM_BYTES,
        0,
        N,
        W,
    >,
    scratch: &mut horton::Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>,
) -> Settled
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
{
    let mut done = Settled::default();
    for _ in 0..16 {
        match block_on(drainer.sweep()).expect("a capacity error must not poison") {
            SweepOutcome::Swept { .. } => return done,
            SweepOutcome::Stalled => {
                done.stalls += 1;
                flush_or_compact(drainer, scratch, &mut done.compactions);
            }
            SweepOutcome::Idle | SweepOutcome::Fenced { .. } => {
                panic!("Idle with a published ticket")
            }
        }
    }
    panic!("no Swept after 16 sweeps");
}

/// Flushes. On `NeedsCompaction` it compacts to `Done` and flushes again.
fn flush_or_compact<
    D,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const CAP: usize,
    const ARENA: usize,
    const LEVELS: usize,
    const TABLES: usize,
    const BLOOM_BYTES: usize,
    const N: usize,
    const W: usize,
>(
    drainer: &mut Drainer<
        '_,
        D,
        BLOCK,
        KEY_MAX,
        VAL_MAX,
        CAP,
        ARENA,
        LEVELS,
        TABLES,
        BLOOM_BYTES,
        0,
        N,
        W,
    >,
    scratch: &mut horton::Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>,
    compactions: &mut usize,
) where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
{
    for _ in 0..8 {
        match block_on(drainer.flush()) {
            Ok(()) => return,
            Err(horton::Error::NeedsCompaction) => {
                *compactions += 1;
                compact_to_done(drainer, scratch);
            }
            Err(e) => panic!("flush failed: {e:?}"),
        }
    }
    panic!("no flush after 8 compactions");
}

/// Runs `compact_step` until `Done`.
fn compact_to_done<
    D,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const CAP: usize,
    const ARENA: usize,
    const LEVELS: usize,
    const TABLES: usize,
    const BLOOM_BYTES: usize,
    const N: usize,
    const W: usize,
>(
    drainer: &mut Drainer<
        '_,
        D,
        BLOCK,
        KEY_MAX,
        VAL_MAX,
        CAP,
        ARENA,
        LEVELS,
        TABLES,
        BLOOM_BYTES,
        0,
        N,
        W,
    >,
    scratch: &mut horton::Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>,
) where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
{
    for _ in 0..10_000 {
        if block_on(drainer.compact_step(scratch)).expect("compact ok") == horton::Progress::Done {
            return;
        }
    }
    panic!("no Done after 10,000 compaction steps");
}

/// Writes `count` puts `sensor/NNNN`, one write in each sweep.
fn trickle(
    drainer: &mut QuickDrainer<'_>,
    ring: &Ring<8>,
    durable: &AtomicU32,
    scratch: &mut QuickCompaction,
    from: u32,
    count: u32,
) -> Settled {
    let mut all = Settled::default();
    for i in from..from + count {
        let p = put_payload(format!("sensor/{i:04}").as_bytes(), b"21.5C");
        let put = horton::writer::put(ring, durable, &p).expect("ring has space");
        let done = settle(drainer, scratch);
        all.stalls += done.stalls;
        all.compactions += done.compactions;
        assert!(is_ticket_durable(durable, put.ticket()), "write {i}");
    }
    all
}

#[test]
fn wal_full_stalls_and_keeps_tickets() {
    // Each sweep writes one put to one WAL block. The memtable fills at
    // write 64. That flush does not wrap the WAL. The next write after
    // the last WAL block gets `WalFull`.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let (mut drainer, wal) = quick_drainer(&ring, &durable);
    let mut scratch = QuickCompaction::new();
    trickle(&mut drainer, &ring, &durable, &mut scratch, 0, wal);
    assert_eq!(durable.load(Ordering::Acquire), wal);
    assert_eq!(drainer.durable_seqnum(), u64::from(wal));

    let key = format!("sensor/{wal:04}");
    let p = put_payload(key.as_bytes(), b"21.5C");
    let put = horton::writer::put(&ring, &durable, &p).expect("ring has space");
    assert_eq!(
        block_on(drainer.sweep()).expect("WalFull must not poison"),
        SweepOutcome::Stalled
    );
    assert!(!drainer.is_poisoned());
    assert_eq!(drainer.pending(), 1, "the ticket stays buffered");
    assert!(!is_ticket_durable(&durable, put.ticket()));
    assert_eq!(drainer.durable_seqnum(), u64::from(wal), "no seqnum used");

    // Flush, then sweep again. The flush wraps the WAL.
    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert!(is_ticket_durable(&durable, put.ticket()));
    assert_eq!(durable.load(Ordering::Acquire), wal + 1);
    assert_eq!(drainer.durable_seqnum(), u64::from(wal) + 1);

    let db = drainer.into_db();
    let mut buf = [0u8; 256];
    let len = block_on(db.get(key.as_bytes(), &mut buf))
        .expect("get ok")
        .expect("key present");
    assert_eq!(&buf[..len], b"21.5C");
}

#[test]
fn wal_full_keeps_a_batch_with_a_fenced_ticket() {
    // A WAL-full stall keeps all tickets of the batch, also a fenced
    // one. The fenced ticket takes no seqnum.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let (mut drainer, wal) = quick_drainer(&ring, &durable);
    let mut scratch = QuickCompaction::new();
    trickle(&mut drainer, &ring, &durable, &mut scratch, 0, wal);

    let a = publish(&ring, b"a", b"1");
    let f = ring.try_claim().expect("ring has space");
    assert_eq!(ring.force_release_slot(f), ForceReleaseOutcome::Released);
    let b = publish(&ring, b"b", b"2");
    for _ in 0..2 {
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep ok"),
            SweepOutcome::Stalled,
            "a stalled sweep stays stalled until a flush"
        );
        assert_eq!(drainer.pending(), 3);
        assert_eq!(durable.load(Ordering::Acquire), wal);
        assert_eq!(drainer.durable_seqnum(), u64::from(wal));
    }

    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 3 }
    );
    assert!(is_ticket_durable(&durable, a));
    assert!(is_ticket_durable(&durable, f));
    assert!(is_ticket_durable(&durable, b));
    assert_eq!(durable.load(Ordering::Acquire), wal + 3);
    assert_eq!(drainer.durable_seqnum(), u64::from(wal) + 2);
}

#[test]
fn wal_full_stalls_a_batch_of_two_blocks() {
    // A batch of 16 puts takes two WAL blocks. When one block is left,
    // `WalFull` comes with a memtable that has space, and the flush
    // wraps the WAL. The run overwrites 16 keys, so the table region
    // does not fill.
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 16>(&ring, &durable);
    let mut scratch = TestCompaction::new();
    // One batch of one block first, so the block count is odd.
    publish_n(&ring, &[(b"odd".as_slice(), b"x".as_slice())]);
    settle(&mut drainer, &mut scratch);
    let mut total = 1u32;
    let mut wal_stalls = 0;
    for r in 0..80u32 {
        let vals: Vec<(String, String)> = (0..16u32)
            .map(|j| (format!("j{j:02}-padpadpadpadpad"), format!("r{r:03}v")))
            .collect();
        let ops: Vec<(&[u8], &[u8])> = vals
            .iter()
            .map(|(k, v)| (k.as_bytes(), v.as_bytes()))
            .collect();
        publish_n(&ring, &ops);
        let done = settle(&mut drainer, &mut scratch);
        // CAP is 16: after a flush, 16 puts fit the memtable. A second
        // stall in one round is a WAL-full stall.
        if done.stalls >= 2 {
            wal_stalls += 1;
        }
        total += 16;
        assert_eq!(durable.load(Ordering::Acquire), total, "round {r}");
    }
    assert!(wal_stalls > 0, "the run must reach a WAL-full stall");

    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"j07-padpadpadpadpad", &mut buf))
        .expect("get ok")
        .expect("key present");
    assert_eq!(&buf[..len], b"r079v");
}

/// Claims and publishes one put for each `(key, val)`.
fn publish_n(ring: &Ring<32>, ops: &[(&[u8], &[u8])]) {
    for (key, val) in ops {
        let t = ring.try_claim().expect("ring has space");
        assert_eq!(
            ring.publish(t, &put_payload(key, val)),
            PublishOutcome::Published
        );
    }
}

#[test]
fn one_write_per_sweep_runs_on() {
    // This is the issue #47 case: 1000 writes, one write in each sweep.
    // Before the fix, write 78 poisoned the drainer with `WalFull`.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let (mut drainer, wal) = quick_drainer(&ring, &durable);
    let mut scratch = QuickCompaction::new();
    let done = trickle(&mut drainer, &ring, &durable, &mut scratch, 0, 1000);
    // A WAL wrap or a memtable flush, at least once for each WAL pass.
    assert!(done.stalls >= 1000 / usize::try_from(wal).expect("small"));
    assert!(done.compactions > 0, "the run must reach NeedsCompaction");
    assert_eq!(durable.load(Ordering::Acquire), 1000);

    let db = drainer.into_db();
    let mut buf = [0u8; 256];
    for i in 0..1000u32 {
        let key = format!("sensor/{i:04}");
        let len = block_on(db.get(key.as_bytes(), &mut buf))
            .expect("get ok")
            .unwrap_or_else(|| panic!("{key} present"));
        assert_eq!(&buf[..len], b"21.5C");
    }
}

#[test]
fn compact_step_answers_needs_compaction_in_place() {
    // When a flush returns `NeedsCompaction`, the host calls
    // `Drainer::compact_step`. The stalled ticket stays in the drainer.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let (mut drainer, _) = quick_drainer(&ring, &durable);
    let mut scratch = QuickCompaction::new();
    for i in 0..2000u32 {
        let p = put_payload(format!("sensor/{i:04}").as_bytes(), b"21.5C");
        let put = horton::writer::put(&ring, &durable, &p).expect("ring has space");
        match block_on(drainer.sweep()).expect("sweep ok") {
            SweepOutcome::Swept { .. } => continue,
            SweepOutcome::Stalled => {}
            SweepOutcome::Idle | SweepOutcome::Fenced { .. } => {
                panic!("Idle with a published ticket")
            }
        }
        match block_on(drainer.flush()) {
            Ok(()) => {
                assert_eq!(
                    block_on(drainer.sweep()).expect("sweep ok"),
                    SweepOutcome::Swept { tickets: 1 }
                );
            }
            Err(horton::Error::NeedsCompaction) => {
                assert!(drainer.compaction_pending());
                assert_eq!(drainer.pending(), 1);
                assert!(!is_ticket_durable(&durable, put.ticket()));
                compact_to_done(&mut drainer, &mut scratch);
                block_on(drainer.flush()).expect("flush ok after compaction");
                assert_eq!(
                    block_on(drainer.sweep()).expect("sweep ok"),
                    SweepOutcome::Swept { tickets: 1 }
                );
                assert!(is_ticket_durable(&durable, put.ticket()));
                assert!(!drainer.is_poisoned());
                assert_eq!(durable.load(Ordering::Acquire), i + 1);
                let db = drainer.into_db();
                let mut buf = [0u8; 256];
                for k in [0, i] {
                    let key = format!("sensor/{k:04}");
                    let len = block_on(db.get(key.as_bytes(), &mut buf))
                        .expect("get ok")
                        .unwrap_or_else(|| panic!("{key} present"));
                    assert_eq!(&buf[..len], b"21.5C");
                }
                return;
            }
            Err(e) => panic!("flush failed: {e:?}"),
        }
    }
    panic!("the run must reach NeedsCompaction");
}

#[test]
fn request_compaction_runs_through_the_drainer() {
    // `request_compaction` and `compaction_pending` reach the owned `Db`.
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let mut scratch = TestCompaction::new();
    let t0 = publish(&ring, b"k0", b"v0");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    block_on(drainer.flush()).expect("flush ok");
    assert!(!drainer.compaction_pending());
    assert_eq!(
        drainer.request_compaction(9),
        Err(horton::Error::BadLevel { level: 9 })
    );
    drainer.request_compaction(0).expect("request ok");
    assert!(drainer.compaction_pending());
    compact_to_done(&mut drainer, &mut scratch);
    assert!(!drainer.compaction_pending());
    assert!(!drainer.is_poisoned());
    assert!(is_ticket_durable(&durable, t0));
}

#[test]
fn resume_retries_the_batch_after_a_device_error() {
    // A device error poisons the drainer. The host removes the cause and
    // calls `resume`. The next sweep writes the same batch. `durable`
    // moves on, and no ticket is lost.
    let (ring, durable) = setup::<8>();
    let device = FailFlushNTimes::new(MemDevice::<512>::new(), 1, 1);
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 8, 8>::new(&ring, db, &durable);

    let t0 = publish(&ring, b"k0", b"v0");
    let t1 = publish(&ring, b"k1", b"v1");
    let err = block_on(drainer.sweep()).expect_err("flush failure must error");
    assert_eq!(err, horton::Error::Device(TestError));
    assert!(drainer.is_poisoned());
    assert_eq!(drainer.pending(), 2, "the batch stays buffered");
    assert_eq!(durable.load(Ordering::Acquire), 0);
    assert_eq!(
        block_on(drainer.sweep()).expect("poisoned sweep is idle"),
        SweepOutcome::Idle
    );

    drainer.resume();
    assert!(!drainer.is_poisoned());
    let t2 = publish(&ring, b"k2", b"v2");
    assert_eq!(
        block_on(drainer.sweep()).expect("retry ok"),
        SweepOutcome::Swept { tickets: 2 },
        "the retry writes only the buffered batch"
    );
    assert!(is_ticket_durable(&durable, t0));
    assert!(is_ticket_durable(&durable, t1));
    assert!(!is_ticket_durable(&durable, t2));
    // The failed batch used seqnums 1 and 2; the retry takes 3 and 4.
    assert_eq!(drainer.durable_seqnum(), 4);

    // Later writes change k0 and add and delete k2.
    publish(&ring, b"k0", b"v9");
    let p = payload::encode_delete(b"k2").expect("delete payload");
    publish_raw(&ring, &p);
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 3 }
    );
    assert!(is_ticket_durable(&durable, t2));

    // Reopen: the failed batch can replay, but the result is the same.
    let device = drainer.into_db().into_device().into_inner();
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("reopen ok");
    let mut buf = [0u8; 32];
    let len = block_on(db.get(b"k0", &mut buf))
        .expect("get ok")
        .expect("k0 present");
    assert_eq!(&buf[..len], b"v9");
    let len = block_on(db.get(b"k1", &mut buf))
        .expect("get ok")
        .expect("k1 present");
    assert_eq!(&buf[..len], b"v1");
    assert_eq!(block_on(db.get(b"k2", &mut buf)).expect("get ok"), None);
}

#[test]
fn resume_after_bad_payload_poisons_again() {
    // An error that comes from a ticket comes back after `resume`. The
    // good ticket before it completes first (issue #48).
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    publish(&ring, b"k0", b"v0");
    let mut bad = [0u8; 32];
    bad[0] = 0xEE;
    publish_raw(&ring, &bad);
    assert_eq!(
        block_on(drainer.sweep()).expect("the good ticket is written"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert_eq!(
        block_on(drainer.sweep()).expect_err("bad payload"),
        horton::Error::BadPayload
    );
    assert_eq!(drainer.pending(), 1);
    drainer.resume();
    assert_eq!(
        block_on(drainer.sweep()).expect_err("bad payload again"),
        horton::Error::BadPayload
    );
    assert!(drainer.is_poisoned());
    assert_eq!(drainer.pending(), 1);
    assert_eq!(durable.load(Ordering::Acquire), 1);
}

#[test]
fn resume_while_stalled_changes_nothing() {
    // Without poison, `resume` keeps the stalled tickets and acks none.
    let ring = Ring::<32>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<32, 8>(&ring, &durable);
    for i in 0..16u8 {
        let t = ring.try_claim().expect("ring has space");
        let p = put_payload(&[b'k', i], &[b'v', i]);
        assert_eq!(ring.publish(t, &p), PublishOutcome::Published);
    }
    for _ in 0..2 {
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep ok"),
            SweepOutcome::Swept { tickets: 8 }
        );
    }
    let t = ring.try_claim().expect("ring has space");
    assert_eq!(
        ring.publish(t, &put_payload(b"x", b"y")),
        PublishOutcome::Published
    );
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );

    drainer.resume();
    assert!(!drainer.is_poisoned());
    assert_eq!(drainer.pending(), 1);
    assert!(!is_ticket_durable(&durable, t));
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Stalled
    );
    block_on(drainer.flush()).expect("flush ok");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert!(is_ticket_durable(&durable, t));
}

// ── Issue #48: bursts and bad tickets ─────────────────────────────────

/// A drainer whose sweep (8 tickets) is larger than its memtable (4).
type SmallCapDrainer<'r> = Drainer<'r, MemDevice<512>, 512, 32, 32, 4, 1024, 2, 4, 64, 0, 16, 8>;

/// A drainer whose sweep can hold more bytes than its arena (64).
type SmallArenaDrainer<'r> = Drainer<'r, MemDevice<512>, 512, 32, 32, 16, 64, 2, 4, 64, 0, 16, 8>;

/// A drainer whose `Db` takes keys of at most 8 bytes.
type ShortKeyDrainer<'r> = Drainer<'r, MemDevice<512>, 512, 8, 16, 16, 1024, 2, 4, 64, 0, 16, 8>;

/// Claims and publishes `p` on a 16-slot ring. Returns the ticket.
fn publish16(ring: &Ring<16>, p: &[u8; 32]) -> u32 {
    let t = ring.try_claim().expect("ring has space");
    assert_eq!(ring.publish(t, p), PublishOutcome::Published);
    t
}

/// Sweeps until the drainer has no pending ticket. Flushes on `Stalled`
/// (pushed as `0`). Returns the `Swept` ticket counts in order.
fn sweep_all<const KEY_MAX: usize, const VAL_MAX: usize, const CAP: usize, const ARENA: usize>(
    drainer: &mut Drainer<
        '_,
        MemDevice<512>,
        512,
        KEY_MAX,
        VAL_MAX,
        CAP,
        ARENA,
        2,
        4,
        64,
        0,
        16,
        8,
    >,
) -> Vec<usize> {
    let mut swept = Vec::new();
    for _ in 0..64 {
        match block_on(drainer.sweep()).expect("valid writes must not poison") {
            SweepOutcome::Swept { tickets } => swept.push(tickets),
            SweepOutcome::Stalled => {
                swept.push(0);
                block_on(drainer.flush()).expect("flush ok");
            }
            SweepOutcome::Idle if drainer.pending() == 0 => return swept,
            SweepOutcome::Idle | SweepOutcome::Fenced { .. } => panic!("Idle with pending tickets"),
        }
    }
    panic!("sweeps did not settle");
}

/// Reads `key` from the drained `Db`.
fn read_back<const KEY_MAX: usize, const VAL_MAX: usize, const CAP: usize, const ARENA: usize>(
    db: &horton::Db<MemDevice<512>, 512, KEY_MAX, VAL_MAX, CAP, ARENA, 2, 4, 64, 0>,
    key: &[u8],
) -> Option<Vec<u8>> {
    let mut buf = [0u8; 64];
    block_on(db.get(key, &mut buf))
        .expect("get ok")
        .map(|n| buf[..n].to_vec())
}

#[test]
fn burst_larger_than_the_memtable_does_not_poison() {
    // Eight valid puts, a memtable of four. The drainer writes part of
    // the burst in each sweep. Before the fix, `BatchTooLarge` poisoned
    // the drainer, and `resume` gave the same error again.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: SmallCapDrainer<'_> = Drainer::new(&ring, db, &durable);
    for i in 0..8u8 {
        publish16(&ring, &put_payload(&[b'k', i], &[b'v', i]));
    }
    // Half of 8 fits the empty memtable. The other 4 stall until a flush.
    assert_eq!(sweep_all(&mut drainer), [4, 0, 4]);
    assert!(!drainer.is_poisoned());
    assert_eq!(durable.load(Ordering::Acquire), 8);
    let db = drainer.into_db();
    for i in 0..8u8 {
        assert_eq!(read_back(&db, &[b'k', i]), Some(vec![b'v', i]));
    }
}

#[test]
fn burst_larger_than_the_arena_does_not_poison() {
    // Eight 29-byte puts, an arena of 64 bytes: two puts fill it.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: SmallArenaDrainer<'_> = Drainer::new(&ring, db, &durable);
    for i in 0..8u8 {
        publish16(&ring, &put_payload(&[b'k', i, b'0'], &[i; 26]));
    }
    let swept = sweep_all(&mut drainer);
    assert_eq!(swept.iter().sum::<usize>(), 8);
    assert!(swept.iter().filter(|&&n| n > 0).count() > 1, "{swept:?}");
    assert!(!drainer.is_poisoned());
    assert_eq!(durable.load(Ordering::Acquire), 8);
    let db = drainer.into_db();
    for i in 0..8u8 {
        assert_eq!(read_back(&db, &[b'k', i, b'0']), Some(vec![i; 26]));
    }
}

#[test]
fn split_burst_keeps_ticket_order() {
    // Puts and a delete of one key, over the memtable size. The split
    // sweeps apply them in ticket order: the last write wins.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: SmallCapDrainer<'_> = Drainer::new(&ring, db, &durable);
    for i in 0..6u8 {
        publish16(&ring, &put_payload(b"k", &[b'v', i]));
    }
    publish16(
        &ring,
        &payload::encode_delete(b"k").expect("delete payload"),
    );
    publish16(&ring, &put_payload(b"k", b"last"));
    assert_eq!(sweep_all(&mut drainer).iter().sum::<usize>(), 8);
    // Eight ops, so eight seqnums: none is lost or used twice.
    assert_eq!(drainer.durable_seqnum(), 8);
    let db = drainer.into_db();
    assert_eq!(read_back(&db, b"k"), Some(b"last".to_vec()));
}

#[test]
fn good_tickets_before_a_bad_ticket_complete() {
    // Issues #48 (item 2) and #52: one oversized key stopped the valid
    // writer in the same sweep.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: ShortKeyDrainer<'_> = Drainer::new(&ring, db, &durable);
    let t0 = publish16(&ring, &put_payload(b"a", b"1"));
    let t1 = publish16(&ring, &put_payload(b"0123456789abcdefghij", b"x"));
    let t2 = publish16(&ring, &put_payload(b"b", b"2"));

    assert_eq!(
        block_on(drainer.sweep()).expect("the good prefix is written"),
        SweepOutcome::Swept { tickets: 1 }
    );
    assert!(is_ticket_durable(&durable, t0));
    assert_eq!(drainer.bad_ticket(), None);

    assert_eq!(
        block_on(drainer.sweep()).expect_err("the bad ticket poisons"),
        horton::Error::KeyTooLarge { len: 20, max: 8 }
    );
    assert!(drainer.is_poisoned());
    assert_eq!(
        drainer.bad_ticket(),
        Some(t1),
        "the host learns which ticket"
    );
    assert_eq!(drainer.pending(), 2);
    assert!(!is_ticket_durable(&durable, t1));
    assert!(!is_ticket_durable(&durable, t2));
}

#[test]
fn bad_payload_at_the_head_names_its_ticket() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let mut bad = [0u8; 32];
    bad[0] = 0xEE;
    let t0 = publish_raw(&ring, &bad);
    publish(&ring, b"k1", b"v1");
    assert_eq!(
        block_on(drainer.sweep()).expect_err("bad payload"),
        horton::Error::BadPayload
    );
    assert_eq!(drainer.bad_ticket(), Some(t0));
    assert_eq!(drainer.pending(), 2);
}

#[test]
fn a_device_error_names_no_bad_ticket() {
    let (ring, durable) = setup::<8>();
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(
        FailFlush::<512>::new(),
        test_config(),
    );
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 8, 8>::new(&ring, db, &durable);
    publish(&ring, b"k0", b"v0");
    assert_eq!(
        block_on(drainer.sweep()).expect_err("flush failure must error"),
        horton::Error::Device(TestError)
    );
    assert_eq!(drainer.bad_ticket(), None);
    drainer.resume();
    assert_eq!(drainer.bad_ticket(), None);
}

#[test]
fn resume_clears_the_bad_ticket_until_the_next_sweep() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let mut bad = [0u8; 32];
    bad[0] = 0xEE;
    let t0 = publish_raw(&ring, &bad);
    assert!(block_on(drainer.sweep()).is_err());
    assert_eq!(drainer.bad_ticket(), Some(t0));
    drainer.resume();
    assert_eq!(drainer.bad_ticket(), None);
    assert!(block_on(drainer.sweep()).is_err());
    assert_eq!(drainer.bad_ticket(), Some(t0));
}

#[test]
fn writer_refuses_what_the_db_cannot_hold() {
    // The writer handle knows the `Db`'s limits. It refuses a bad
    // payload before it claims a ticket, so no other writer stops.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: ShortKeyDrainer<'_> = Drainer::new(&ring, db, &durable);
    let writer = drainer.writer();

    let long_key = put_payload(b"0123456789abcdefghij", b"x");
    let long_val = put_payload(b"k", &[b'v'; 17]);
    let long_end = payload::encode_range_delete(b"a", b"zzzzzzzzz").expect("fits the codec");
    let long_ttl_key = payload::encode_put_ttl(b"0123456789", b"", 7).expect("fits the codec");
    let mut garbage = [0u8; 32];
    garbage[0] = 0xEE;
    for (p, want) in [
        (long_key, horton::Error::KeyTooLarge { len: 20, max: 8 }),
        (long_val, horton::Error::ValueTooLarge { len: 17, max: 16 }),
        (long_end, horton::Error::KeyTooLarge { len: 9, max: 8 }),
        (long_ttl_key, horton::Error::KeyTooLarge { len: 10, max: 8 }),
        (garbage, horton::Error::BadPayload),
    ] {
        assert_eq!(writer.put(&p).map(|put| put.ticket()), Err(want));
    }

    // No ticket was used: the first good put takes ticket 0.
    let good = writer
        .put(&put_payload(b"a", &[b'v'; 16]))
        .expect("fits the Db");
    assert_eq!(good.ticket(), 0);
    // An inverted range is a no-op, not an error, as in `Db::delete_range`.
    let noop = writer
        .put(&payload::encode_range_delete(b"zzzzzzzzz", b"a").expect("fits the codec"))
        .expect("an inverted range is a no-op");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    assert!(is_ticket_durable(&durable, good.ticket()));
    assert!(is_ticket_durable(&durable, noop.ticket()));
}

#[test]
fn writer_check_matches_the_drainer() {
    // `payload::check` and the drainer agree on every payload: what the
    // check accepts, the drainer writes; what it refuses, the drainer
    // refuses with the same error.
    let mut lcg = common::Lcg::new(48);
    let mut passed = 0;
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..4000 {
        let mut p = [0u8; 32];
        p[0] = u8::try_from(lcg.next_bounded(6)).expect("small");
        p[1] = u8::try_from(lcg.next_bounded(24)).expect("small");
        p[2] = u8::try_from(lcg.next_bounded(24)).expect("small");
        for b in &mut p[3..] {
            *b = b'a' + u8::try_from(lcg.next_bounded(3)).expect("small");
        }
        if lcg.next_bounded(4) == 0 {
            // A TTL payload with no expiry.
            p[3..11].fill(0);
        }
        let ring = Ring::<16>::new();
        let durable = AtomicU32::new(0);
        let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
        block_on(db.open()).expect("db open must succeed");
        let mut drainer: ShortKeyDrainer<'_> = Drainer::new(&ring, db, &durable);
        let check = payload::check::<8, 16>(&p);
        publish16(&ring, &p);
        let swept = block_on(drainer.sweep());
        match check {
            Ok(()) => {
                passed += 1;
                assert_eq!(swept, Ok(SweepOutcome::Swept { tickets: 1 }), "{p:?}");
            }
            Err(e) => {
                seen.insert(format!("{e:?}").split([' ', '{']).next().map(str::to_owned));
                assert_eq!(swept, Err(e.widen()), "{p:?}");
            }
        }
    }
    for want in ["BadPayload", "KeyTooLarge", "ValueTooLarge"] {
        assert!(seen.contains(&Some(want.to_owned())), "no {want}: {seen:?}");
    }
    assert!(passed > 400, "the mix must test both sides: {passed}");
}

#[test]
fn plain_put_refuses_a_payload_that_does_not_decode() {
    // `writer::put` does not know the `Db`'s limits, but it refuses a
    // payload that no `Db` can take, before it claims a ticket.
    let (ring, durable) = setup::<8>();
    let mut bad = [0u8; 32];
    bad[0] = 0xEE;
    assert_eq!(
        horton::writer::put(&ring, &durable, &bad).map(|put| put.ticket()),
        Err(horton::Error::BadPayload)
    );
    assert_eq!(ring.try_claim(), Some(0), "no ticket was used");
}

#[test]
fn ttl_payload_at_the_codec_limit_lands() {
    // Issue #48 did not test this: 8 + key + value = 29 fits; 30 does not.
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let edge = payload::encode_put_ttl(&[b'k'; 10], &[b'v'; 11], 100).expect("29 fits");
    assert_eq!(payload::encode_put_ttl(&[b'k'; 10], &[b'v'; 12], 100), None);
    assert_eq!(payload::encode_put_ttl(&[b'k'; 22], b"", 100), None);
    let longest_key = payload::encode_put_ttl(&[b'q'; 21], b"", 100).expect("21-byte key fits");
    publish_raw(&ring, &edge);
    publish_raw(&ring, &longest_key);
    // A hand-made TTL payload at 30 bytes does not decode.
    let mut over = edge;
    over[2] = 12;
    assert_eq!(payload::decode(&over), Err(payload::DecodeError::BadValLen));
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 2 }
    );
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    for (key, val) in [
        (&[b'k'; 10][..], &[b'v'; 11][..]),
        (&[b'q'; 21][..], &[][..]),
    ] {
        let live = block_on(db.get_with_time(key, &mut buf, 99)).expect("get ok");
        assert_eq!(live.map(|n| buf[..n].to_vec()), Some(val.to_vec()));
        assert_eq!(
            block_on(db.get_with_time(key, &mut buf, 100)).expect("get ok"),
            None
        );
    }
}

/// A drainer with a memtable of 4 whose `Db` takes keys of at most 8 bytes.
type SmallCapShortKeyDrainer<'r> =
    Drainer<'r, MemDevice<512>, 512, 8, 16, 4, 1024, 2, 4, 64, 0, 16, 8>;

#[test]
fn bad_ticket_after_a_split_burst() {
    // Six good tickets, one bad, one good. The split writes the six, then
    // the drainer poisons on the bad ticket.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: SmallCapShortKeyDrainer<'_> = Drainer::new(&ring, db, &durable);
    for i in 0..6u8 {
        publish16(&ring, &put_payload(&[b'k', i], b"v"));
    }
    let bad = publish16(&ring, &put_payload(b"0123456789", b"x"));
    publish16(&ring, &put_payload(b"z", b"v"));
    let mut swept = Vec::new();
    let err = loop {
        match block_on(drainer.sweep()) {
            Ok(SweepOutcome::Swept { tickets }) => swept.push(tickets),
            Ok(SweepOutcome::Stalled) => block_on(drainer.flush()).expect("flush ok"),
            Ok(SweepOutcome::Idle | SweepOutcome::Fenced { .. }) => {
                panic!("Idle with pending tickets")
            }
            Err(e) => break e,
        }
        assert!(swept.len() < 8, "no poison: {swept:?}");
    };
    assert_eq!(swept, [3, 3]);
    assert_eq!(err, horton::Error::KeyTooLarge { len: 10, max: 8 });
    assert_eq!(drainer.bad_ticket(), Some(bad));
    assert_eq!(drainer.pending(), 2);
    assert_eq!(durable.load(Ordering::Acquire), 6);
}

#[test]
fn device_error_in_a_split_write_keeps_every_ticket() {
    // The split's first write fails at the device. Nothing is acked, and
    // `resume` then writes all eight tickets in order.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let device = FailFlushNTimes::new(MemDevice::<512>::new(), 1, 1);
    let mut db = horton::Db::<_, 512, 32, 32, 4, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 4, 1024, 2, 4, 64, 0, 16, 8>::new(&ring, db, &durable);
    for i in 0..8u8 {
        publish16(&ring, &put_payload(b"k", &[b'v', i]));
    }
    assert_eq!(
        block_on(drainer.sweep()).expect_err("flush failure must error"),
        horton::Error::Device(TestError)
    );
    assert_eq!(drainer.pending(), 8);
    assert_eq!(drainer.bad_ticket(), None);
    assert_eq!(durable.load(Ordering::Acquire), 0);

    drainer.resume();
    let mut swept = Vec::new();
    while drainer.pending() > 0 {
        match block_on(drainer.sweep()).expect("retry ok") {
            SweepOutcome::Swept { tickets } => swept.push(tickets),
            SweepOutcome::Stalled => block_on(drainer.flush()).expect("flush ok"),
            SweepOutcome::Idle | SweepOutcome::Fenced { .. } => panic!("Idle with pending tickets"),
        }
        assert!(swept.len() < 8, "no progress: {swept:?}");
    }
    assert_eq!(swept, [4, 4]);
    assert_eq!(durable.load(Ordering::Acquire), 8);
    let db = drainer.into_db();
    let mut buf = [0u8; 32];
    let n = block_on(db.get(b"k", &mut buf))
        .expect("get ok")
        .expect("k present");
    assert_eq!(&buf[..n], &[b'v', 7], "the last write wins");
}

#[test]
fn fenced_tickets_alone_in_a_split_prefix_take_no_seqnum() {
    // Four fenced tickets, then eight puts, on a memtable of four. The
    // first half holds no op: it resolves with no `Db::write`.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer: SmallCapDrainer<'_> = Drainer::new(&ring, db, &durable);
    for _ in 0..4 {
        let t = ring.try_claim().expect("ring has space");
        assert_eq!(ring.force_release_slot(t), ForceReleaseOutcome::Released);
    }
    for i in 0..4u8 {
        publish16(&ring, &put_payload(&[b'k', i], b"v"));
    }
    let seq = drainer.durable_seqnum();
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep ok"),
        SweepOutcome::Swept { tickets: 8 },
        "four ops fit the memtable"
    );
    assert_eq!(drainer.durable_seqnum(), seq + 4);
    for i in 4..12u8 {
        publish16(&ring, &put_payload(&[b'k', i], b"v"));
    }
    for _ in 0..4 {
        let t = ring.try_claim().expect("ring has space");
        assert_eq!(ring.force_release_slot(t), ForceReleaseOutcome::Released);
    }
    // Eight puts and four fenced tickets: twelve, over the memtable.
    let swept = sweep_all(&mut drainer);
    assert_eq!(swept.iter().sum::<usize>(), 12);
    assert_eq!(drainer.durable_seqnum(), seq + 12);
    assert_eq!(durable.load(Ordering::Acquire), 20);
}

#[test]
fn writer_on_a_full_ring() {
    // A full ring gives `RingFull`. A bad payload gives its own error
    // first: the check comes before the claim.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::new(MemDevice::<512>::new(), test_config());
    block_on(db.open()).expect("db open must succeed");
    let drainer: ShortKeyDrainer<'_> = Drainer::new(&ring, db, &durable);
    let writer = drainer.writer();
    for i in 0..16u8 {
        writer
            .put(&put_payload(&[b'k', i], b"v"))
            .expect("ring has space");
    }
    assert_eq!(
        writer.put(&put_payload(b"a", b"1")).map(|p| p.ticket()),
        Err(horton::Error::RingFull)
    );
    assert_eq!(
        writer
            .put(&put_payload(b"0123456789", b"x"))
            .map(|p| p.ticket()),
        Err(horton::Error::KeyTooLarge { len: 10, max: 8 })
    );
}

#[test]
fn range_end_over_val_max_is_refused_alike() {
    // With `VAL_MAX < KEY_MAX`, a range end must also fit `VAL_MAX`.
    let ring = Ring::<16>::new();
    let durable = AtomicU32::new(0);
    let mut db = horton::Db::<_, 512, 16, 8, 16, 1024, 2, 4, 64, 0>::new(
        MemDevice::<512>::new(),
        test_config(),
    );
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 16, 8, 16, 1024, 2, 4, 64, 0, 16, 8>::new(&ring, db, &durable);
    let p = payload::encode_range_delete(b"0", b"a123456789").expect("fits the codec");
    let want = horton::Error::ValueTooLarge { len: 10, max: 8 };
    assert_eq!(payload::check::<16, 8>(&p), Err(want));
    assert_eq!(drainer.writer().put(&p).map(|put| put.ticket()), Err(want));
    publish16(&ring, &p);
    assert_eq!(block_on(drainer.sweep()), Err(want));
    assert_eq!(drainer.bad_ticket(), Some(0));
}

#[test]
fn release_snapshot_frees_exactly_one_slot() {
    // Issue #62: a host that snapshots after each sweep must free slots.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let mut snaps = Vec::new();
    for i in 0..8u8 {
        publish(&ring, b"k", &[b'a' + i]);
        block_on(drainer.sweep()).expect("sweep");
        snaps.push(drainer.snapshot().expect("slot free"));
    }
    assert!(snaps.windows(2).all(|w| w[0] < w[1]), "distinct marks");
    assert!(matches!(
        drainer.snapshot(),
        Err(horton::Error::SnapshotLimit)
    ));
    // An unknown watermark does nothing.
    drainer.release_snapshot(u64::MAX);
    assert!(matches!(
        drainer.snapshot(),
        Err(horton::Error::SnapshotLimit)
    ));
    // A release frees one slot, and the others still pin.
    drainer.release_snapshot(snaps[3]);
    drainer.release_snapshot(snaps[3]);
    assert!(drainer.snapshot().is_ok(), "a released slot is free");
    assert!(matches!(
        drainer.snapshot(),
        Err(horton::Error::SnapshotLimit)
    ));
    let mut buf = [0u8; 32];
    let n = block_on(drainer.db().get_at(b"k", &mut buf, snaps[0]))
        .expect("get_at")
        .expect("present");
    assert_eq!(&buf[..n], b"a");
}

#[test]
fn drainer_reads_through_a_snapshot_without_into_db() {
    // Issue #62: read the acknowledged prefix while the drainer lives.
    let ring = Ring::<8>::new();
    let durable = AtomicU32::new(0);
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    publish(&ring, b"k", b"old");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Swept { tickets: 1 }
    );
    let snap = drainer.snapshot().expect("snapshot");
    assert_eq!(snap, drainer.durable_seqnum());
    publish(&ring, b"k", b"new");
    publish(&ring, b"j", b"x");

    // Two tickets are published and not swept: reads see the old state.
    let mut buf = [0u8; 32];
    let n = block_on(drainer.db().get(b"k", &mut buf))
        .expect("get")
        .expect("present");
    assert_eq!(&buf[..n], b"old");
    assert_eq!(drainer.durable_watermark(), 1);

    block_on(drainer.sweep()).expect("sweep");
    let n = block_on(drainer.db().get_at(b"k", &mut buf, snap))
        .expect("get_at")
        .expect("present");
    assert_eq!(&buf[..n], b"old");
    assert_eq!(
        block_on(drainer.db().get_at(b"j", &mut buf, snap)).expect("get_at"),
        None
    );
    let n = block_on(drainer.db().get(b"k", &mut buf))
        .expect("get")
        .expect("present");
    assert_eq!(&buf[..n], b"new");

    // A scan at the watermark sees the same prefix.
    let mut scan = horton::Scan::new(drainer.db());
    block_on(scan.seek(b"", None, snap)).expect("seek");
    let mut keys = Vec::new();
    let (mut kb, mut vb) = ([0u8; 32], [0u8; 32]);
    while let Some((kl, _)) = block_on(scan.next(&mut kb, &mut vb)).expect("next") {
        keys.push(kb[..kl].to_vec());
    }
    assert_eq!(keys, vec![b"k".to_vec()]);

    assert_eq!(drainer.pending(), 0);
    assert_eq!(drainer.durable_watermark(), 3);
}

#[test]
fn poisoned_drainer_still_reads_and_releases() {
    let (ring, durable) = setup::<8>();
    let device = FailFlush::<512>::new();
    let mut db = horton::Db::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0>::new(device, test_config());
    block_on(db.open()).expect("db open must succeed");
    let mut drainer =
        Drainer::<_, 512, 32, 32, 16, 1024, 2, 4, 64, 0, 8, 8>::new(&ring, db, &durable);
    publish(&ring, b"k0", b"v0");
    block_on(drainer.sweep()).expect_err("flush failure must error");
    assert!(drainer.is_poisoned());
    let snap = drainer.snapshot().expect("snapshot while poisoned");
    let mut buf = [0u8; 32];
    assert_eq!(
        block_on(drainer.db().get_at(b"k0", &mut buf, snap)).expect("get_at"),
        None
    );
    drainer.release_snapshot(snap);
    assert!(drainer.is_poisoned());
    assert_eq!(drainer.pending(), 1);
}

#[test]
fn sweep_names_the_fenced_ticket_and_the_host_frees_the_slot() {
    // Issue #64. A writer dies after the claim. `sweep` fences it and
    // names the ticket. The host frees the slot with that ticket.
    let (ring, durable) = setup::<4>();
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(0);
    let dead = ring.try_claim().expect("claim");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Fenced { ticket: dead }
    );
    assert!(is_ticket_durable(&durable, dead));
    // The fenced slot is not free: four dead claims fill the ring.
    let mut dead_tickets = vec![dead];
    for _ in 1..4 {
        dead_tickets.push(ring.try_claim().expect("claim"));
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Fenced {
                ticket: *dead_tickets.last().expect("one")
            }
        );
    }
    assert!(
        ring.try_claim().is_none(),
        "unreleased fences fill the ring"
    );
    // The named tickets free the slots.
    for t in dead_tickets {
        assert_eq!(ring.force_release_slot(t), ForceReleaseOutcome::Released);
    }
    assert!(ring.try_claim().is_some(), "freed slots take claims again");
}

#[test]
fn a_force_released_ticket_in_a_batch_is_swept_not_fenced() {
    // Only a sweep with no published ticket fences. A batch that holds a
    // released dead ticket reports `Swept`.
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 8>(&ring, &durable);
    let t0 = ring.try_claim().expect("claim");
    assert_eq!(ring.force_release_slot(t0), ForceReleaseOutcome::Released);
    publish(&ring, b"k", b"v");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Swept { tickets: 2 }
    );
}

#[test]
fn the_fenced_ticket_is_right_across_the_ticket_wrap() {
    // The ticket in `Fenced` is the plain ticket, below the fence bit.
    let ring = Ring::<4>::new_seeded(0x7FFF_FFFE);
    let durable = AtomicU32::new(0x7FFF_FFFE);
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(0);
    for want in [0x7FFF_FFFE_u32, 0x7FFF_FFFF, 0, 1] {
        let t = ring.try_claim().expect("claim");
        assert_eq!(t, want);
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Fenced { ticket: want }
        );
        assert_eq!(ring.force_release_slot(t), ForceReleaseOutcome::Released);
    }
}

#[test]
fn the_stall_budget_sets_when_the_fence_comes() {
    // A budget of 2: two `Idle` sweeps, then `Fenced`, then `Idle` again.
    let (ring, durable) = setup::<4>();
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(2);
    let t = ring.try_claim().expect("claim");
    for _ in 0..2 {
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Idle
        );
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Fenced { ticket: t }
    );
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Idle
    );
}

/// Issue #74 (ADR-0049): idle sweeps of an empty ring used to spend the
/// stall budget, so a claim after them was fenced on the first sweep. The
/// count now starts at the claim: two `Idle` sweeps after it, then
/// `Fenced`, however long the ring sat idle before.
#[test]
fn idle_sweeps_do_not_spend_the_stall_budget() {
    let (ring, durable) = setup::<4>();
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(2);
    for _ in 0..50 {
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Idle
        );
    }
    let t = ring.try_claim().expect("claim");
    for _ in 0..2 {
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Idle
        );
    }
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Fenced { ticket: t }
    );
}

/// A writer that publishes within the budget after its claim is never
/// fenced, whatever the drainer did while the ring was empty: the
/// guarantee `Writer::put` documents.
#[test]
fn a_claim_published_within_the_budget_is_never_fenced() {
    let (ring, durable) = setup::<8>();
    let mut drainer = make_drainer::<8, 4>(&ring, &durable);
    drainer.set_stall_budget(3);
    // 14 rounds mix idle runs of 0 to 6 sweeps with delays of 0 to 3,
    // within the test memtable.
    for round in 0..14u8 {
        // A run of idle sweeps, a different length each round.
        for _ in 0..(round % 7) {
            assert_eq!(
                block_on(drainer.sweep()).expect("sweep"),
                SweepOutcome::Idle
            );
        }
        let t = ring.try_claim().expect("claim");
        // The writer is descheduled for up to `budget` sweeps.
        for _ in 0..(round % 4) {
            assert_eq!(
                block_on(drainer.sweep()).expect("sweep"),
                SweepOutcome::Idle,
                "round {round}"
            );
        }
        let p = put_payload(&[b'k', round], b"v");
        assert_eq!(
            ring.publish(t, &p),
            horton::ring::PublishOutcome::Published,
            "round {round}"
        );
        assert_eq!(
            block_on(drainer.sweep()).expect("sweep"),
            SweepOutcome::Swept { tickets: 1 },
            "round {round}"
        );
    }
}

#[test]
fn two_dead_tickets_are_each_named_in_turn() {
    // Two claims die together. Each fence comes in its own sweep.
    let (ring, durable) = setup::<4>();
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(1);
    let a = ring.try_claim().expect("claim");
    let b = ring.try_claim().expect("claim");
    let mut named = vec![];
    for _ in 0..8 {
        if let SweepOutcome::Fenced { ticket } = block_on(drainer.sweep()).expect("sweep") {
            named.push(ticket);
        }
    }
    assert_eq!(named, vec![a, b]);
}

#[test]
fn a_slow_writer_frees_its_own_fenced_slot() {
    // The writer was slow, not dead. Its publish sees the fence and frees
    // the slot. The host's `force_release_slot` then finds nothing to do.
    let (ring, durable) = setup::<4>();
    let mut drainer = make_drainer::<4, 4>(&ring, &durable);
    drainer.set_stall_budget(0);
    let t = ring.try_claim().expect("claim");
    assert_eq!(
        block_on(drainer.sweep()).expect("sweep"),
        SweepOutcome::Fenced { ticket: t }
    );
    let p = put_payload(b"k", b"v");
    assert_eq!(ring.publish(t, &p), PublishOutcome::Fenced);
    assert_eq!(ring.force_release_slot(t), ForceReleaseOutcome::Stale);
    assert!(ring.try_claim().is_some());
}
