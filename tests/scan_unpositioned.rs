//! A scan that no seek has positioned refuses to step (issue #132,
//! ADR-0074). `Ok(None)` means the range is exhausted and nothing else,
//! so a forgotten, failed or dropped seek cannot pass for an empty store.

mod common;

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::cell::Cell;

use common::{MemDevice, TestDb, block_on, test_config};
use horton::diff::Diff;
use horton::fingerprint::fingerprint;
use horton::{BlockDevice, Error, RevScan, Scan};

type ScanOver<'d, D> = Scan<'d, D, 4096, 256, 1024, 64, 4096, 7, 4, 1024, 8>;
type RevScanOver<'d, D> = RevScan<'d, D, 4096, 256, 1024, 64, 4096, 7, 4, 1024, 8>;

/// What the device does with a read.
#[derive(Clone, Copy, PartialEq)]
enum Reads {
    Good,
    Fail,
    /// Never completes: the caller gives up and drops the future.
    Hang,
}

struct Dev {
    inner: MemDevice<4096>,
    reads: Cell<Reads>,
}

impl BlockDevice for Dev {
    type Error = &'static str;
    const BLOCK: usize = 4096;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        match self.reads.get() {
            Reads::Good => self
                .inner
                .poll_read_block(cx, id, buf)
                .map(|r| r.map_err(|e| match e {})),
            Reads::Fail => Poll::Ready(Err("read failed")),
            Reads::Hang => Poll::Pending,
        }
    }
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.inner
            .poll_write_block(cx, id, buf)
            .map(|r| r.map_err(|e| match e {}))
    }
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_flush(cx).map(|r| r.map_err(|e| match e {}))
    }
}

fn closed() -> TestDb<Dev> {
    TestDb::new(
        Dev {
            inner: MemDevice::new(),
            reads: Cell::new(Reads::Good),
        },
        test_config(),
    )
}

/// `a` in a table, `b` in the memtable. The reopen empties the cache, so
/// a seek that needs the table reads the device.
fn store() -> TestDb<Dev> {
    let mut db = closed();
    block_on(db.open()).unwrap();
    block_on(db.put(b"a", b"table")).unwrap();
    block_on(db.flush()).unwrap();
    block_on(db.put(b"b", b"memtable")).unwrap();
    db
}

/// Polls `f` once, then drops it.
fn poll_once<F: Future>(f: F) -> Poll<F::Output> {
    pin!(f).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_step_before_any_seek_is_an_error() {
    let db = store();
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);

    let mut scan = Box::new(ScanOver::new(&db));
    for _ in 0..2 {
        assert_eq!(
            block_on(scan.next(&mut k, &mut v)),
            Err(Error::NotPositioned)
        );
    }
    // The refusal changes nothing: a seek then scans the whole store.
    block_on(scan.seek(b"", None, u64::MAX)).unwrap();
    assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(Some((1, 5))));
    assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(Some((1, 8))));
    // Exhausted, however often it is asked.
    for _ in 0..2 {
        assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(None));
    }

    let mut rev = Box::new(RevScanOver::new(&db));
    for _ in 0..2 {
        assert_eq!(
            block_on(rev.prev(&mut k, &mut v)),
            Err(Error::NotPositioned)
        );
    }
    block_on(rev.seek_prev(b"", None, u64::MAX)).unwrap();
    assert_eq!(block_on(rev.prev(&mut k, &mut v)), Ok(Some((1, 8))));
    assert_eq!(block_on(rev.prev(&mut k, &mut v)), Ok(Some((1, 5))));
    for _ in 0..2 {
        assert_eq!(block_on(rev.prev(&mut k, &mut v)), Ok(None));
    }
}

/// An empty store and an empty range are still `Ok(None)`.
#[test]
fn a_positioned_scan_of_nothing_is_not_an_error() {
    let mut db = closed();
    block_on(db.open()).unwrap();
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    let mut scan = Box::new(ScanOver::new(&db));
    block_on(scan.seek(b"", None, u64::MAX)).unwrap();
    assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(None));
    block_on(scan.seek(b"z", Some(b"a"), u64::MAX)).unwrap();
    assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(None));
    let mut rev = Box::new(RevScanOver::new(&db));
    block_on(rev.seek_prev(b"", None, u64::MAX)).unwrap();
    assert_eq!(block_on(rev.prev(&mut k, &mut v)), Ok(None));
}

/// Over a `Db` that was never opened the first thing to fix is `open`.
#[test]
fn a_step_over_a_closed_db_is_not_open() {
    let db = closed();
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    let mut scan = Box::new(ScanOver::new(&db));
    assert_eq!(block_on(scan.next(&mut k, &mut v)), Err(Error::NotOpen));
    let mut rev = Box::new(RevScanOver::new(&db));
    assert_eq!(block_on(rev.prev(&mut k, &mut v)), Err(Error::NotOpen));
}

/// A seek that did not finish leaves the scan unpositioned, whether it
/// failed on the device, was dropped half-way, or refused its bounds,
/// and whatever an earlier seek had positioned. The memtable's `b` alone
/// would be a scan with `a` missing.
#[test]
fn a_step_after_an_unfinished_seek_is_an_error() {
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    let long = [b'x'; 257];
    for reads in [Reads::Fail, Reads::Hang] {
        for positioned_before in [false, true] {
            let mut db = store();
            // Empty the block cache.
            block_on(db.open()).unwrap();
            let mut scan = Box::new(ScanOver::new(&db));
            let mut rev = Box::new(RevScanOver::new(&db));
            if positioned_before {
                // Ranges that hold no table: the cache stays empty.
                block_on(scan.seek(b"b", None, u64::MAX)).unwrap();
                block_on(rev.seek_prev(b"", Some(b"a"), u64::MAX)).unwrap();
            }
            db.device().reads.set(reads);
            let finished = |p: Poll<Result<(), Error<&'static str>>>| match p {
                Poll::Ready(r) => assert_eq!(r, Err(Error::Device("read failed"))),
                Poll::Pending => assert!(reads == Reads::Hang),
            };
            finished(poll_once(scan.seek(b"a", None, u64::MAX)));
            finished(poll_once(rev.seek_prev(b"", None, u64::MAX)));
            db.device().reads.set(Reads::Good);
            assert_eq!(
                block_on(scan.next(&mut k, &mut v)),
                Err(Error::NotPositioned)
            );
            assert_eq!(
                block_on(rev.prev(&mut k, &mut v)),
                Err(Error::NotPositioned)
            );
            // A seek that finishes puts it right.
            block_on(scan.seek(b"a", None, u64::MAX)).unwrap();
            assert_eq!(block_on(scan.next(&mut k, &mut v)), Ok(Some((1, 5))));
            block_on(rev.seek_prev(b"a", None, u64::MAX)).unwrap();
            assert_eq!(block_on(rev.prev(&mut k, &mut v)), Ok(Some((1, 5))));
            // Refused bounds do not leave the old range in place.
            assert!(block_on(scan.seek(&long, None, u64::MAX)).is_err());
            assert_eq!(
                block_on(scan.next(&mut k, &mut v)),
                Err(Error::NotPositioned)
            );
            assert!(block_on(rev.seek_prev(&long, None, u64::MAX)).is_err());
            assert_eq!(
                block_on(rev.prev(&mut k, &mut v)),
                Err(Error::NotPositioned)
            );
        }
    }
}

/// The library's own readers of a scan pass the error on: an unseeked
/// replica must not fingerprint as empty, nor diff as "delete it all".
#[test]
fn fingerprint_and_diff_refuse_an_unpositioned_scan() {
    let db = store();
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    let mut scan = Box::new(ScanOver::new(&db));
    assert!(matches!(
        block_on(fingerprint(&mut scan, &mut k, &mut v)),
        Err(Error::NotPositioned)
    ));

    let mut left = Box::new(ScanOver::new(&db));
    let mut right = Box::new(ScanOver::new(&db));
    block_on(right.seek(b"", None, u64::MAX)).unwrap();
    let (mut rk, mut rv) = ([0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(&mut *left, &mut *right, &mut k, &mut v, &mut rk, &mut rv);
    assert!(matches!(block_on(diff.next()), Err(Error::NotPositioned)));
}
