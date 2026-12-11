//! A manifest commit that reports a device error may still land
//! (ADR-0058, found by `tests/dst.rs`).
//!
//! RED: `Manifest::commit_edit` leaves the manifest in RAM as it was when
//! a write or the device flush fails, and the `Db` went on as if nothing
//! had reached the medium. But the copy being written could hold the
//! whole commit (EIO after the write landed; a NOR program that failed
//! after the last byte). That copy is the newest on the device, and it
//! names the flushed table's slot, which the `Db` still called free. The
//! retried flush wrote its table into that same slot; a power cut part
//! way through left the recovered manifest pointing at a half-overwritten
//! table, and acknowledged writes read back as `CorruptBlock`.
//!
//! GREEN: a failed manifest commit marks the manifest unsure, and the
//! next call that writes anything first commits the manifest in RAM over
//! the copy the failed commit was writing.

mod common;

use core::cell::Cell;
use core::task::{Context, Poll};

use common::{MemDevice, TestDb, block_on, test_config};
use horton::{BlockDevice, Error};

const BLOCK: usize = 4096;
/// `test_config` puts the manifest copies at blocks 0 and 4 and the WAL
/// at 8: every block below this is a manifest block.
const MANIFEST_END: u64 = 8;
/// ... and the table region starts here.
const TABLES_START: u64 = 136;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fault;

/// A device whose next manifest write lands but reports an error, and
/// which can lose power part way through a table write.
struct Dev {
    inner: MemDevice<BLOCK>,
    /// The next manifest block write lands in full and fails.
    fail_manifest: Cell<bool>,
    /// The table-region write with this number (counted from when it was
    /// set) tears, and nothing written after it lands.
    cut_table_write: Cell<Option<usize>>,
    table_writes: usize,
    dead: Cell<bool>,
}

impl Dev {
    fn new() -> Self {
        Self {
            inner: MemDevice::new(),
            fail_manifest: Cell::new(false),
            cut_table_write: Cell::new(None),
            table_writes: 0,
            dead: Cell::new(false),
        }
    }
}

impl BlockDevice for Dev {
    type Error = Fault;
    const BLOCK: usize = BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Fault>> {
        let _ = self.inner.poll_read_block(cx, id, buf);
        Poll::Ready(Ok(()))
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Fault>> {
        if self.dead.get() {
            return Poll::Ready(Ok(()));
        }
        if id < MANIFEST_END && self.fail_manifest.get() {
            self.fail_manifest.set(false);
            let _ = self.inner.poll_write_block(cx, id, buf);
            return Poll::Ready(Err(Fault));
        }
        if id >= TABLES_START
            && let Some(cut) = self.cut_table_write.get()
        {
            self.table_writes += 1;
            if self.table_writes == cut {
                // Power dies half way through this block.
                let mut torn = [0u8; BLOCK];
                torn[..BLOCK / 2].copy_from_slice(&buf[..BLOCK / 2]);
                let _ = self.inner.poll_write_block(cx, id, &torn);
                self.dead.set(true);
                return Poll::Ready(Ok(()));
            }
        }
        let _ = self.inner.poll_write_block(cx, id, buf);
        Poll::Ready(Ok(()))
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Fault>> {
        Poll::Ready(Ok(()))
    }
}

fn read(db: &TestDb<Dev>, key: &[u8]) -> Result<Option<Vec<u8>>, Error<Fault>> {
    let mut buf = [0u8; 64];
    block_on(db.get(key, &mut buf)).map(|n| n.map(|n| buf[..n].to_vec()))
}

/// The failed flush's manifest landed; the retried flush tears the table
/// that manifest names. Every acknowledged write must still read back.
#[test]
fn a_failed_manifest_commit_that_landed_never_names_a_slot_in_use() {
    let mut db = TestDb::new(Dev::new(), test_config());
    block_on(db.open()).unwrap();
    for k in [b"k1", b"k2"] {
        block_on(db.put(k, b"first")).unwrap();
    }
    block_on(db.flush()).unwrap();

    block_on(db.put(b"a", b"in the failed flush")).unwrap();
    block_on(db.put(b"b", b"in the failed flush too")).unwrap();
    db.device().fail_manifest.set(true);
    assert_eq!(block_on(db.flush()), Err(Error::Device(Fault)));
    assert!(
        !db.device().fail_manifest.get(),
        "the flush reached its commit"
    );

    // Acknowledged after the failure, so in the WAL.
    block_on(db.put(b"c", b"after the failure")).unwrap();
    db.device().cut_table_write.set(Some(1));
    let _ = block_on(db.flush());
    assert!(
        db.device().dead.get(),
        "the power died during the retried flush"
    );

    let dev = db.into_device();
    dev.dead.set(false);
    dev.cut_table_write.set(None);
    let mut db = TestDb::new(dev, test_config());
    block_on(db.open()).unwrap();
    db.check_invariants().unwrap();
    for (k, v) in [
        (&b"k1"[..], &b"first"[..]),
        (b"k2", b"first"),
        (b"a", b"in the failed flush"),
        (b"b", b"in the failed flush too"),
        (b"c", b"after the failure"),
    ] {
        assert_eq!(
            read(&db, k),
            Ok(Some(v.to_vec())),
            "key {}",
            String::from_utf8_lossy(k)
        );
    }
}

/// A failed commit that landed is superseded before the next write, so
/// it never outlives the manifest in RAM: a later clean reopen sees
/// exactly what the `Db` saw.
#[test]
fn the_next_write_settles_the_manifest_first() {
    let mut db = TestDb::new(Dev::new(), test_config());
    block_on(db.open()).unwrap();
    block_on(db.put(b"a", b"1")).unwrap();
    db.device().fail_manifest.set(true);
    assert_eq!(block_on(db.flush()), Err(Error::Device(Fault)));
    // A put settles the manifest before its WAL append.
    block_on(db.put(b"b", b"2")).unwrap();
    let dev = db.into_device();
    let mut db = TestDb::new(dev, test_config());
    let report = block_on(db.open()).unwrap();
    // The failed flush's manifest is gone: both writes replay from the
    // WAL, and level 0 holds no table.
    assert_eq!(report.l0_tables, 0);
    assert_eq!(report.recovered_records, 2);
    assert_eq!(read(&db, b"a"), Ok(Some(b"1".to_vec())));
    assert_eq!(read(&db, b"b"), Ok(Some(b"2".to_vec())));
}
