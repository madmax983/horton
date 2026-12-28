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

type BigManifest = horton::Manifest<2, 8, 256>;

/// A 512-byte device that fails its next flush (after the writes have
/// landed) and can lose power after a number of writes.
#[derive(Clone, Default)]
struct Cut512 {
    inner: MemDevice<512>,
    fail_flush: bool,
    /// Writes that still land; after them nothing does.
    left: Option<usize>,
    writes: usize,
}

impl BlockDevice for Cut512 {
    type Error = Fault;
    const BLOCK: usize = 512;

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
        self.writes += 1;
        match self.left {
            Some(0) => return Poll::Ready(Ok(())),
            Some(n) => self.left = Some(n - 1),
            None => {}
        }
        let _ = self.inner.poll_write_block(cx, id, buf);
        Poll::Ready(Ok(()))
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Fault>> {
        if core::mem::take(&mut self.fail_flush) {
            return Poll::Ready(Err(Fault));
        }
        Poll::Ready(Ok(()))
    }
}

fn big_ref(id: u32) -> horton::TableRef<256> {
    let key = |c: u8| horton::KeyBound::from_slice(&[c; 20]).unwrap();
    horton::TableRef {
        id,
        first_block: 100 + u64::from(id) * 8,
        block_count: 4,
        first_key: key(b'a' + u8::try_from(id).unwrap()),
        last_key: key(b'a' + u8::try_from(id).unwrap()),
        max_seq: 10,
        min_seq: 0,
        entry_count: 5,
        rdel_blocks: 0,
        bloom_blocks: 1,
        bloom_k: 0,
        bloom_len: 0,
        node_id: 0,
        seal_wall: 0,
    }
}

/// The settle rewrites the copy the failed commit was writing. Under the
/// failed commit's own sequence number, with a manifest that spans blocks
/// and the same block count, a rewrite torn part way leaves blocks of two
/// manifests that pass as one copy (found in review). Under a fresh
/// number (`recommit_after_failure`), recovery takes a whole manifest at
/// every cut.
#[test]
fn a_same_sequence_rewrite_is_never_mixed_with_the_failed_commit() {
    let stride = BigManifest::max_blocks::<512>();
    let layout = horton::ManifestLayout::pair(0, stride);
    let mut scratch = [0u8; 512];
    let mut dev = Cut512::default();
    let mut m = BigManifest::new();
    for id in 0..8 {
        let mut e = horton::ManifestEdit::new();
        e.add::<Fault>(1, big_ref(id)).unwrap();
        block_on(m.commit_edit(&e, &mut dev, &mut scratch, layout)).unwrap();
    }
    // The failed commit adds a ninth table. Its blocks land; the flush
    // reports an error, so `m` stays as it was.
    let before = dev.writes;
    let mut e = horton::ManifestEdit::new();
    e.add::<Fault>(1, big_ref(8)).unwrap();
    dev.fail_flush = true;
    assert_eq!(
        block_on(m.commit_edit(&e, &mut dev, &mut scratch, layout)),
        Err(Error::Device(Fault))
    );
    let failed_blocks = dev.writes - before;
    let eight: Vec<_> = m.level(1).unwrap().to_vec();
    let mut nine = eight.clone();
    nine.push(big_ref(8));

    // How many blocks the settle's commit writes.
    let mut probe = dev.clone();
    let mut pm = m;
    let before = probe.writes;
    block_on(pm.commit_to(&mut probe, &mut scratch, layout)).unwrap();
    let settle_blocks = probe.writes - before;
    assert!(
        settle_blocks >= 2 && settle_blocks == failed_blocks,
        "the two commits should span the same number of blocks: {failed_blocks} vs {settle_blocks}"
    );

    let recover = |d: &Cut512| {
        let mut d = d.clone();
        d.left = None;
        let mut scratch = [0u8; 512];
        block_on(BigManifest::recover_from(&mut d, &mut scratch, layout)).map(|(r, _)| r)
    };
    let mut mixed = false;
    for cut in 0..=settle_blocks + 1 {
        // As `Db::settle_manifest` does it.
        let mut d = dev.clone();
        d.left = Some(cut);
        let mut sm = m;
        let _ = block_on(sm.recommit_after_failure(&mut d, &mut scratch, layout));
        let r = recover(&d).unwrap_or_else(|e| panic!("cut {cut}: {e:?}"));
        let got = r.level(1).unwrap();
        assert!(
            got == eight.as_slice() || got == nine.as_slice(),
            "cut {cut}: recovery mixed two manifests"
        );

        // A plain retry under the same number: some cut mixes them.
        let mut d = dev.clone();
        d.left = Some(cut);
        let mut sm = m;
        let _ = block_on(sm.commit_to(&mut d, &mut scratch, layout));
        let whole = recover(&d).is_ok_and(|r| {
            let got = r.level(1).unwrap();
            got == eight.as_slice() || got == nine.as_slice()
        });
        mixed |= !whole;
    }
    assert!(mixed, "a same-number retry torn part way should mix");
}

/// A 512-byte device with a cache: a power cut keeps any subset of the
/// writes since the last sync, here those `lands` names by number.
struct Reorder {
    inner: MemDevice<512>,
    lands: u32,
    writes: u32,
}

impl BlockDevice for Reorder {
    type Error = Fault;
    const BLOCK: usize = 512;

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
        if self.lands & (1 << self.writes) != 0 {
            let _ = self.inner.poll_write_block(cx, id, buf);
        }
        self.writes += 1;
        Poll::Ready(Ok(()))
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Fault>> {
        Poll::Ready(Ok(()))
    }
}

/// Two power cuts in a row, each inside a manifest commit, with a reopen
/// between them. RED: the second commit took the number of the first (the
/// newest whole copy's plus one) and went to the same copy, so a block
/// each of the two landed passed as one copy, a manifest never committed:
/// acknowledged writes behind its `wal_head` were gone (DST seed
/// 0xd57011c). GREEN: recovery numbers past every block a torn commit left
/// in the copy the next one overwrites.
#[test]
fn commits_torn_on_both_sides_of_a_reopen_are_never_mixed() {
    let stride = BigManifest::max_blocks::<512>();
    for layout in [
        horton::ManifestLayout::pair(0, stride),
        horton::ManifestLayout::ring(0, 3),
    ] {
        let mut scratch = [0u8; 512];
        let mut whole = Reorder {
            inner: MemDevice::new(),
            lands: u32::MAX,
            writes: 0,
        };
        let mut m = BigManifest::new();
        for id in 0..8 {
            whole.writes = 0;
            let mut e = horton::ManifestEdit::new();
            e.add::<Fault>(1, big_ref(id)).unwrap();
            block_on(m.commit_edit(&e, &mut whole, &mut scratch, layout)).unwrap();
        }
        let base = whole.inner;
        // Reopens `inner`, then commits one more table, of which only the
        // blocks in `lands` reach the medium.
        let mut commit = |inner: &MemDevice<512>, id: u32, lands: u32| {
            let mut dev = Reorder {
                inner: inner.clone(),
                lands,
                writes: 0,
            };
            let (mut m, _) =
                block_on(BigManifest::recover_from(&mut dev, &mut scratch, layout)).unwrap();
            let mut e = horton::ManifestEdit::new();
            e.add::<Fault>(1, big_ref(id)).unwrap();
            block_on(m.commit_edit(&e, &mut dev, &mut scratch, layout)).unwrap();
            (dev.inner, dev.writes)
        };
        let blocks = commit(&base, 8, 0).1;
        assert!((2..5).contains(&blocks), "a copy spans {blocks} blocks");
        let all = (1 << blocks) - 1;
        let old: Vec<u32> = (0..8).collect();
        for first in 0..all {
            let (torn, _) = commit(&base, 8, first);
            for second in 0..=all {
                let (dev, _) = commit(&torn, 9, second);
                // And once more, over what two torn commits left.
                for third in 0..=all {
                    let (dev, _) = commit(&dev, 10, third);
                    let ids = ids_of(dev, layout);
                    let ok = ids.starts_with(&old)
                        && [&[][..], &[9], &[10], &[9, 10]].contains(&&ids[8..]);
                    assert!(ok, "landed {first:b}, {second:b}, {third:b}: {ids:?}");
                }
            }
        }
    }
}

/// The tables of the manifest recovery finds on `dev`.
fn ids_of(dev: MemDevice<512>, layout: horton::ManifestLayout) -> Vec<u32> {
    let mut dev = Reorder {
        inner: dev,
        lands: 0,
        writes: 0,
    };
    let mut scratch = [0u8; 512];
    let (m, _) = block_on(BigManifest::recover_from(&mut dev, &mut scratch, layout)).unwrap();
    m.level(1).unwrap().iter().map(|t| t.id).collect()
}
