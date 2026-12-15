//! One read that comes back wrong while `Db::open` recovers never loses an
//! acknowledged write (issue #112, ADR-0061; found by `tests/dst.rs`).
//!
//! RED: recovery could not tell a block that read wrong once (a bit
//! flipped on the bus) from a torn block. It took a WAL block that failed
//! its check for the torn tail and stopped there, and took a manifest copy
//! that failed its check for a torn commit and fell back to the older
//! copy. `open` returned `Ok`, and acknowledged writes read back as older
//! values or as missing.
//!
//! GREEN: recovery reads a block that fails its check again, up to
//! `RECOVERY_READS` times, before it believes it. A torn block fails
//! every read; a glitch does not repeat.

mod common;

use core::cell::Cell;
use core::task::{Context, Poll};

use common::{MemDevice, block_on};
use horton::{BlockDevice, WriteBatch};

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
    pub type Db = SmallDb;
}

const BLOCK: usize = 512;

/// Every key and the value it must read back as.
type Model = Vec<(Vec<u8>, Vec<u8>)>;

/// A device that flips one bit in what one read returns: the read with
/// number `flip_read` (counted from 0), at byte `offset`. The medium is
/// never changed.
#[derive(Debug)]
struct Glitch {
    inner: MemDevice<BLOCK>,
    reads: Cell<usize>,
    flip: Option<(usize, usize)>,
}

impl Glitch {
    const fn new(inner: MemDevice<BLOCK>, flip: Option<(usize, usize)>) -> Self {
        Self {
            inner,
            reads: Cell::new(0),
            flip,
        }
    }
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
        let _ = self.inner.poll_read_block(cx, id, buf);
        let n = self.reads.get();
        self.reads.set(n + 1);
        if let Some((at, offset)) = self.flip
            && at == n
        {
            buf[offset] ^= 0x10;
        }
        Poll::Ready(Ok(()))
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

const fn config() -> horton::Config {
    horton::Config::whole_device(2 * SmallDb::<Glitch>::MIN_DEVICE_BLOCKS)
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

fn val(i: usize, round: usize) -> Vec<u8> {
    format!("{:-<40}", format!("value {i} of round {round}")).into_bytes()
}

/// A store with two flushed tables (so both manifest copies hold a
/// commit), then acknowledged writes only in the WAL: single puts, a
/// batch that spans blocks (ADR-0029), and more puts. Returns the device
/// and what every key must read back as.
fn build() -> (MemDevice<BLOCK>, Model) {
    let mut db = Box::new(SmallDb::new(Glitch::new(MemDevice::new(), None), config()));
    block_on(db.open()).expect("open");
    let mut model = std::collections::BTreeMap::new();
    let put = |db: &mut SmallDb<Glitch>,
               model: &mut std::collections::BTreeMap<_, _>,
               i: usize,
               round: usize| {
        block_on(db.put(&key(i), &val(i, round))).expect("put");
        model.insert(key(i), val(i, round));
    };
    for round in 0..2 {
        for i in 0..12 {
            put(&mut db, &mut model, i, round);
        }
        block_on(db.flush()).expect("flush");
    }
    for i in 0..4 {
        put(&mut db, &mut model, i, 2);
    }
    let mut batch = Box::new(WriteBatch::<16, 48, 10>::new());
    for i in 4..12 {
        batch.put(&key(i), &val(i, 3)).expect("batch put");
    }
    block_on(db.write(&batch)).expect("batch write");
    for i in 4..12 {
        model.insert(key(i), val(i, 3));
    }
    for i in 12..15 {
        put(&mut db, &mut model, i, 4);
    }
    (db.into_device().inner, model.into_iter().collect())
}

/// Opens `device` with the given glitch; returns how many reads the open
/// made and the open's `max_seq`, after checking every key.
fn open_and_check(
    device: &MemDevice<BLOCK>,
    flip: Option<(usize, usize)>,
    model: &Model,
) -> (usize, u64) {
    let mut db = Box::new(SmallDb::new(Glitch::new(device.clone(), flip), config()));
    let report = block_on(db.open())
        .unwrap_or_else(|e| panic!("open with a flip at {flip:?} failed: {e:?}"));
    let reads = db.device().reads.get();
    for (k, v) in model {
        let mut buf = [0u8; 48];
        let got = block_on(db.get(k, &mut buf))
            .unwrap_or_else(|e| panic!("flip at {flip:?}: get {k:?}: {e:?}"))
            .map(|n| buf[..n].to_vec());
        assert_eq!(
            got.as_deref(),
            Some(v.as_slice()),
            "flip at {flip:?}: key {:?} lost or stale",
            String::from_utf8_lossy(k)
        );
    }
    (reads, report.max_seq)
}

/// Every read `open` makes, flipped in turn at several offsets (record
/// header, record body, middle and end of the block): every acknowledged
/// write still reads back, and the open recovers the same sequence.
#[test]
fn one_flipped_read_during_open_never_loses_an_acked_write() {
    let (device, model) = build();
    let (reads, max_seq) = open_and_check(&device, None, &model);
    assert!(reads > 4, "the open read the manifest and the WAL");
    for n in 0..reads {
        for offset in [0, 3, 20, 70, BLOCK / 2, BLOCK - 1] {
            let (_, seq) = open_and_check(&device, Some((n, offset)), &model);
            assert_eq!(seq, max_seq, "flip at read {n}, byte {offset}");
        }
    }
}

/// A WAL block that really is torn still ends the log, and a glitch on
/// any read of it (or of anything else) changes nothing: recovery keeps
/// the longest intact prefix any read of the torn block showed, so a
/// glitch on its last read cannot drop the records before the tear
/// (review finding on this PR).
#[test]
fn a_torn_wal_block_still_ends_the_log() {
    let (mut device, model) = build();
    // The last live WAL block: the highest WAL-region block holding data.
    let cfg = SmallDb::new(Glitch::new(MemDevice::new(), None), config()).config();
    assert!(cfg.wal_end > cfg.wal_start, "the layout is resolved");
    let last = (cfg.wal_start..cfg.wal_end)
        .rev()
        .find(|&b| {
            device
                .blocks()
                .get(usize::try_from(b).expect("small"))
                .is_some_and(|d| d.iter().any(|&x| x != 0))
        })
        .expect("the WAL holds records");
    // Tear it: its second half becomes garbage, its records before that
    // stay intact.
    let block = &mut device.blocks_mut()[usize::try_from(last).expect("small")];
    assert!(
        block[..BLOCK / 2].iter().any(|&x| x != 0),
        "a record before the tear"
    );
    for b in &mut block[BLOCK / 2..] {
        *b = 0xA5;
    }
    // Clean: the torn tail is a crash boundary, and every acknowledged
    // write survives (none was past the tear).
    let (reads, max_seq) = open_and_check(&device, None, &model);
    // One glitch on any read, the torn block's re-reads included, changes
    // nothing.
    for n in 0..reads + 2 {
        for offset in [0, 3, 20, 70, BLOCK / 2, BLOCK - 1] {
            let (_, seq) = open_and_check(&device, Some((n, offset)), &model);
            assert_eq!(seq, max_seq, "flip at read {n}, byte {offset}");
        }
    }
}
