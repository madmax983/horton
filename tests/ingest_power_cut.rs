//! A power cut in the middle of `ingest_table`, on a device with a
//! volatile write cache (issue #180).
//!
//! Such a device may land its cached writes in any order, so the copied
//! table must be synced before the manifest that names it is written.
//! Without that, a cut could leave a manifest naming blocks that never
//! landed, and a retry took the table for attached already.

mod common;

use core::task::{Context, Poll};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use common::{TestDb, block_on, test_config};
use horton::{BlockDevice, Compaction, SealedTable};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Off;

#[derive(Default, Clone)]
struct Disk {
    stable: BTreeMap<u64, Vec<u8>>,
    /// Writes since the last `poll_flush`, in order.
    cache: Vec<(u64, Vec<u8>)>,
    /// The power dies at this call from now (writes and flushes count).
    cut_in: Option<u32>,
    off: bool,
}

impl Disk {
    /// Counts a call down. At the cut, only the newest cached write lands.
    fn powered(&mut self) -> bool {
        if self.cut_in == Some(0) {
            self.stable.extend(self.cache.pop());
            self.off = true;
        }
        self.cut_in = self.cut_in.and_then(|n| n.checked_sub(1));
        !self.off
    }
}

#[derive(Default)]
struct CachedDevice(Rc<RefCell<Disk>>);

impl BlockDevice for CachedDevice {
    type Error = Off;
    const BLOCK: usize = 4096;

    fn poll_read_block(
        &self,
        _: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Off>> {
        let d = self.0.borrow();
        if d.off {
            return Poll::Ready(Err(Off));
        }
        let cached = d.cache.iter().rev().find(|w| w.0 == id).map(|w| &w.1);
        match cached.or_else(|| d.stable.get(&id)) {
            Some(b) => buf.copy_from_slice(b),
            None => buf.fill(0),
        }
        Poll::Ready(Ok(()))
    }

    fn poll_write_block(
        &mut self,
        _: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Off>> {
        let mut d = self.0.borrow_mut();
        if !d.powered() {
            return Poll::Ready(Err(Off));
        }
        d.cache.push((id, buf.to_vec()));
        Poll::Ready(Ok(()))
    }

    fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Off>> {
        let mut d = self.0.borrow_mut();
        if !d.powered() {
            return Poll::Ready(Err(Off));
        }
        let cache = std::mem::take(&mut d.cache);
        d.stable.extend(cache);
        Poll::Ready(Ok(()))
    }
}

type Db = TestDb<CachedDevice>;

fn open(disk: &Rc<RefCell<Disk>>) -> Box<Db> {
    let mut db = Box::new(Db::new(CachedDevice(Rc::clone(disk)), test_config()));
    block_on(db.open()).expect("open");
    db
}

fn get(db: &Db) -> Option<Vec<u8>> {
    let mut buf = [0u8; 1024];
    block_on(db.get(b"k", &mut buf))
        .expect("get")
        .map(|n| buf[..n].to_vec())
}

fn compact(db: &mut Db) {
    let mut scratch = Box::new(Compaction::<4096, 256, 1024, 1024>::new());
    while db.compaction_pending() {
        block_on(db.compact_step(&mut scratch)).expect("compact");
    }
}

/// Flushes one version of `k` and returns its table and first block.
fn seal(src: &mut Db, val: &[u8]) -> (SealedTable<256>, u64) {
    compact(src);
    block_on(src.put(b"k", val)).expect("put");
    block_on(src.flush()).expect("flush");
    let newest = src.tables(0).and_then(<[_]>::last).expect("a table").id;
    let plan = src.archive_plan(0, newest).expect("plan");
    (plan.sealed(), plan.table.first_block)
}

/// Cuts the power at every write and sync of an ingest. After each, the
/// store reads as before or as after it, and delivering the table again
/// leaves the new value. Enough rounds to reuse every table slot: there a
/// lost block reads as an older table's, whose checksum is good.
#[test]
fn a_power_cut_during_an_ingest_never_attaches_a_table_that_did_not_land() {
    let mut src = open(&Rc::default());
    let disk = Rc::new(RefCell::new(Disk::default()));
    let mut old = None;
    for round in 0..40 {
        let new = format!("v{round:02}").into_bytes();
        let (sealed, base) = seal(&mut src, &new);
        compact(&mut open(&disk));
        let mut cuts = 0;
        loop {
            let copy = Rc::new(RefCell::new(disk.borrow().clone()));
            let mut db = open(&copy);
            copy.borrow_mut().cut_in = Some(cuts);
            let done = block_on(db.ingest_table(&sealed, src.device(), base));
            if !copy.borrow().off {
                assert!(done.expect("ingest").attached);
                break;
            }
            assert!(done.is_err(), "round {round} cut {cuts}");
            copy.borrow_mut().cache.clear();
            copy.borrow_mut().cut_in = None;
            copy.borrow_mut().off = false;

            let mut db = open(&copy);
            let got = get(&db);
            assert!(
                got == old || got.as_ref() == Some(&new),
                "round {round} cut {cuts}"
            );
            block_on(db.ingest_table(&sealed, src.device(), base)).expect("redeliver");
            assert_eq!(get(&db).as_ref(), Some(&new), "round {round} cut {cuts}");
            compact(&mut db);
            assert_eq!(get(&db).as_ref(), Some(&new), "round {round} cut {cuts}");
            cuts += 1;
        }
        assert!(cuts >= 4, "the cuts missed the ingest");
        let mut db = open(&disk);
        block_on(db.ingest_table(&sealed, src.device(), base)).expect("ingest");
        old = Some(new);
    }
}
