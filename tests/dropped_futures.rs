//! Issue #142: a `Db` future dropped at a device wait (a timeout, the
//! losing arm of a `select`), then ordinary work on the same handle.
//! These are the calls the session behind issue #141 did not cover (the
//! ones it did are in `tests/dropped_call.rs`):
//! `put_with_ttl`, `delete_range`, `open`, `ingest_table`,
//! `archive_commit`, `stamp_table`, `merge_detached`, `Scan` and
//! `RevScan`. The drainer's `sweep` is in `tests/drainer_dropped.rs`.
//!
//! Each tour drops one call at every wait it has: every read, write and
//! flush, with the transfer done or not. A read that is cut short leaves
//! junk in the caller's buffer, as a cancelled DMA does. The host then
//! carries on in one of several ways ([`After`]), power cuts included.
//!
//! Oracles: a write that returned `Ok` reads back, live and after every
//! reopen; the dropped call happened whole or not at all; running it
//! again finishes it; the store opens and `check_invariants` holds.

mod common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use common::{Lcg, MemDevice, TestDb, block_on, noop_waker, test_config};
use horton::{BlockDevice, Compaction, Detached, Error, Manifest, RevScan, Scan, SealedTable};

const BLOCK: usize = 4096;

type Db = TestDb<Disk>;
type Scratch = Compaction<4096, 256, 1024, 1024>;
type TestManifest = Manifest<7, 4, 256>;

/// What every handle to one storage shares.
struct Shared {
    mem: RefCell<MemDevice<BLOCK>>,
    /// Transfers until the one that waits, and whether that one is done
    /// before it does.
    wait: Cell<Option<(usize, bool)>>,
    /// Block writes that still land; the rest are lost to a power cut.
    power: Cell<usize>,
}

/// A handle to a RAM device on which one chosen transfer waits.
#[derive(Clone)]
struct Disk(Rc<Shared>);

impl Disk {
    fn new() -> Self {
        Self(Rc::new(Shared {
            mem: RefCell::new(MemDevice::new()),
            wait: Cell::new(None),
            power: Cell::new(usize::MAX),
        }))
    }

    /// Whether the transfer being started waits, and if so whether it is
    /// done all the same.
    fn waits(&self) -> Option<bool> {
        match self.0.wait.take() {
            Some((0, done)) => return Some(done),
            Some((n, done)) => self.0.wait.set(Some((n - 1, done))),
            None => {}
        }
        None
    }
}

impl BlockDevice for Disk {
    type Error = core::convert::Infallible;
    const BLOCK: usize = BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        let waits = self.waits();
        if waits == Some(false) {
            let half = buf.len() / 2;
            buf[..half].fill(0xA5);
            return Poll::Pending;
        }
        let r = self.0.mem.borrow().poll_read_block(cx, id, buf);
        if waits.is_some() { Poll::Pending } else { r }
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        let waits = self.waits();
        if waits != Some(false) && self.0.power.get() > 0 {
            self.0.power.set(self.0.power.get() - 1);
            let _ = self.0.mem.borrow_mut().poll_write_block(cx, id, buf);
        }
        if waits.is_some() {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.waits().is_some() {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

/// Polls once, then drops the future.
fn poll_then_drop<F: Future>(f: F) -> Option<F::Output> {
    let waker = noop_waker();
    match pin!(f).poll(&mut Context::from_waker(&waker)) {
        Poll::Ready(v) => Some(v),
        Poll::Pending => None,
    }
}

type Value = Option<Vec<u8>>;

/// A store, and every value each key may read as.
struct World {
    db: Box<Db>,
    disk: Disk,
    model: BTreeMap<Vec<u8>, BTreeSet<Value>>,
    scratch: Box<Scratch>,
}

fn open_on(disk: &Disk) -> Box<Db> {
    let mut db = Box::new(Db::new(disk.clone(), test_config()));
    block_on(db.open()).expect("open");
    db
}

impl World {
    fn new() -> Self {
        let disk = Disk::new();
        Self {
            db: open_on(&disk),
            disk,
            model: BTreeMap::new(),
            scratch: Box::new(Scratch::new()),
        }
    }

    fn put(&mut self, key: &[u8], val: &[u8]) {
        block_on(self.db.put(key, val)).expect("put");
        self.model
            .insert(key.to_vec(), BTreeSet::from([Some(val.to_vec())]));
    }

    /// `key` may also read as `val` from here on.
    fn maybe(&mut self, key: &[u8], val: Option<&[u8]>) {
        self.model
            .entry(key.to_vec())
            .or_insert_with(|| BTreeSet::from([None]))
            .insert(val.map(<[u8]>::to_vec));
    }

    /// `key` reads as `val` and nothing else.
    fn exactly(&mut self, key: &[u8], val: Option<&[u8]>) {
        self.model
            .insert(key.to_vec(), BTreeSet::from([val.map(<[u8]>::to_vec)]));
    }

    fn check(&self, at: &str) {
        let mut buf = [0u8; 1024];
        for (k, may) in &self.model {
            let got = block_on(self.db.get(k, &mut buf))
                .unwrap_or_else(|e| panic!("{at}: get {}: {e:?}", k.escape_ascii()))
                .map(|n| buf[..n].to_vec());
            assert!(
                may.contains(&got),
                "{at}: {} reads {:?}, not one of {} allowed values",
                k.escape_ascii(),
                got.map(|v| String::from_utf8_lossy(&v[..v.len().min(12)]).into_owned()),
                may.len(),
            );
        }
        self.db
            .check_invariants()
            .unwrap_or_else(|e| panic!("{at}: {e}"));
    }

    fn reopen(&mut self, at: &str) {
        self.disk.0.power.set(usize::MAX);
        let mut db = Box::new(Db::new(self.disk.clone(), test_config()));
        block_on(db.open()).unwrap_or_else(|e| panic!("{at}: open: {e:?}"));
        self.db = db;
    }

    /// A flush, compacting first where it asks for that.
    fn flush(&mut self) {
        for _ in 0..8 {
            match block_on(self.db.flush()) {
                Ok(()) => return,
                Err(Error::NeedsCompaction) => self.drain(),
                Err(e) => panic!("flush: {e:?}"),
            }
        }
        panic!("no room after 8 compactions");
    }

    fn drain(&mut self) {
        for _ in 0..10_000 {
            if !self.db.compaction_pending() {
                return;
            }
            block_on(self.db.compact_step(&mut self.scratch)).expect("compact_step");
        }
        panic!("compaction never ends");
    }
}

/// How the host carries on after the drop.
#[derive(Debug, Clone, Copy)]
enum After {
    /// Reopens at once: the control, issue #141's workaround.
    Reopen,
    /// Runs the dropped call again to its end.
    Retry,
    /// Writes one key of its own and one the call may have touched.
    Write,
    /// Writes, flushes and compacts until nothing is left to do.
    Work,
    /// Writes, then loses power after this many writes of a flush.
    Cut(usize),
}

/// The ways on, power cuts at each of a flush's first writes included.
fn ways() -> impl Iterator<Item = After> {
    [After::Reopen, After::Retry, After::Write, After::Work]
        .into_iter()
        .chain((0..8).map(After::Cut))
}

/// Drops `call` at every wait it has, and carries on in every way.
///
/// `call` runs to its end when nothing waits, and tells the model what
/// is then true; on a drop, `perhaps` tells it what may be. Returns the
/// number of waits.
fn tour(
    name: &str,
    setup: impl Fn() -> World,
    mut call: impl FnMut(&mut World) -> Option<()>,
    perhaps: impl Fn(&mut World),
) -> usize {
    let mut waits = 0;
    for n in 0.. {
        let mut any = false;
        for done in [false, true] {
            for after in ways() {
                let at = format!("{name}: wait {n}, transfer done {done}, then {after:?}");
                let mut w = setup();
                w.disk.0.wait.set(Some((n, done)));
                let finished = call(&mut w).is_some();
                let unused = w.disk.0.wait.take().is_some();
                assert_eq!(finished, unused, "{at}: a wait went unnoticed");
                if finished {
                    w.check(&at);
                    continue;
                }
                any = true;
                perhaps(&mut w);
                carry_on(&mut w, after, &mut call, &at);
            }
        }
        if !any {
            break;
        }
        waits = n + 1;
    }
    waits
}

fn carry_on(
    w: &mut World,
    after: After,
    call: &mut impl FnMut(&mut World) -> Option<()>,
    at: &str,
) {
    match after {
        After::Reopen => {}
        After::Retry => {
            call(w).expect("nothing waits now");
            w.check(at);
        }
        After::Write | After::Work | After::Cut(_) => {
            if !w.db.is_open() {
                call(w).expect("nothing waits now");
            }
            w.put(b"zz-own", b"acked");
            w.put(b"m", b"acked");
            w.check(at);
            if let After::Cut(k) = after {
                w.disk.0.power.set(k);
                w.flush();
            }
            if matches!(after, After::Work) {
                w.flush();
                w.drain();
                w.check(at);
            }
        }
    }
    w.reopen(at);
    w.check(&format!("{at}, reopened"));
    // What recovery left is a store that still works.
    w.put(b"zz-last", b"acked");
    w.flush();
    w.drain();
    w.reopen(at);
    w.check(&format!("{at}, reopened twice"));
}

/// Four keys in a table, two more in the memtable. `m` is in both.
fn small() -> World {
    let mut w = World::new();
    for k in [b"a", b"g", b"m", b"t"] {
        w.put(k, &[k[0]; 700]);
    }
    block_on(w.db.flush()).unwrap();
    w.put(b"m", b"newer");
    w.put(b"p", b"fresh");
    w
}

#[test]
fn put_with_ttl_dropped_at_every_wait() {
    // The expiry is never reached: reads here have no clock.
    let waits = tour(
        "put_with_ttl",
        small,
        |w| {
            poll_then_drop(w.db.put_with_ttl(b"m", b"ttl", 1_000))?.expect("put_with_ttl");
            w.exactly(b"m", Some(b"ttl"));
            Some(())
        },
        |w| w.maybe(b"m", Some(b"ttl")),
    );
    assert!(waits >= 2, "a block write and a flush, not {waits}");
}

#[test]
fn delete_range_dropped_at_every_wait() {
    let waits = tour(
        "delete_range",
        small,
        |w| {
            poll_then_drop(w.db.delete_range(b"g", b"q"))?.expect("delete_range");
            for k in [b"g", b"m", b"p"] {
                w.exactly(k, None);
            }
            Some(())
        },
        |w| {
            for k in [b"g", b"m", b"p"] {
                w.maybe(k, None);
            }
        },
    );
    assert!(waits >= 2, "a block write and a flush, not {waits}");
}

#[test]
fn open_dropped_at_every_wait() {
    let waits = tour(
        "open",
        || {
            let mut w = small();
            w.db = Box::new(Db::new(w.disk.clone(), test_config()));
            w
        },
        |w| {
            poll_then_drop(w.db.open())?.expect("open");
            Some(())
        },
        |w| assert!(!w.db.is_open(), "half open"),
    );
    assert!(waits >= 4, "manifest and WAL reads, not {waits}");
}

/// A sealed table of another store: `m` and `n`, newer than any here.
fn foreign() -> (Disk, SealedTable<256>, u64) {
    let mut src = World::new();
    for _ in 0..20 {
        src.put(b"m", b"filler");
    }
    src.put(b"m", b"shipped");
    src.put(b"n", &[b'n'; 1000]);
    block_on(src.db.flush()).unwrap();
    let t = src.db.tables(0).unwrap()[0];
    let sealed = src.db.archive_plan(0, t.id).unwrap().sealed();
    (src.disk, sealed, t.first_block)
}

#[test]
fn ingest_table_dropped_at_every_wait() {
    let (remote, sealed, base) = foreign();
    let waits = tour(
        "ingest_table",
        small,
        |w| {
            // The remote waits too: both devices count down one fuse.
            let remote = Remote {
                blocks: &remote,
                fuse: &w.disk,
            };
            poll_then_drop(w.db.ingest_table(&sealed, &remote, base))?.expect("ingest_table");
            // The table's `m` is newer unless `m` was written since.
            if !w.model.contains_key(b"zz-own".as_slice()) {
                w.exactly(b"m", Some(b"shipped"));
            }
            w.exactly(b"n", Some(&[b'n'; 1000]));
            Some(())
        },
        |w| {
            w.maybe(b"m", Some(b"shipped"));
            w.maybe(b"n", Some(&[b'n'; 1000]));
        },
    );
    assert!(waits >= 8, "two devices and a manifest, not {waits}");
}

/// Another device's blocks, read on the store's fuse.
struct Remote<'a> {
    blocks: &'a Disk,
    fuse: &'a Disk,
}

impl BlockDevice for Remote<'_> {
    type Error = core::convert::Infallible;
    const BLOCK: usize = BLOCK;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        match self.fuse.waits() {
            Some(false) => Poll::Pending,
            Some(true) => {
                let _ = self.blocks.poll_read_block(cx, id, buf);
                Poll::Pending
            }
            None => self.blocks.poll_read_block(cx, id, buf),
        }
    }
    fn poll_write_block(
        &mut self,
        _cx: &mut Context<'_>,
        _id: u64,
        _buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        unreachable!("the source is read only")
    }
    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        unreachable!("the source is read only")
    }
}

/// `small`, its memtable flushed: table 1 of 2 holds `a`, `g`, `m`, `t`.
fn two_tables() -> (World, u32) {
    let mut w = small();
    block_on(w.db.flush()).unwrap();
    let id = w.db.tables(0).unwrap()[0].id;
    (w, id)
}

#[test]
fn archive_commit_dropped_at_every_wait() {
    let waits = tour(
        "archive_commit",
        || {
            let mut w = two_tables().0;
            // A tombstone to look up: the review reads other tables.
            block_on(w.db.delete(b"x")).unwrap();
            w.exactly(b"x", None);
            block_on(w.db.flush()).unwrap();
            w
        },
        |w| {
            let id = w.db.tables(0).unwrap()[0].id;
            poll_then_drop(w.db.archive_commit(0, id))?.expect("archive_commit");
            for k in [b"a", b"g", b"t"] {
                w.exactly(k, None);
            }
            Some(())
        },
        |w| {
            for k in [b"a", b"g", b"t"] {
                w.maybe(k, None);
            }
        },
    );
    assert!(waits >= 3, "the table's blocks and a manifest, not {waits}");
}

#[test]
fn stamp_table_dropped_at_every_wait() {
    // The older table, stamped with a newer wall, wins `m`.
    let waits = tour(
        "stamp_table",
        || two_tables().0,
        |w| {
            let id = w.db.tables(0).unwrap()[0].id;
            poll_then_drop(w.db.stamp_table(id, 7, 100))?.expect("stamp_table");
            if !w.model.contains_key(b"zz-own".as_slice()) {
                w.exactly(b"m", Some(&[b'm'; 700]));
            }
            Some(())
        },
        |w| {
            w.maybe(b"m", Some(&[b'm'; 700]));
        },
    );
    assert!(waits >= 2, "a manifest write and a flush, not {waits}");
}

/// Three overlapping rounds of values that compress to about half, over
/// several blocks and levels, with deletes, and one key in the memtable.
fn layered() -> World {
    let mut w = World::new();
    let mut rng = Lcg::new(142);
    for round in 0..3usize {
        for (n, i) in (round..60).step_by(round + 1).enumerate() {
            let k = format!("k{i:02}");
            if round == 2 && n % 4 == 0 {
                block_on(w.db.delete(k.as_bytes())).unwrap();
                w.exactly(k.as_bytes(), None);
            } else {
                let mut v = String::new();
                for _ in 0..40 {
                    write!(v, "{:08x}", rng.next()).unwrap();
                }
                w.put(k.as_bytes(), v.as_bytes());
            }
            if n % 10 == 9 {
                w.flush();
            }
        }
        w.flush();
        if round == 0 {
            w.drain();
        }
    }
    w.put(b"k05", b"memtable");
    w
}

/// Runs a whole job to the bottom level with its quanta detached, over a
/// second handle, and drops the quantum that waits. Whether one did.
fn compact_detached(w: &mut World) -> bool {
    let mut handle = w.disk.clone();
    let fuse = w.disk.0.wait.take();
    let mut dropped = false;
    let mut left = fuse;
    w.db.request_compaction(0).unwrap();
    for _ in 0..10_000 {
        if !w.db.compaction_pending() {
            return dropped;
        }
        if w.scratch.wants_merge() {
            let manifest: TestManifest = *w.db.manifest();
            // The fuse counts the quanta's transfers alone.
            w.disk.0.wait.set(left);
            let r = poll_then_drop(w.scratch.merge_detached(&mut handle, &manifest));
            left = w.disk.0.wait.take();
            match r {
                None => {
                    dropped = true;
                    continue;
                }
                Some(Ok(Detached::More)) => continue,
                Some(Ok(Detached::NeedsDb)) => {}
                Some(Err(e)) => panic!("merge_detached: {e:?}"),
            }
        }
        block_on(w.db.compact_step(&mut w.scratch)).expect("compact_step");
    }
    panic!("the job never ends");
}

#[test]
fn merge_detached_dropped_at_every_wait() {
    let mut waits = 0;
    loop {
        let mut dropped = false;
        for done in [false, true] {
            let at = format!("merge_detached: wait {waits}, transfer done {done}");
            let mut w = layered();
            w.disk.0.wait.set(Some((waits, done)));
            dropped = compact_detached(&mut w);
            w.check(&at);
            w.reopen(&at);
            w.check(&format!("{at}, reopened"));
        }
        if !dropped {
            break;
        }
        waits += 1;
    }
    assert!(waits >= 5, "reads and block writes, not {waits}");
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// What `w` holds, in key order.
fn pairs(w: &World) -> Pairs {
    w.model
        .iter()
        .filter_map(|(k, v)| Some((k.clone(), v.first()?.clone()?)))
        .collect()
}

/// Runs `f` until it is not dropped.
macro_rules! until_done {
    ($f:expr) => {
        loop {
            if let Some(r) = poll_then_drop($f) {
                break r.expect("scan");
            }
        }
    };
}

/// Both scans, each call dropped at every wait it has and made again:
/// they yield every entry once, in order, with its own value.
#[test]
fn scans_dropped_at_every_wait() {
    for compacted in [false, true] {
        let mut w = layered();
        if compacted {
            w.flush();
            w.db.request_compaction(0).unwrap();
            w.drain();
            // Reads from the device, not from the cache.
            w.reopen("scan");
        }
        let mut want = pairs(&w);
        for rev in [false, true] {
            let mut waits = 0;
            loop {
                for done in [false, true] {
                    let at = format!(
                        "compacted {compacted}, rev {rev}, wait {waits}, transfer done {done}"
                    );
                    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
                    let mut got = Pairs::new();
                    w.reopen(&at);
                    w.disk.0.wait.set(Some((waits, done)));
                    if rev {
                        let mut scan = RevScan::new(&w.db);
                        until_done!(scan.seek_prev(b"\xff", None, u64::MAX));
                        while let Some((kl, vl)) = until_done!(scan.prev(&mut k, &mut v)) {
                            got.push((k[..kl].to_vec(), v[..vl].to_vec()));
                        }
                    } else {
                        let mut scan = Scan::new(&w.db);
                        until_done!(scan.seek(b"", None, u64::MAX));
                        while let Some((kl, vl)) = until_done!(scan.next(&mut k, &mut v)) {
                            got.push((k[..kl].to_vec(), v[..vl].to_vec()));
                        }
                    }
                    let differ = got.iter().zip(&want).position(|(g, w)| g != w);
                    assert!(
                        got == want,
                        "{at}: {} entries, want {}, first differing: {differ:?}",
                        got.len(),
                        want.len(),
                    );
                }
                if w.disk.0.wait.take().is_some() {
                    break;
                }
                waits += 1;
            }
            assert!(waits >= 3, "one read a table at least, not {waits}");
            want.reverse();
        }
    }
}
