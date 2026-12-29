//! A `Db` future dropped at a device wait, then ordinary work on the same
//! `Db` (issue #141, ADR-0088): a timeout, or the losing arm of a `select`.
//!
//! A dropped call must leave what a call that failed at that wait leaves.
//! Each test drops a call at every device call it makes (reads, writes and
//! flushes), with the write in progress landing or not, and carries on.
mod common;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use common::{MemDevice, block_on, noop_waker};
use horton::{BlockDevice, Config, Error, GroupOp, WriteBatch};

const BLOCK: usize = 512;

horton::db_types! {
    block: BLOCK,
    key_max: 16,
    val_max: 100,
    memtable_entries: 16,
    memtable_arena: 2048,
    levels: 4,
    tables_per_level: 4,
    bloom_bytes: 64;
    type Db = RawDb;
    type Compaction = Scratch;
}

type Db = RawDb<Dev>;

/// What a device call the test aims at does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Hit {
    /// Waits, its write on the medium: the caller drops the future there.
    WaitLanded,
    /// Waits, its write not on the medium.
    WaitLost,
    /// Reports an error, its write on the medium: the control.
    Error,
}

const HITS: [Hit; 3] = [Hit::WaitLanded, Hit::WaitLost, Hit::Error];

/// A healthy RAM device: device call number `at` from now is `hit`. After
/// `power` more writes, writes are lost.
struct Dev {
    /// Shared, so a detached merge can have a handle of its own.
    mem: Rc<RefCell<MemDevice<BLOCK>>>,
    at: Cell<Option<(usize, Hit)>>,
    power: Cell<usize>,
}

impl Dev {
    const fn new(mem: Rc<RefCell<MemDevice<BLOCK>>>) -> Self {
        Self {
            mem,
            at: Cell::new(None),
            power: Cell::new(usize::MAX),
        }
    }

    /// Counts one device call; the hit when it is the one aimed at.
    fn tick(&self) -> Option<Hit> {
        match self.at.take() {
            Some((0, hit)) => Some(hit),
            Some((n, hit)) => {
                self.at.set(Some((n - 1, hit)));
                None
            }
            None => None,
        }
    }
}

const fn answer(hit: Option<Hit>) -> Poll<Result<(), &'static str>> {
    match hit {
        None => Poll::Ready(Ok(())),
        Some(Hit::Error) => Poll::Ready(Err("io")),
        Some(_) => Poll::Pending,
    }
}

impl BlockDevice for Dev {
    type Error = &'static str;
    const BLOCK: usize = BLOCK;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        b: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        let _ = self.mem.borrow().poll_read_block(cx, id, b);
        answer(self.tick())
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        b: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        let hit = self.tick();
        if hit != Some(Hit::WaitLost) && self.power.get() > 0 {
            self.power.set(self.power.get() - 1);
            let _ = self.mem.borrow_mut().poll_write_block(cx, id, b);
        }
        answer(hit)
    }

    fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        answer(self.tick())
    }
}

fn open(mem: MemDevice<BLOCK>) -> Box<Db> {
    let config = Config::whole_device(2 * Db::MIN_DEVICE_BLOCKS).with_compression_from_level(0);
    let mut db = Box::new(Db::new(Dev::new(Rc::new(RefCell::new(mem))), config));
    block_on(db.open()).expect("open");
    db
}

fn image(db: &Db) -> MemDevice<BLOCK> {
    db.device().mem.borrow().clone()
}

/// Polls once, then drops the future.
fn poll_once_then_drop<F: Future>(f: F) -> Option<F::Output> {
    match pin!(f).poll(&mut Context::from_waker(&noop_waker())) {
        Poll::Ready(v) => Some(v),
        Poll::Pending => None,
    }
}

fn get(db: &Db, k: &[u8]) -> Option<Vec<u8>> {
    let mut b = [0; 100];
    let n = block_on(db.get(k, &mut b)).unwrap_or_else(|e| panic!("get {k:?}: {e:?}"));
    n.map(|n| b[..n].to_vec())
}

/// A key's first value byte, for short assertions.
fn first(db: &Db, k: &[u8]) -> Option<char> {
    get(db, k).map(|v| char::from(v[0]))
}

/// A mutation of key `k`: its value starts with `d`, or it deletes.
#[derive(Clone, Copy, Debug)]
enum Write {
    Put,
    PutTtl,
    Delete,
    DeleteRange,
    /// Spans WAL blocks.
    Batch,
    /// Two units, the second in a block of its own.
    Group,
}

impl Write {
    const ALL: [Self; 6] = [
        Self::Put,
        Self::PutTtl,
        Self::Delete,
        Self::DeleteRange,
        Self::Batch,
        Self::Group,
    ];

    #[allow(clippy::future_not_send)] // the test device is an `Rc`
    async fn run(self, db: &mut Db) -> Result<(), Error<&'static str>> {
        let v = [b'd'; 100];
        match self {
            Self::Put => db.put(b"k", &v).await.map(drop),
            Self::PutTtl => db.put_with_ttl(b"k", &v, 9).await.map(drop),
            Self::Delete => db.delete(b"k").await.map(drop),
            Self::DeleteRange => db.delete_range(b"k", b"l").await.map(drop),
            Self::Batch => {
                let mut b = WriteBatch::<16, 100, 6>::new();
                for k in [b"k", b"m", b"n", b"o", b"p", b"q"] {
                    b.put(k, &v).expect("fits");
                }
                db.write(&b).await.map(drop)
            }
            Self::Group => {
                let one = [b"k", b"l", b"m"].map(|k| GroupOp::put(k, &v));
                let two = [b"n", b"o", b"p"].map(|k| GroupOp::put(k, &v));
                db.write_group(&[&one, &two]).await.map(drop)
            }
        }
    }
}

/// Every write call, dropped at every device call, whether or not the block
/// landed: the live store does not show it, the next write is acknowledged
/// and survives a reopen, and the dropped one is there whole or not at all.
#[test]
fn a_write_after_a_dropped_write_survives() {
    // The next write overwrites the dropped one's key, or does not.
    for next in [&b"k"[..], b"z"] {
        for write in Write::ALL {
            for hit in HITS {
                let mut points = 0;
                for at in 0.. {
                    let mut db = open(MemDevice::new());
                    block_on(db.put(b"k", b"old")).unwrap();
                    block_on(db.put(b"base", b"base")).unwrap();
                    db.device().at.set(Some((at, hit)));
                    if poll_once_then_drop(write.run(&mut db)) == Some(Ok(())) {
                        break;
                    }
                    points += 1;
                    let ctx = format!("{write:?} {hit:?} at device call {at}, then {next:?}");
                    assert_eq!(first(&db, b"k"), Some('o'), "live, {ctx}");
                    let issued = db.next_seq();
                    let seq = block_on(db.put(next, b"acked")).unwrap();
                    assert_eq!(seq, issued + 1, "{ctx}");
                    // Twice: what the first reopen finds must stick.
                    let mut db = open(image(&db));
                    for _ in 0..2 {
                        assert_eq!(first(&db, next), Some('a'), "reopened, {ctx}");
                        assert_eq!(first(&db, b"base"), Some('b'), "reopened, {ctx}");
                        if matches!(write, Write::Batch | Write::Group) {
                            let there = [b"m", b"n", b"o"].map(|k| get(&db, k).is_some());
                            // A batch is one unit; the group's second is `n..p`.
                            let batch = matches!(write, Write::Batch);
                            assert!(!batch || there[0] == there[1], "{there:?}, {ctx}");
                            assert_eq!(there[1], there[2], "{ctx}");
                        }
                        db = open(image(&db));
                    }
                }
                assert!(points >= 2, "{write:?}: a block write and a flush at least");
            }
        }
    }
}

/// A host that times out again and again: what the dropped writes may take
/// at replay counts against the memtable, so the store always opens.
#[test]
fn many_dropped_writes_still_open() {
    for at in 0..3 {
        for hit in HITS {
            let mut db = open(MemDevice::new());
            let mut acked = Vec::new();
            for i in 0..100u8 {
                let k = [b'a' + i % 26, i];
                db.device().at.set(Some((at, hit)));
                let _ = poll_once_then_drop(db.put(&k, &[b'd'; 100]));
                db.device().at.set(None);
                let k = [k[0], k[1], 0];
                loop {
                    match block_on(db.put(&k, &[b'a'; 100])) {
                        Ok(_) => break,
                        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {}
                        Err(e) => panic!("{e:?}"),
                    }
                    let mut c = Box::new(Scratch::new());
                    while db.compaction_pending() {
                        block_on(db.compact_step(&mut c)).unwrap();
                    }
                    block_on(db.flush()).unwrap();
                }
                acked.push(k);
                let db = open(image(&db));
                // The newest every time, all of them now and then.
                let from = if i % 20 == 19 { 0 } else { acked.len() - 1 };
                for k in &acked[from..] {
                    assert_eq!(first(&db, k), Some('a'), "{k:?} after {i}, {hit:?} at {at}");
                }
            }
        }
    }
}

/// `flush` dropped at every device call, one more write, then a retry the
/// power cuts short after every number of writes: nothing acknowledged is
/// lost.
#[test]
fn a_power_cut_in_the_flush_after_a_dropped_flush_loses_nothing() {
    let keys = [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"];
    let filled = || {
        let mut db = open(MemDevice::new());
        for k in keys {
            block_on(db.put(k, &[b'v'; 95])).unwrap();
        }
        db
    };
    for hit in HITS {
        for at in 0.. {
            let mut db = filled();
            db.device().at.set(Some((at, hit)));
            if poll_once_then_drop(db.flush()) == Some(Ok(())) {
                assert!(at > 5, "a flush makes more device calls than {at}");
                break;
            }
            block_on(db.put(b"0", &[b'v'; 90])).unwrap();
            let before = image(&db);
            for power in 0..12 {
                // The same state again, for each length of the retry.
                let mut db = filled();
                db.device().at.set(Some((at, hit)));
                let _ = poll_once_then_drop(db.flush());
                block_on(db.put(b"0", &[b'v'; 90])).unwrap();
                assert_eq!(image(&db).blocks(), before.blocks(), "deterministic");
                db.device().power.set(power);
                let _ = block_on(db.flush());
                let db = open(image(&db));
                for k in keys.iter().chain([&b"0"]) {
                    let ctx = format!("{k:?}: {hit:?} at {at}, power off after {power}");
                    assert_eq!(first(&db, *k), Some('v'), "{ctx}");
                }
            }
        }
    }
}

/// Two overlapping tables, the newer with a range tombstone, that merge into
/// an output of several blocks.
fn tree() -> Box<Db> {
    let mut db = open(MemDevice::new());
    for i in KEYS {
        block_on(db.put(&[i], &[b'x'; 95])).unwrap();
    }
    block_on(db.flush()).unwrap();
    for i in KEYS.step_by(2) {
        block_on(db.put(&[i], &[b'v'; 95])).unwrap();
    }
    block_on(db.delete_range(b"c", b"e")).unwrap();
    block_on(db.flush()).unwrap();
    db
}

const KEYS: std::ops::Range<u8> = b'a'..b'p';

fn check_tree(db: &Db, ctx: &str) {
    for k in KEYS {
        let want = match k {
            b'c'..b'e' => None,
            _ if (k - b'a').is_multiple_of(2) => Some('v'),
            _ => Some('x'),
        };
        assert_eq!(first(db, &[k]), want, "key {}: {ctx}", char::from(k));
    }
    db.check_invariants()
        .unwrap_or_else(|e| panic!("{ctx}: {e}"));
}

/// A requested compaction whose steps are dropped at every device call, in
/// the `Db` or detached, and run again with the same scratch: the request
/// still finishes, and no key changes.
#[test]
fn a_dropped_compaction_step_runs_again() {
    for detached in [false, true] {
        for hit in [Hit::WaitLanded, Hit::WaitLost] {
            let mut done = false;
            for at in 0.. {
                let mut db = tree();
                db.request_compaction(0).unwrap();
                let mut c = Box::new(Scratch::new());
                db.device().at.set(Some((at, hit)));
                let ctx = format!("detached {detached}, {hit:?} at device call {at}");
                let mut steps = 0;
                while db.compaction_pending() {
                    steps += 1;
                    assert!(steps < 500, "never ends: {ctx}");
                    if detached && c.wants_merge() {
                        let manifest = *db.manifest();
                        // The quantum's own handle on the same medium.
                        let mut dev = Dev::new(Rc::clone(&db.device().mem));
                        dev.at.set(db.device().at.take());
                        let r = poll_once_then_drop(c.merge_detached(&mut dev, &manifest));
                        assert!(!matches!(r, Some(Err(_))), "{r:?}: {ctx}");
                        db.device().at.set(dev.at.take());
                    }
                    let r = poll_once_then_drop(db.compact_step(&mut c));
                    assert!(!matches!(r, Some(Err(_))), "{r:?}: {ctx}");
                }
                done = db.device().at.take().is_some();
                check_tree(&db, &ctx);
                for level in 0..3 {
                    assert_eq!(db.tables(level), Some(&[][..]), "not finished: {ctx}");
                }
                assert_eq!(db.slot_stats().reserved, 0, "{ctx}");
                check_tree(&open(image(&db)), &format!("reopened, {ctx}"));
                if done {
                    assert!(at > 20, "a job makes more device calls than {at}");
                    break;
                }
            }
            assert!(done);
        }
    }
}

/// The records a dropped write left stop counting once a reopen of the
/// same handle has replayed them.
#[test]
fn reopening_the_handle_settles_a_dropped_write() {
    let mut db = open(MemDevice::new());
    // Together with the writes below, more than the memtable holds.
    for i in 0..10u8 {
        // Past the flush that a write after a dropped one starts with.
        let at = usize::from(i > 0);
        db.device().at.set(Some((at, Hit::WaitLanded)));
        assert!(poll_once_then_drop(db.put(&[i + 1], &[b'd'; 95])).is_none());
    }
    block_on(db.open()).unwrap();
    for i in 0..10u8 {
        block_on(db.put(&[i + 1], &[b'a'; 95])).unwrap();
    }
    let db = open(image(&db));
    for i in 0..10u8 {
        assert_eq!(first(&db, &[i + 1]), Some('a'));
    }
}
