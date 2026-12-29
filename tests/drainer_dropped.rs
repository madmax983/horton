//! Issue #142: the multiwriter drainer's `sweep` dropped at every device
//! wait, then used again. No ticket is lost or acknowledged early, and
//! every acknowledged write reads back after a reopen.

#![cfg(feature = "multiwriter")]

mod common;

use std::cell::Cell;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use common::{MemDevice, block_on, noop_waker};
use horton::BlockDevice;
use horton::drainer::{Drainer, SweepOutcome, payload};
use horton::ring::Ring;

horton::db_types! {
    block: 4096, key_max: 8, val_max: 32, memtable_entries: 64,
    memtable_arena: horton::defaults::memtable_arena(64, 8, 32);
    type Db = ShapeDb;
}
type ShapeDrainer<'r> = Drainer<
    'r,
    Dev,
    4096,
    8,
    32,
    64,
    { horton::defaults::memtable_arena(64, 8, 32) },
    4,
    4,
    256,
    0,
    8,
    8,
>;

/// A RAM device on which one write or flush waits, done or not.
struct Dev {
    mem: MemDevice<4096>,
    wait: Cell<Option<(usize, bool)>>,
}

impl Dev {
    fn waits(&self) -> Option<bool> {
        match self.wait.take() {
            Some((0, done)) => return Some(done),
            Some((n, done)) => self.wait.set(Some((n - 1, done))),
            None => {}
        }
        None
    }
}

impl BlockDevice for Dev {
    type Error = core::convert::Infallible;
    const BLOCK: usize = 4096;
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.mem.poll_read_block(cx, id, buf)
    }
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        let waits = self.waits();
        if waits != Some(false) {
            let _ = self.mem.poll_write_block(cx, id, buf);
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

fn open(mem: MemDevice<4096>) -> ShapeDb<Dev> {
    let dev = Dev {
        mem,
        wait: Cell::new(None),
    };
    let mut db = ShapeDb::new(dev, horton::Config::whole_device(512));
    block_on(db.open()).expect("open");
    db
}

fn get(db: &ShapeDb<Dev>, key: &[u8]) -> Option<Vec<u8>> {
    let mut buf = [0u8; 32];
    block_on(db.get_with_time(key, &mut buf, 10))
        .expect("get")
        .map(|n| buf[..n].to_vec())
}

#[test]
fn sweep_dropped_at_every_wait() {
    let mut waits = 0;
    loop {
        let mut any = false;
        // Whether new tickets arrive before the next sweep, and whether
        // the store flushes before the reopen.
        for (done, more, flush) in (0..8).map(|b| (b & 1 != 0, b & 2 != 0, b & 4 != 0)) {
            let at = format!("wait {waits}, done {done}, more {more}, flush {flush}");
            let mut db = open(MemDevice::new());
            block_on(db.put(b"gone", b"old")).unwrap();
            block_on(db.put(b"a", b"old")).unwrap();
            let ring = Ring::<8>::new();
            let durable = AtomicU32::new(0);
            let mut d: ShapeDrainer<'_> = Drainer::new(&ring, db, &durable);
            let w = d.writer();
            w.put(&payload::encode_put(b"a", b"one").unwrap()).unwrap();
            w.put(&payload::encode_delete(b"gone").unwrap()).unwrap();
            w.put(&payload::encode_put_ttl(b"ttl", b"two", 99).unwrap())
                .unwrap();

            d.db().device().wait.set(Some((waits, done)));
            let waker = noop_waker();
            let dropped = pin!(d.sweep())
                .poll(&mut Context::from_waker(&waker))
                .is_pending();
            d.db().device().wait.set(None);
            any |= dropped;
            if dropped {
                assert_eq!(durable.load(Ordering::Acquire), 0, "{at}: acked early");
                assert_eq!(d.pending(), 3, "{at}: tickets lost");
            }
            let published = 3 + u32::from(more);
            if more {
                w.put(&payload::encode_put(b"b", b"three").unwrap())
                    .unwrap();
            }
            while !matches!(block_on(d.sweep()).expect("sweep"), SweepOutcome::Idle) {}
            assert_eq!(durable.load(Ordering::Acquire), published, "{at}");

            let mut db = d.into_db();
            block_on(db.put(b"last", b"four")).unwrap();
            if flush {
                block_on(db.flush()).unwrap();
            }
            for reopened in [false, true] {
                if reopened {
                    db = open(db.into_device().mem);
                }
                let at = format!("{at}, reopened {reopened}");
                assert_eq!(get(&db, b"a").as_deref(), Some(&b"one"[..]), "{at}");
                assert_eq!(get(&db, b"gone"), None, "{at}");
                assert_eq!(get(&db, b"ttl").as_deref(), Some(&b"two"[..]), "{at}");
                let b = more.then_some(&b"three"[..]);
                assert_eq!(get(&db, b"b").as_deref(), b, "{at}");
                assert_eq!(get(&db, b"last").as_deref(), Some(&b"four"[..]), "{at}");
                db.check_invariants().unwrap();
            }
        }
        if !any {
            break;
        }
        waits += 1;
    }
    assert!(waits >= 2, "a block write and a flush, not {waits}");
}
