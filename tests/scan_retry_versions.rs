//! Issue #151: a scan retried after one failed device read yielded a deleted key
//! or a stale value.
// The keys, values and two sides of a scan or a diff.
#![allow(clippy::many_single_char_names)]

mod common;
use common::block_on;
use horton::diff::{Delta, Diff};
use horton::{BlockDevice, Config, Error};
use std::cell::Cell;
use std::task::{Context, Poll};

horton::db_types! {
    block: 512, key_max: 16, val_max: 48;
    type Db = MyDb; type Scan = MyScan; type RevScan = MyRevScan; type Compaction = MyCompaction;
}

fn at(id: u64) -> usize {
    usize::try_from(id).expect("a small device")
}

#[derive(Debug)]
struct Eio;
/// RAM blocks. Read number `fail`, counted from the last `arm`, goes
/// wrong once: an error, or (`flip`) one flipped bit.
#[derive(Default)]
struct Dev {
    b: Vec<[u8; 512]>,
    reads: Cell<u64>,
    fail: Cell<Option<u64>>,
    flip: Cell<bool>,
}
impl Dev {
    fn arm(&self, n: Option<u64>) {
        self.reads.set(0);
        self.fail.set(n);
    }
}
impl BlockDevice for Dev {
    type Error = Eio;
    const BLOCK: usize = 512;
    fn poll_read_block(
        &self,
        _: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Eio>> {
        let n = self.reads.replace(self.reads.get() + 1);
        buf.copy_from_slice(&self.b[at(id)]);
        if self.fail.get() == Some(n) {
            self.fail.set(None);
            if !self.flip.get() {
                return Poll::Ready(Err(Eio));
            }
            buf[9] ^= 1;
        }
        Poll::Ready(Ok(()))
    }
    fn poll_write_block(
        &mut self,
        _: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Eio>> {
        self.b[at(id)].copy_from_slice(buf);
        Poll::Ready(Ok(()))
    }
    fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Eio>> {
        Poll::Ready(Ok(()))
    }
}

fn flush(db: &mut MyDb<Dev>) {
    block_on(db.flush()).unwrap();
}
fn put(db: &mut MyDb<Dev>, k: &str, v: u8) {
    block_on(db.put(k.as_bytes(), &[v; 48])).unwrap();
}

/// `k0..k8` = 1 in one flushed table of two data blocks.
fn nine_keys() -> Box<MyDb<Dev>> {
    let n = MyDb::<Dev>::MIN_DEVICE_BLOCKS;
    let mut db = Box::new(MyDb::new(
        Dev {
            b: vec![[0; 512]; at(n)],
            ..Dev::default()
        },
        Config::whole_device(n),
    ));
    block_on(db.open()).unwrap();
    for i in 0..9 {
        put(&mut db, &format!("k{i}"), 1);
    }
    flush(&mut db);
    db
}

type Rows = Vec<(String, u8)>;
/// A whole scan that calls again after an error. `None`: the seek failed.
fn rows(db: &MyDb<Dev>, rev: bool) -> Option<Rows> {
    let (mut k, mut v, mut out) = ([0; 16], [0; 48], vec![]);
    let (mut f, mut r) = (Box::new(MyScan::new(db)), Box::new(MyRevScan::new(db)));
    if rev {
        block_on(r.seek_prev(b"", None, u64::MAX)).ok()?;
    } else {
        block_on(f.seek(b"", None, u64::MAX)).ok()?;
    }
    loop {
        match if rev {
            block_on(r.prev(&mut k, &mut v))
        } else {
            block_on(f.next(&mut k, &mut v))
        } {
            Ok(Some((kl, _))) => out.push((String::from_utf8_lossy(&k[..kl]).into(), v[0])),
            Ok(None) => return Some(out),
            Err(Error::Device(Eio) | Error::CorruptBlock { .. }) => {} // retry the same call
            Err(e) => panic!("{e:?}"),
        }
    }
}

/// Fails each read of a scan in turn; every retried scan must match.
fn check(db: &MyDb<Dev>, rev: bool) {
    db.device().arm(None);
    let want = rows(db, rev).unwrap();
    let reads = db.device().reads.get();
    for n in 0..reads {
        db.device().arm(Some(n));
        if let Some(got) = rows(db, rev) {
            assert_eq!(got, want, "read {n} of {reads} went wrong once");
        }
    }
}
fn both(name: &str, db: &MyDb<Dev>) {
    let bad: Vec<_> = [false, true]
        .into_iter()
        .filter(|&rev| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check(db, rev))).is_err()
        })
        .map(|rev| if rev { "reverse" } else { "forward" })
        .collect();
    assert!(bad.is_empty(), "{name}: {bad:?}");
}

#[test]
fn deleted_key() {
    let mut db = nine_keys();
    block_on(db.delete(b"k7")).unwrap();
    check(&db, false);
}
#[test]
fn deleted_key_reverse() {
    let mut db = nine_keys();
    for i in 0..9 {
        block_on(db.delete(format!("k{i}").as_bytes())).unwrap();
    }
    check(&db, true);
}
#[test]
fn stale_value() {
    let mut db = nine_keys();
    put(&mut db, "k7", 2);
    check(&db, false);
}
#[test]
fn flipped_bit() {
    let mut db = nine_keys();
    put(&mut db, "k7", 2);
    db.device().flip.set(true);
    check(&db, false);
}

/// Deleted, flushed, then put again: the retry settles on the old
/// tombstone, and a live key is missing from the scan.
#[test]
fn live_key_missing() {
    let mut db = nine_keys();
    for i in 10..60 {
        block_on(db.delete(format!("k{i}").as_bytes())).unwrap();
    }
    flush(&mut db);
    for i in 10..50 {
        put(&mut db, &format!("k{i}"), 2);
    }
    check(&db, false);
}

/// The new value in level 0, the old one in level 1. No memtable.
#[test]
fn stale_value_across_levels() {
    let mut db = nine_keys();
    db.request_compaction(0).unwrap();
    let mut c = Box::new(MyCompaction::new());
    while db.compaction_pending() {
        block_on(db.compact_step(&mut c)).unwrap();
    }
    for i in 0..9 {
        put(&mut db, &format!("k{i}"), 2);
    }
    flush(&mut db);
    both("levels", &db);
}

/// Both versions in one table, kept by a held snapshot.
#[test]
fn stale_value_within_one_table() {
    let n = MyDb::<Dev>::MIN_DEVICE_BLOCKS;
    for pad in 0..9 {
        let mut db = Box::new(MyDb::new(
            Dev {
                b: vec![[0; 512]; at(n)],
                ..Dev::default()
            },
            Config::whole_device(n),
        ));
        block_on(db.open()).unwrap();
        for i in 0..pad {
            put(&mut db, &format!("a{i}"), 1);
        }
        put(&mut db, "k", 1);
        db.snapshot().unwrap();
        put(&mut db, "k", 2);
        for i in 0..9 {
            put(&mut db, &format!("z{i}"), 1);
        }
        flush(&mut db);
        both(&format!("one table, pad {pad}"), &db);
    }
}

/// Two stores with the same visible data: no failed read may yield a delta.
#[test]
fn diff_of_equal_stores() {
    let (mut a, mut b) = (nine_keys(), nine_keys());
    for db in [&mut a, &mut b] {
        block_on(db.delete(b"k7")).unwrap();
    }
    for n in 0..100 {
        let (mut l, mut r) = (Box::new(MyScan::new(&a)), Box::new(MyScan::new(&b)));
        block_on(l.seek(b"", None, u64::MAX)).unwrap();
        block_on(r.seek(b"", None, u64::MAX)).unwrap();
        a.device().arm(Some(n));
        let (mut lk, mut lv, mut rk, mut rv) = ([0; 16], [0; 48], [0; 16], [0; 48]);
        let mut d = Diff::new(&mut *l, &mut *r, &mut lk, &mut lv, &mut rk, &mut rv);
        loop {
            match block_on(d.next()) {
                Ok(None) => break,
                Err(Error::Device(Eio)) => {} // retry on the same Diff
                Ok(Some(Delta::OnlyLeft { key, .. })) => panic!(
                    "read {n}: the repair would put deleted key {:?}",
                    String::from_utf8_lossy(key)
                ),
                other => panic!("read {n}: {other:?}"),
            }
        }
    }
}

/// Control: nothing overwritten or deleted.
#[test]
fn control_one_version_per_key() {
    let mut db = nine_keys();
    for i in 0..9 {
        put(&mut db, &format!("m{i}"), 1);
    }
    both("control", &db);
}
