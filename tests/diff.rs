//! Scan diffs: a merge-join of two positioned scans that yields exactly
//! the entries that differ — the repair list once `fingerprint_buckets`
//! has narrowed a replica mismatch to one bucket.

mod common;

use common::{Lcg, MemDevice, TestDb, block_on, test_config};
use horton::diff::{Delta, Diff, SortedEntries};
use horton::fingerprint::{Fingerprint, fingerprint, fingerprint_buckets};
use horton::{Compaction, Error, Progress, Scan};

type TestScan<'d> = Scan<'d, MemDevice<4096>, 4096, 256, 1024, 64, 4096, 7, 4, 1024, 8>;

fn fresh() -> TestDb<MemDevice<4096>> {
    let mut db = TestDb::new(MemDevice::<4096>::new(), test_config());
    block_on(db.open()).unwrap();
    db
}

fn drive(db: &mut TestDb<MemDevice<4096>>) {
    let mut c = Compaction::<4096, 256, 1024, 1024>::new();
    while block_on(db.compact_step(&mut c)).unwrap() == Progress::More {}
}

fn flush(db: &mut TestDb<MemDevice<4096>>) {
    match block_on(db.flush()) {
        Ok(()) => {}
        Err(Error::NeedsCompaction) => {
            drive(db);
            block_on(db.flush()).unwrap();
        }
        Err(e) => panic!("unexpected flush error: {e:?}"),
    }
}

fn put(db: &mut TestDb<MemDevice<4096>>, k: &[u8], v: &[u8]) {
    match block_on(db.put(k, v)) {
        Ok(_) => {}
        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
            flush(db);
            block_on(db.put(k, v)).unwrap();
        }
        Err(e) => panic!("unexpected put error: {e:?}"),
    }
}

fn del(db: &mut TestDb<MemDevice<4096>>, k: &[u8]) {
    match block_on(db.delete(k)) {
        Ok(_) => {}
        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
            flush(db);
            block_on(db.delete(k)).unwrap();
        }
        Err(e) => panic!("unexpected delete error: {e:?}"),
    }
}

fn key(i: usize) -> [u8; 6] {
    let mut k = *b"k00000";
    let mut n = i;
    for b in k[1..].iter_mut().rev() {
        *b = b'0' + u8::try_from(n % 10).unwrap();
        n /= 10;
    }
    k
}

/// An owned copy of one delta, so tests can collect them.
#[derive(Debug, PartialEq, Eq)]
enum Owned {
    OnlyLeft(Vec<u8>, Vec<u8>),
    OnlyRight(Vec<u8>, Vec<u8>),
    Differs(Vec<u8>, Vec<u8>, Vec<u8>),
}

fn own(d: &Delta<'_>) -> Owned {
    match *d {
        Delta::OnlyLeft { key, val } => Owned::OnlyLeft(key.to_vec(), val.to_vec()),
        Delta::OnlyRight { key, val } => Owned::OnlyRight(key.to_vec(), val.to_vec()),
        Delta::Differs { key, left, right } => {
            Owned::Differs(key.to_vec(), left.to_vec(), right.to_vec())
        }
    }
}

fn collect<A, B>(left: &mut A, right: &mut B) -> Vec<Owned>
where
    A: SortedEntries,
    B: SortedEntries<Error = A::Error>,
    A::Error: core::fmt::Debug,
{
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(left, right, &mut lk, &mut lv, &mut rk, &mut rv);
    let mut out = Vec::new();
    while let Some(d) = block_on(diff.next()).unwrap() {
        out.push(own(&d));
    }
    out
}

fn diff_dbs(
    a: &TestDb<MemDevice<4096>>,
    b: &TestDb<MemDevice<4096>>,
    start: &[u8],
    end: Option<&[u8]>,
) -> Vec<Owned> {
    let mut sa = TestScan::new(a);
    let mut sb = TestScan::new(b);
    block_on(sa.seek(start, end, u64::MAX)).unwrap();
    block_on(sb.seek(start, end, u64::MAX)).unwrap();
    collect(&mut sa, &mut sb)
}

fn fp(db: &TestDb<MemDevice<4096>>) -> Fingerprint {
    let mut scan = TestScan::new(db);
    block_on(scan.seek(b"", None, u64::MAX)).unwrap();
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    block_on(fingerprint(&mut scan, &mut k, &mut v)).unwrap()
}

#[test]
fn identical_contents_have_no_delta_whatever_the_layout() {
    let mut a = fresh();
    let mut b = fresh();
    for i in 0..50 {
        put(&mut a, &key(i), &key(i * 3));
    }
    let mut rng = Lcg::new(11);
    for i in (0..80).rev() {
        let junk = [u8::try_from(rng.next_bounded(256)).unwrap(); 7];
        put(&mut b, &key(i), &junk);
    }
    flush(&mut b);
    drive(&mut b);
    for i in 50..80 {
        del(&mut b, &key(i));
    }
    for i in 0..50 {
        put(&mut b, &key(i), &key(i * 3));
    }
    assert!(diff_dbs(&a, &b, b"", None).is_empty());
}

#[test]
fn every_kind_of_difference_is_reported_in_key_order() {
    let mut a = fresh();
    let mut b = fresh();
    put(&mut a, b"apple", b"red");
    put(&mut b, b"apple", b"red");
    put(&mut a, b"banana", b"yellow"); // only left
    put(&mut a, b"cherry", b"dark");
    put(&mut b, b"cherry", b"bright"); // differs
    put(&mut b, b"damson", b"purple"); // only right
    put(&mut a, b"elder", b"x");
    put(&mut b, b"elder", b"x");
    put(&mut b, b"fig", b"green"); // only right, at the tail
    flush(&mut b);

    assert_eq!(
        diff_dbs(&a, &b, b"", None),
        vec![
            Owned::OnlyLeft(b"banana".to_vec(), b"yellow".to_vec()),
            Owned::Differs(b"cherry".to_vec(), b"dark".to_vec(), b"bright".to_vec()),
            Owned::OnlyRight(b"damson".to_vec(), b"purple".to_vec()),
            Owned::OnlyRight(b"fig".to_vec(), b"green".to_vec()),
        ]
    );
}

#[test]
fn one_empty_side_yields_the_other_wholesale() {
    let mut a = fresh();
    let b = fresh();
    for i in 0..5 {
        put(&mut a, &key(i), b"v");
    }
    let d = diff_dbs(&a, &b, b"", None);
    assert_eq!(d.len(), 5);
    assert!(
        d.iter()
            .all(|x| matches!(x, Owned::OnlyLeft(_, v) if v == b"v"))
    );
    let d = diff_dbs(&b, &a, b"", None);
    assert_eq!(d.len(), 5);
    assert!(d.iter().all(|x| matches!(x, Owned::OnlyRight(..))));
}

#[test]
fn diff_respects_the_scan_range() {
    let mut a = fresh();
    let mut b = fresh();
    for i in 0..30 {
        put(&mut a, &key(i), b"same");
        put(&mut b, &key(i), b"same");
    }
    put(&mut b, &key(5), b"other");
    put(&mut b, &key(25), b"other");
    let d = diff_dbs(&a, &b, &key(20), Some(&key(30)));
    assert_eq!(
        d,
        vec![Owned::Differs(
            key(25).to_vec(),
            b"same".to_vec(),
            b"other".to_vec()
        )]
    );
}

#[test]
fn diff_is_fused_after_the_end() {
    let mut a = fresh();
    let b = fresh();
    put(&mut a, b"k", b"v");
    let mut sa = TestScan::new(&a);
    let mut sb = TestScan::new(&b);
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    assert!(block_on(diff.next()).unwrap().is_some());
    assert!(block_on(diff.next()).unwrap().is_none());
    assert!(block_on(diff.next()).unwrap().is_none());
}

#[test]
fn a_too_small_buffer_errors_and_a_retry_loses_nothing() {
    let mut a = fresh();
    let b = fresh();
    put(&mut a, b"k", &[7u8; 100]);
    let mut sa = TestScan::new(&a);
    let mut sb = TestScan::new(&b);
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 10], [0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    assert!(matches!(
        block_on(diff.next()),
        Err(Error::BufferTooSmall { .. })
    ));
    let (mut lk2, mut lv2, mut rk2, mut rv2) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = diff
        .with_buffers(&mut lk2, &mut lv2, &mut rk2, &mut rv2)
        .ok()
        .unwrap();
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(own(&d), Owned::OnlyLeft(b"k".to_vec(), vec![7u8; 100]));
}

/// Issue 61: the left side read `k` before the right side failed. The
/// new buffers must keep that entry.
#[test]
fn a_right_side_retry_keeps_the_buffered_left_entry() {
    for same in [false, true] {
        let (mut a, mut b) = (fresh(), fresh());
        put(&mut a, b"k", if same { &[7u8; 100] } else { b"new" });
        put(&mut b, b"k", &[7u8; 100]);
        let (mut sa, mut sb) = (TestScan::new(&a), TestScan::new(&b));
        block_on(sa.seek(b"", None, u64::MAX)).unwrap();
        block_on(sb.seek(b"", None, u64::MAX)).unwrap();
        let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 10]);
        let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
        assert!(matches!(
            block_on(diff.next()),
            Err(Error::BufferTooSmall { .. })
        ));
        let (mut lk2, mut lv2, mut rk2, mut rv2) =
            ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
        let mut diff = diff
            .with_buffers(&mut lk2, &mut lv2, &mut rk2, &mut rv2)
            .ok()
            .unwrap();
        let mut got = Vec::new();
        while let Some(d) = block_on(diff.next()).unwrap() {
            got.push(own(&d));
        }
        if same {
            assert!(got.is_empty(), "{got:?}");
        } else {
            assert_eq!(
                got,
                vec![Owned::Differs(
                    b"k".to_vec(),
                    b"new".to_vec(),
                    vec![7u8; 100]
                )]
            );
        }
    }
}

/// The mirror case: call one yields left `a`. Call two buffers right
/// `b`, then the left side fails on `c`. The right entry must stay.
#[test]
fn a_left_side_retry_keeps_the_buffered_right_entry() {
    let (mut a, mut b) = (fresh(), fresh());
    put(&mut a, b"a", b"x");
    put(&mut a, b"c", &[7u8; 100]);
    put(&mut b, b"b", b"y");
    let (mut sa, mut sb) = (TestScan::new(&a), TestScan::new(&b));
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 10], [0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(own(&d), Owned::OnlyLeft(b"a".to_vec(), b"x".to_vec()));
    assert!(matches!(
        block_on(diff.next()),
        Err(Error::BufferTooSmall { .. })
    ));
    let (mut lk2, mut lv2, mut rk2, mut rv2) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = diff
        .with_buffers(&mut lk2, &mut lv2, &mut rk2, &mut rv2)
        .ok()
        .unwrap();
    let mut got = Vec::new();
    while let Some(d) = block_on(diff.next()).unwrap() {
        got.push(own(&d));
    }
    assert_eq!(
        got,
        vec![
            Owned::OnlyRight(b"b".to_vec(), b"y".to_vec()),
            Owned::OnlyLeft(b"c".to_vec(), vec![7u8; 100]),
        ]
    );
}

/// A swap on a fresh join and on an ended join changes nothing: the end
/// stays the end.
#[test]
fn with_buffers_keeps_a_fresh_and_an_ended_join() {
    let (mut a, b) = (fresh(), fresh());
    put(&mut a, b"k", b"v");
    let (mut sa, mut sb) = (TestScan::new(&a), TestScan::new(&b));
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    let (mut lk2, mut lv2, mut rk2, mut rv2) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = diff
        .with_buffers(&mut lk2, &mut lv2, &mut rk2, &mut rv2)
        .ok()
        .unwrap();
    assert!(block_on(diff.next()).unwrap().is_some());
    assert!(block_on(diff.next()).unwrap().is_none());
    let (mut lk3, mut lv3, mut rk3, mut rv3) = ([0u8; 0], [0u8; 0], [0u8; 0], [0u8; 0]);
    let mut diff = diff
        .with_buffers(&mut lk3, &mut lv3, &mut rk3, &mut rv3)
        .ok()
        .unwrap();
    assert!(block_on(diff.next()).unwrap().is_none());
}

/// New buffers too small for a held entry: the call fails and gives the
/// old `Diff` back, still holding it. A fit at the exact size works.
#[test]
fn with_buffers_refuses_buffers_too_small_for_a_held_entry() {
    let (mut a, mut b) = (fresh(), fresh());
    put(&mut a, b"kkkk", &[7u8; 100]);
    put(&mut b, b"kkkk", &[8u8; 100]);
    let (mut sa, mut sb) = (TestScan::new(&a), TestScan::new(&b));
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 10]);
    let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    assert!(matches!(
        block_on(diff.next()),
        Err(Error::BufferTooSmall { .. })
    ));
    // Value too small, then key too small, both for the left entry.
    let (mut k1, mut v1, mut k2, mut v2) = ([0u8; 256], [0u8; 99], [0u8; 256], [0u8; 1024]);
    let Err(diff) = diff.with_buffers(&mut k1, &mut v1, &mut k2, &mut v2) else {
        panic!("a 100-byte value fits 99 bytes");
    };
    let (mut k1, mut v1, mut k2, mut v2) = ([0u8; 3], [0u8; 100], [0u8; 256], [0u8; 1024]);
    let Err(diff) = diff.with_buffers(&mut k1, &mut v1, &mut k2, &mut v2) else {
        panic!("a 4-byte key fits 3 bytes");
    };
    // Exact fit, smaller than before: the held entry survives.
    let (mut k1, mut v1, mut k2, mut v2) = ([0u8; 4], [0u8; 100], [0u8; 256], [0u8; 100]);
    let mut diff = diff
        .with_buffers(&mut k1, &mut v1, &mut k2, &mut v2)
        .ok()
        .unwrap();
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(
        own(&d),
        Owned::Differs(b"kkkk".to_vec(), vec![7u8; 100], vec![8u8; 100])
    );
}

/// The right side holds an entry and the left side fails: new buffers
/// too small for the right entry are refused. Then a retry keeps it.
#[test]
fn with_buffers_refuses_for_a_held_right_entry() {
    let (mut a, mut b) = (fresh(), fresh());
    put(&mut a, b"a", b"x");
    put(&mut a, b"k", &[7u8; 100]);
    put(&mut b, b"k", &[8u8; 100]);
    let (mut sa, mut sb) = (TestScan::new(&a), TestScan::new(&b));
    block_on(sa.seek(b"", None, u64::MAX)).unwrap();
    block_on(sb.seek(b"", None, u64::MAX)).unwrap();
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 256], [0u8; 10], [0u8; 256], [0u8; 1024]);
    let mut diff = Diff::new(&mut sa, &mut sb, &mut lk, &mut lv, &mut rk, &mut rv);
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(own(&d), Owned::OnlyLeft(b"a".to_vec(), b"x".to_vec()));
    assert!(block_on(diff.next()).is_err());
    let (mut k1, mut v1, mut k2, mut v2) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 50]);
    let Err(diff) = diff.with_buffers(&mut k1, &mut v1, &mut k2, &mut v2) else {
        panic!("a 100-byte value fits 50 bytes");
    };
    let (mut k1, mut v1, mut k2, mut v2) = ([0u8; 256], [0u8; 1024], [0u8; 256], [0u8; 1024]);
    let mut diff = diff
        .with_buffers(&mut k1, &mut v1, &mut k2, &mut v2)
        .ok()
        .unwrap();
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(
        own(&d),
        Owned::Differs(b"k".to_vec(), vec![7u8; 100], vec![8u8; 100])
    );
}

/// A retry on the same `Diff`, with no buffer change, keeps the held
/// entry after a transient error from one source.
#[test]
fn a_same_diff_retry_after_a_transient_error_loses_nothing() {
    struct Flaky {
        items: Vec<(&'static [u8], &'static [u8])>,
        at: usize,
        fail_at: Option<usize>,
    }
    impl SortedEntries for Flaky {
        type Error = ();
        async fn next_entry(
            &mut self,
            kb: &mut [u8],
            vb: &mut [u8],
        ) -> Result<Option<(usize, usize)>, ()> {
            if self.fail_at == Some(self.at) {
                self.fail_at = None;
                return Err(());
            }
            let Some(&(k, v)) = self.items.get(self.at) else {
                return Ok(None);
            };
            self.at += 1;
            kb[..k.len()].copy_from_slice(k);
            vb[..v.len()].copy_from_slice(v);
            Ok(Some((k.len(), v.len())))
        }
    }
    let mut l = Flaky {
        items: vec![(b"k", b"new")],
        at: 0,
        fail_at: None,
    };
    let mut r = Flaky {
        items: vec![(b"k", b"old")],
        at: 0,
        fail_at: Some(0),
    };
    let (mut lk, mut lv, mut rk, mut rv) = ([0u8; 8], [0u8; 8], [0u8; 8], [0u8; 8]);
    let mut diff = Diff::new(&mut l, &mut r, &mut lk, &mut lv, &mut rk, &mut rv);
    assert!(block_on(diff.next()).is_err());
    let d = block_on(diff.next()).unwrap().unwrap();
    assert_eq!(
        own(&d),
        Owned::Differs(b"k".to_vec(), b"new".to_vec(), b"old".to_vec())
    );
}

/// The whole anti-entropy loop: fingerprint buckets find the bucket
/// that disagrees, the diff of that bucket alone names every repair, and
/// applying the repairs makes the replica's fingerprint match.
#[test]
fn fingerprint_then_diff_then_repair_converges() {
    let mut primary = fresh();
    let mut replica = fresh();
    for i in 0..100 {
        put(&mut primary, &key(i), &key(i));
        put(&mut replica, &key(i), &key(i));
    }
    flush(&mut replica);
    // Divergence inside [k00050, k00075): a lost write, a stale value
    // and a key the primary deleted.
    put(&mut primary, &key(60), b"fresh");
    del(&mut replica, &key(55));
    del(&mut primary, &key(70));
    assert_ne!(fp(&primary), fp(&replica));

    let splits: [&[u8]; 3] = [&key(25), &key(50), &key(75)];
    let buckets = |db: &TestDb<MemDevice<4096>>| {
        let mut scan = TestScan::new(db);
        block_on(scan.seek(b"", None, u64::MAX)).unwrap();
        let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
        let mut out = [Fingerprint::EMPTY; 4];
        block_on(fingerprint_buckets(
            &mut scan, &splits, &mut out, &mut k, &mut v,
        ))
        .unwrap();
        out
    };
    let (bp, br) = (buckets(&primary), buckets(&replica));
    let bad: Vec<usize> = (0..4).filter(|&i| bp[i] != br[i]).collect();
    assert_eq!(bad, vec![2]);

    let repairs = diff_dbs(&primary, &replica, splits[1], Some(splits[2]));
    assert_eq!(repairs.len(), 3);
    for r in repairs {
        match r {
            Owned::OnlyLeft(k, v) | Owned::Differs(k, v, _) => put(&mut replica, &k, &v),
            Owned::OnlyRight(k, _) => del(&mut replica, &k),
        }
    }
    assert_eq!(fp(&primary), fp(&replica));
    assert!(diff_dbs(&primary, &replica, b"", None).is_empty());
}

/// A sorted slice of pairs: any ordered source can stand on either side.
struct Pairs<'p> {
    items: &'p [(&'p [u8], &'p [u8])],
    at: usize,
}

impl SortedEntries for Pairs<'_> {
    type Error = Error<()>;

    async fn next_entry(
        &mut self,
        key_buf: &mut [u8],
        val_buf: &mut [u8],
    ) -> Result<Option<(usize, usize)>, Self::Error> {
        let Some(&(k, v)) = self.items.get(self.at) else {
            return Ok(None);
        };
        self.at += 1;
        key_buf[..k.len()].copy_from_slice(k);
        val_buf[..v.len()].copy_from_slice(v);
        Ok(Some((k.len(), v.len())))
    }
}

#[test]
fn any_sorted_source_can_be_diffed() {
    let left: [(&[u8], &[u8]); 3] = [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")];
    let right: [(&[u8], &[u8]); 3] = [(b"a", b"1"), (b"c", b"4"), (b"d", b"5")];
    let mut l = Pairs {
        items: &left,
        at: 0,
    };
    let mut r = Pairs {
        items: &right,
        at: 0,
    };
    assert_eq!(
        collect(&mut l, &mut r),
        vec![
            Owned::OnlyLeft(b"b".to_vec(), b"2".to_vec()),
            Owned::Differs(b"c".to_vec(), b"3".to_vec(), b"4".to_vec()),
            Owned::OnlyRight(b"d".to_vec(), b"5".to_vec()),
        ]
    );
}

#[test]
fn delta_key_names_the_differing_key() {
    let d = Delta::OnlyLeft {
        key: b"x",
        val: b"1",
    };
    assert_eq!(d.key(), b"x");
    let d = Delta::OnlyRight {
        key: b"y",
        val: b"1",
    };
    assert_eq!(d.key(), b"y");
    let d = Delta::Differs {
        key: b"z",
        left: b"1",
        right: b"2",
    };
    assert_eq!(d.key(), b"z");
}

// ── Issue #48, item 3: one replica purges, one does not ───────────────

/// A TTL put that flushes and retries when the memtable or WAL is full.
fn put_ttl(db: &mut TestDb<MemDevice<4096>>, k: &[u8], v: &[u8], expire_at: u64) {
    match block_on(db.put_with_ttl(k, v, expire_at)) {
        Ok(_) => {}
        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
            flush(db);
            block_on(db.put_with_ttl(k, v, expire_at)).unwrap();
        }
        Err(e) => panic!("unexpected put error: {e:?}"),
    }
}

/// A range delete that flushes and retries when the memtable or WAL is
/// full.
fn range_del(db: &mut TestDb<MemDevice<4096>>, start: &[u8], end: &[u8]) {
    match block_on(db.delete_range(start, end)) {
        Ok(_) => {}
        Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
            flush(db);
            block_on(db.delete_range(start, end)).unwrap();
        }
        Err(e) => panic!("unexpected delete_range error: {e:?}"),
    }
}

/// Flushes, then compacts every level with `purge_before`.
fn purge(db: &mut TestDb<MemDevice<4096>>, purge_before: u64) {
    flush(db);
    db.request_compaction(0).unwrap();
    let mut c = Compaction::<4096, 256, 1024, 1024>::new();
    c.purge_before = purge_before;
    while block_on(db.compact_step(&mut c)).unwrap() == Progress::More {}
}

/// Fingerprints `db` in four buckets and whole, read at `now`.
fn fp_at(db: &TestDb<MemDevice<4096>>, now: u64) -> ([Fingerprint; 4], Fingerprint) {
    let splits: [&[u8]; 3] = [b"k00010", b"k00020", b"k00030"];
    let (mut k, mut v) = ([0u8; 256], [0u8; 1024]);
    let mut buckets = [Fingerprint::EMPTY; 4];
    let mut scan = TestScan::new(db);
    block_on(scan.seek_with_time(b"", None, u64::MAX, now)).unwrap();
    block_on(fingerprint_buckets(
        &mut scan,
        &splits,
        &mut buckets,
        &mut k,
        &mut v,
    ))
    .unwrap();
    let mut whole = TestScan::new(db);
    block_on(whole.seek_with_time(b"", None, u64::MAX, now)).unwrap();
    (
        buckets,
        block_on(fingerprint(&mut whole, &mut k, &mut v)).unwrap(),
    )
}

#[test]
fn purged_and_unpurged_replicas_agree_at_the_same_now() {
    // Replica A purges with `purge_before <= now`; B never purges. Read
    // at the same `now`, they hold the same visible pairs, so the
    // fingerprints are equal and `Diff` finds nothing (issue #52 checked
    // this by hand; this test keeps it).
    const FLOOR: u64 = 500;
    const NOW: u64 = 600;
    let (mut purged, mut floor_edge) = (0, 0);
    for seed in 1..=20 {
        let mut rng = Lcg::new(seed);
        let (mut a, mut b) = (fresh(), fresh());
        for _ in 0..300 {
            let k = key(rng.next_bounded(40));
            match rng.next_bounded(8) {
                0 | 1 => {
                    let v = key(rng.next_bounded(1000));
                    put(&mut a, &k, &v);
                    put(&mut b, &k, &v);
                }
                2..=4 => {
                    let at = [0, 1, FLOOR - 1, FLOOR, FLOOR + 1, NOW, NOW + 1, u64::MAX];
                    let e = at[rng.next_bounded(at.len())];
                    put_ttl(&mut a, &k, b"ttl", e);
                    put_ttl(&mut b, &k, b"ttl", e);
                }
                5 => {
                    del(&mut a, &k);
                    del(&mut b, &k);
                }
                6 if rng.next_bounded(3) == 0 => {
                    // Often across a bucket split (`k00010`, `k00020`, ...).
                    let end = key(rng.next_bounded(41));
                    range_del(&mut a, &k, &end);
                    range_del(&mut b, &k, &end);
                }
                6 => {
                    purge(&mut a, FLOOR);
                    flush(&mut b);
                    drive(&mut b);
                }
                _ => {}
            }
        }
        purge(&mut a, FLOOR);
        let (ba, wa) = fp_at(&a, NOW);
        let (bb, wb) = fp_at(&b, NOW);
        assert_eq!(ba, bb, "seed {seed}: buckets");
        assert_eq!(wa, wb, "seed {seed}: whole");
        let merged = ba.iter().fold(Fingerprint::EMPTY, |m, f| m.merge(*f));
        assert_eq!(merged, wa, "seed {seed}: the buckets merge to the whole");

        let mut sa = TestScan::new(&a);
        let mut sb = TestScan::new(&b);
        block_on(sa.seek_with_time(b"", None, u64::MAX, NOW)).unwrap();
        block_on(sb.seek_with_time(b"", None, u64::MAX, NOW)).unwrap();
        assert_eq!(collect(&mut sa, &mut sb), vec![], "seed {seed}: diff");

        // At `now = FLOOR` the replicas still agree: the purge removes
        // only `expire_at <= FLOOR`.
        assert_eq!(
            fp_at(&a, FLOOR),
            fp_at(&b, FLOOR),
            "seed {seed}: at the floor"
        );
        // Harness checks, below the floor (out of contract): A purged
        // data that B keeps, and `expire_at == FLOOR` is purged too.
        if fp_at(&a, 0).1 != fp_at(&b, 0).1 {
            purged += 1;
        }
        if fp_at(&a, FLOOR - 1).1 != fp_at(&b, FLOOR - 1).1 {
            floor_edge += 1;
        }
    }
    assert!(purged > 10, "the purge must remove data: {purged}");
    assert!(floor_edge > 0, "the purge must remove `expire_at == FLOOR`");
}
