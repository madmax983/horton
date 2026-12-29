//! Archiving a table that holds expiring values (issue #139, ADR-0079).
//!
//! `archive_commit` must never turn a key that reads as missing into an
//! older value: not when a tombstone hid it, and not when an expiry does,
//! now or later. The review has no clock, so it refuses exactly the
//! tables whose removal some `now` could observe that way.
mod common;

use common::{Lcg, MemDevice, TestDb, block_on, test_config};
use horton::{Compaction, Error};

type Db = TestDb<MemDevice<4096>>;

fn fresh() -> Db {
    let mut db = Db::new(MemDevice::new(), test_config());
    block_on(db.open()).unwrap();
    db
}

fn reopen(db: Db) -> Db {
    let mut db = Db::new(db.into_device(), test_config());
    block_on(db.open()).unwrap();
    db
}

fn get(db: &Db, key: &[u8], view: u64, now: u64) -> Option<Vec<u8>> {
    let mut buf = [0u8; 1024];
    let n = block_on(db.get_at_with_time(key, &mut buf, view, now)).unwrap();
    n.map(|n| buf[..n].to_vec())
}

/// Puts `k` with an expiry (0: none) and flushes it to its own table.
fn table(db: &mut Db, val: &[u8], expire_at: u64) {
    block_on(db.put_with_ttl(b"k", val, expire_at)).unwrap();
    block_on(db.flush()).unwrap();
}

fn newest(db: &Db) -> u32 {
    let tables = db.tables(0).unwrap();
    tables.iter().max_by_key(|t| t.max_seq).unwrap().id
}

/// Archives the newest table; `false` when the review refused it.
fn archive_newest(db: &mut Db) -> bool {
    let id = newest(db);
    match block_on(db.archive_commit(0, id)) {
        Ok(done) => {
            assert!(done);
            true
        }
        Err(Error::WouldResurrect { table }) => {
            assert_eq!(table, id);
            assert!(
                db.archive_plan(0, id).is_some(),
                "a refusal changes nothing"
            );
            false
        }
        Err(e) => panic!("{e:?}"),
    }
}

/// Issue #139's trace: B expired `k`, and archiving B read A's "old".
#[test]
fn an_expired_value_over_an_older_one_is_refused() {
    let mut db = fresh();
    table(&mut db, b"old", 0);
    table(&mut db, b"new", 100);
    assert_eq!(get(&db, b"k", u64::MAX, 200), None);
    assert!(!archive_newest(&mut db));
    assert_eq!(get(&db, b"k", u64::MAX, 200), None);
    let db = reopen(db);
    assert_eq!(get(&db, b"k", u64::MAX, 200), None);
    assert_eq!(get(&db, b"k", u64::MAX, 99), Some(b"new".to_vec()));
}

/// The older value may expire too: only one that outlives the newer can
/// show through, so a renewed TTL still archives.
#[test]
fn only_an_older_value_that_outlives_the_newer_refuses() {
    for (older, newer, archives) in [
        (0, 100, false),
        (101, 100, false),
        (100, 100, true),
        (99, 100, true),
        (100, 0, true),
        (0, 0, true),
    ] {
        let mut db = fresh();
        table(&mut db, b"old", older);
        table(&mut db, b"new", newer);
        assert_eq!(archive_newest(&mut db), archives, "{older} under {newer}");
    }
}

/// The review covers every held snapshot, not only the live view.
#[test]
fn a_snapshot_that_reads_the_expiring_value_is_reviewed() {
    let mut db = fresh();
    table(&mut db, b"old", 0);
    table(&mut db, b"new", 100);
    let snap = db.snapshot().unwrap();
    // The live view no longer needs the table: a plain value covers it.
    block_on(db.put(b"k", b"live")).unwrap();
    let victim = newest(&db);
    assert_eq!(
        block_on(db.archive_commit(0, victim)),
        Err(Error::WouldResurrect { table: victim })
    );
    assert_eq!(get(&db, b"k", snap, 200), None);
    db.release_snapshot(snap);
    assert_eq!(block_on(db.archive_commit(0, victim)), Ok(true));
    assert_eq!(get(&db, b"k", u64::MAX, 200), Some(b"live".to_vec()));
}

/// The remedies: archive the older table first, or compact first.
#[test]
fn oldest_first_and_compact_first_both_archive() {
    let mut db = fresh();
    table(&mut db, b"old", 0);
    table(&mut db, b"new", 100);
    let oldest = db.tables(0).unwrap()[0].id;
    assert!(oldest < newest(&db));
    assert!(block_on(db.archive_commit(0, oldest)).unwrap());
    assert!(archive_newest(&mut db));

    let mut db = fresh();
    table(&mut db, b"old", 0);
    table(&mut db, b"new", 100);
    // Not expired yet, so the merge keeps "new" and drops "old".
    let mut c = Box::new(Compaction::<4096, 256, 1024, 1024>::new());
    db.request_compaction(0).unwrap();
    while db.compaction_pending() {
        block_on(db.compact_step(&mut c)).unwrap();
    }
    let left: Vec<(usize, u32)> = (0..7)
        .flat_map(|l| db.tables(l).unwrap().iter().map(move |t| (l, t.id)))
        .collect();
    let [(level, merged)] = left[..] else {
        panic!("one merged table, got {left:?}");
    };
    assert!(block_on(db.archive_commit(level, merged)).unwrap());
    assert_eq!(get(&db, b"k", u64::MAX, 200), None);
}

/// The documented limit: a plain overwrite is not a missing key, so its
/// table archives and reads go back to the older value (ADR-0079).
#[test]
fn archiving_an_overwrite_reads_the_older_value() {
    let mut db = fresh();
    table(&mut db, b"old", 0);
    table(&mut db, b"new", 0);
    assert!(archive_newest(&mut db));
    assert_eq!(get(&db, b"k", u64::MAX, 0), Some(b"old".to_vec()));
}

/// Random tables of puts, TTL puts and deletes, random victims, snapshots
/// held: after every accepted archive, no key in any view at any `now`
/// goes from missing to present. Every refusal is exact: some key in
/// some view would have.
#[test]
fn random_archives_never_reveal_a_value() {
    const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];
    let (mut archived, mut refused) = (0, 0);
    for seed in 0..100u64 {
        let mut rng = Lcg::new(seed);
        let mut db = fresh();
        let mut views = vec![u64::MAX];
        // Every version of every key: (seq, table index, expiry or None
        // for a delete).
        let mut model: Vec<Vec<(u64, usize, Option<u64>)>> = vec![Vec::new(); KEYS.len()];
        for t in 0..4 {
            for (k, key) in KEYS.iter().enumerate() {
                let (seq, state) = match rng.next_bounded(5) {
                    0 => (block_on(db.delete(key)).unwrap(), None),
                    1 => continue,
                    n => {
                        let e = if n == 2 {
                            0
                        } else {
                            1 + rng.next_bounded(5) as u64
                        };
                        (block_on(db.put_with_ttl(key, b"v", e)).unwrap(), Some(e))
                    }
                };
                model[k].push((seq, t, state));
            }
            // A table always has an entry, so `t` indexes level 0.
            block_on(db.put(b"z", b"v")).unwrap();
            if rng.next_bounded(3) == 0 {
                views.push(db.snapshot().unwrap());
            }
            block_on(db.flush()).unwrap();
        }
        let mut left: Vec<(usize, u32)> = db
            .tables(0)
            .unwrap()
            .iter()
            .map(|t| t.id)
            .enumerate()
            .collect();
        assert_eq!(left.len(), 4);
        while !left.is_empty() {
            let (t, id) = left.swap_remove(rng.next_bounded(left.len()));
            let live = |k: usize, view: u64, now: u64, without: Option<usize>| {
                let v = model[k]
                    .iter()
                    .filter(|&&(seq, from, _)| seq <= view && Some(from) != without)
                    .max_by_key(|&&(seq, ..)| seq);
                v.is_some_and(|&(.., e)| e.is_some_and(|e| e == 0 || e > now))
            };
            let mut reveals = false;
            for k in 0..KEYS.len() {
                for &view in &views {
                    for now in 0..=6 {
                        reveals |= !live(k, view, now, None) && live(k, view, now, Some(t));
                    }
                }
            }
            match block_on(db.archive_commit(0, id)) {
                Ok(done) => {
                    assert!(done && !reveals, "seed {seed}: table {id} archived");
                    archived += 1;
                    for versions in &mut model {
                        versions.retain(|&(_, from, _)| from != t);
                    }
                }
                Err(Error::WouldResurrect { .. }) => {
                    assert!(reveals, "seed {seed}: table {id} refused for nothing");
                    refused += 1;
                }
                Err(e) => panic!("seed {seed}: {e:?}"),
            }
            // The store and the model still agree on every read.
            for (k, key) in KEYS.iter().enumerate() {
                for &view in &views {
                    for now in 0..=6 {
                        let want = model[k]
                            .iter()
                            .filter(|&&(seq, ..)| seq <= view)
                            .max_by_key(|&&(seq, ..)| seq)
                            .is_some_and(|&(.., e)| e.is_some_and(|e| e == 0 || e > now));
                        assert_eq!(get(&db, key, view, now).is_some(), want, "seed {seed}");
                    }
                }
            }
        }
    }
    assert!(archived > 50 && refused > 50, "{archived}/{refused}");
}

/// The documented order for overwrites: deepest level first, and within
/// a level the lowest `max_seq` first, never takes a key back to an
/// older version, in stores several levels deep. (`max_seq` alone is
/// not enough: a merged deep table can hold an old version of one key
/// beside a new version of another.)
#[test]
fn deepest_level_first_never_goes_back_to_an_older_version() {
    const KEYS: usize = 150;
    let key = |k: usize| format!("{k:04}").into_bytes();
    let mut deepest = 0;
    for seed in 0..4u64 {
        let mut rng = Lcg::new(seed);
        let mut db = Db::new(MemDevice::new(), common::tight_config());
        block_on(db.open()).unwrap();
        let mut c = Box::new(Compaction::<4096, 256, 1024, 1024>::new());
        // Overwrites until the region fills or the rounds run out.
        'fill: for round in 0..(60 + seed * 20) {
            for _ in 0..8 {
                let mut val = round.to_be_bytes().to_vec();
                val.resize(1000, 0);
                let k = key(rng.next_bounded(KEYS));
                while let Err(e) = block_on(db.put(&k, &val)) {
                    assert!(
                        matches!(e, Error::WalFull | Error::ArenaFull | Error::TableFull),
                        "{e:?}"
                    );
                    while let Err(e) = block_on(db.flush()) {
                        assert_eq!(e, Error::NeedsCompaction);
                        match block_on(db.compact_step(&mut c)) {
                            Ok(_) => {}
                            Err(Error::RegionFull) => break 'fill,
                            Err(e) => panic!("{e:?}"),
                        }
                    }
                }
            }
        }
        loop {
            let victim = (0..7)
                .rev()
                .flat_map(|l| db.tables(l).unwrap().iter().map(move |t| (l, t)))
                .min_by_key(|&(l, t)| (7 - l, t.max_seq))
                .map(|(l, t)| (l, t.id));
            let Some((level, id)) = victim else { break };
            deepest = deepest.max(level);
            let read = |db: &Db, k: usize| get(db, &key(k), u64::MAX, 0);
            let before: Vec<_> = (0..KEYS).map(|k| read(&db, k)).collect();
            assert!(block_on(db.archive_commit(level, id)).unwrap());
            for (k, old) in before.iter().enumerate() {
                let now = read(&db, k);
                assert!(now.is_none() || now == *old, "seed {seed}: key {k}");
            }
        }
    }
    assert!(deepest >= 3, "the stores were only {deepest} deep");
}
