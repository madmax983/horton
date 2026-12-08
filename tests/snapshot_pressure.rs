//! Compaction under held snapshots at shapes where a table's one index
//! block, not its slot, caps it (issues #90 and #91, ADR-0052).
//!
//! At 512-byte blocks and 16-byte keys an index block names 14 data
//! blocks, while a slot at `MIN_DEVICE_BLOCKS` holds 87. Compaction
//! measured its estimates against the slot:
//!
//! - #90: every table was "small", so a tight job took a full neighbour
//!   along, rewrote it unchanged as its one output, and gave up on the
//!   next; `compaction_pending()` never cleared and flash wore out.
//! - #91: a job that needed six slots was admitted with two, spent the
//!   reserve, and ended with the region at 16 of 16 tables. No tight job
//!   could start again, so the store took no more writes, ever, even
//!   after every snapshot was released and the store reopened.
//!
//! Both repros are the issues' own; the sweeps cover the ranges the
//! issues report, at 1x and 4x `MIN_DEVICE_BLOCKS`.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error};

/// `compact_step` calls one compaction may take before the test calls it
/// a livelock. The heaviest run here takes a few hundred.
const STEP_CAP: u32 = 100_000;

/// How a run ended.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// Every write landed.
    AllWritten,
    /// The region filled with live and snapshot-pinned data (`RegionFull`),
    /// with the round and key it stopped at.
    Full(u32, u32),
}

macro_rules! shape {
    ($m:ident, $block:literal, $key:literal, $val:literal) => {
        mod $m {
            use super::*;

            horton::db_types! {
                block: $block, key_max: $key, val_max: $val;
                type Db = S;
                type Compaction = C;
            }

            pub type Store = Box<S<MemDevice<$block>>>;
            pub const SLOTS: usize = 16;

            pub const fn min_blocks() -> u64 {
                S::<MemDevice<$block>>::MIN_DEVICE_BLOCKS
            }

            pub fn open(dev: MemDevice<$block>, blocks: u64) -> Store {
                let mut db = Box::new(S::new(dev, Config::whole_device(blocks)));
                block_on(db.open()).expect("open");
                db
            }

            pub fn scratch() -> Box<C> {
                Box::new(C::new())
            }

            /// A full-length key: `i` in 5 digits, padded with `k`.
            pub fn key(i: u32) -> Vec<u8> {
                let mut k = format!("{i:05}").into_bytes();
                k.resize($key, b'k');
                k
            }

            pub fn value(round: u32) -> [u8; $val] {
                [b'a' + u8::try_from(round).unwrap(); $val]
            }

            pub fn tables(db: &Store) -> usize {
                (0..4)
                    .map(|l| db.level_tables(l).map_or(0, <[_]>::len))
                    .sum()
            }

            /// The README loop: compact until nothing is pending. A slot
            /// stays free after every step, for a tight job (ADR-0015),
            /// and the loop ends: with `Ok`, or `RegionFull` from a
            /// region of live data.
            pub fn compact(
                db: &mut Store,
                c: &mut C,
            ) -> Result<(), Error<std::convert::Infallible>> {
                let mut steps = 0;
                while db.compaction_pending() {
                    steps += 1;
                    assert!(steps < STEP_CAP, "compaction livelock (issue #90)");
                    let r = block_on(db.compact_step(c));
                    assert!(
                        tables(db) < SLOTS,
                        "a compaction step filled every slot (issue #91): {r:?}"
                    );
                    r?;
                }
                Ok(())
            }

            /// Writes keys `0..keys`, `rounds` times, holding a snapshot
            /// after each round but the last. Flushes on a full memtable
            /// or WAL, and compacts on `NeedsCompaction`.
            pub fn fill(db: &mut Store, c: &mut C, keys: u32, rounds: u32) -> (Outcome, Vec<u64>) {
                let mut snaps = Vec::new();
                for round in 0..rounds {
                    for i in 0..keys {
                        loop {
                            match block_on(db.put(&key(i), &value(round))) {
                                Ok(_) => break,
                                Err(Error::TableFull | Error::WalFull | Error::ArenaFull) => {
                                    match block_on(db.flush()) {
                                        Ok(()) => {}
                                        Err(Error::NeedsCompaction) => match compact(db, c) {
                                            Ok(()) => {}
                                            Err(Error::RegionFull) => {
                                                return (Outcome::Full(round, i), snaps);
                                            }
                                            Err(e) => panic!("compact: {e:?}"),
                                        },
                                        Err(Error::RegionFull) => {
                                            return (Outcome::Full(round, i), snaps);
                                        }
                                        Err(e) => panic!("flush: {e:?}"),
                                    }
                                }
                                Err(e) => panic!("put: {e:?}"),
                            }
                        }
                    }
                    if round + 1 < rounds {
                        snaps.push(db.snapshot().expect("snapshot"));
                    }
                }
                (Outcome::AllWritten, snaps)
            }

            /// The documented recovery (README, ADR-0015): release the
            /// snapshots, request compaction, compact, flush. It must
            /// succeed, the store must take writes again, and every key
            /// must read its newest value.
            pub fn recover(
                db: &mut Store,
                c: &mut C,
                snaps: Vec<u64>,
                keys: u32,
                last: (u32, u32),
            ) {
                for s in snaps {
                    db.release_snapshot(s);
                }
                db.request_compaction(0).expect("request");
                compact(db, c).expect("compaction after release");
                block_on(db.flush()).expect("flush after release");
                compact(db, c).expect("compaction after flush");
                block_on(db.put(b"after", b"x")).expect("a write after release");
                let (round, stop) = last;
                let mut v = [0u8; $val];
                for i in 0..keys {
                    // Keys below the stop point have this round's value;
                    // the rest still the round before.
                    let want = if i < stop {
                        round
                    } else {
                        round.saturating_sub(1)
                    };
                    if round == 0 && i >= stop {
                        continue;
                    }
                    let got = block_on(db.get(&key(i), &mut v)).expect("get");
                    assert_eq!(got, Some($val), "key {i}");
                    assert_eq!(v, value(want), "key {i}");
                }
            }

            /// One sweep point: fill, then recover, then reopen and write.
            pub fn run(blocks: u64, keys: u32, rounds: u32) -> Outcome {
                let mut db = open(MemDevice::new(), blocks);
                let mut c = scratch();
                let (outcome, snaps) = fill(&mut db, &mut c, keys, rounds);
                let last = match outcome {
                    Outcome::AllWritten => (rounds - 1, keys),
                    Outcome::Full(r, i) => (r, i),
                };
                recover(&mut db, &mut c, snaps, keys, last);
                let mut db = open((*db).into_device(), blocks);
                db.request_compaction(0).expect("request after reopen");
                compact(&mut db, &mut c).expect("compaction after reopen");
                block_on(db.flush()).expect("flush after reopen");
                block_on(db.put(b"reopened", b"x")).expect("a write after reopen");
                outcome
            }
        }
    };
}

shape!(b512k16, 512, 16, 64);
shape!(b512k24, 512, 24, 64);

/// Issue #90's repro: 660 keys, one snapshot, the same keys again. The
/// compaction loop rewrote one bottom table about 77,000 times per
/// million steps and never ended. Now the region fills honestly: the
/// snapshot pins every old version, so `RegionFull` is the right answer,
/// and the store recovers once the snapshot is released.
#[test]
fn issue_90_held_snapshot_does_not_livelock() {
    use b512k16::*;
    let outcome = run(min_blocks(), 660, 2);
    assert!(matches!(outcome, Outcome::Full(1, _)), "{outcome:?}");
}

/// Issue #91's repro: 370 keys, four rounds, a snapshot after each of the
/// first three. One job took the region from 14 tables to 16 of 16, and
/// no compaction, flush or write ever succeeded again.
#[test]
fn issue_91_held_snapshots_do_not_spend_the_reserve() {
    use b512k16::*;
    let outcome = run(min_blocks(), 370, 4);
    assert!(matches!(outcome, Outcome::Full(2, _)), "{outcome:?}");
}

/// The sweeps from issues #90, #91 and #98 (4 rounds, 3 snapshots
/// held), at both 512-byte shapes they reproduce at, on 1x and 4x
/// `MIN_DEVICE_BLOCKS`: no livelock, a free slot after every step, and a
/// full recovery once the snapshots are released. On `main` before
/// ADR-0052 both failed from 60 keys; before ADR-0053 the 24-byte shape
/// failed from 390.
///
/// Each runs to about 90% of the distinct keys the region holds (902 at
/// 16-byte keys, 603 at 24-byte keys), about as far as the same writes recover
/// with no snapshot at all: past that the live data alone fills the
/// region, which `RegionFull` reports, as designed.
#[test]
fn snapshot_sweep_b512k16() {
    for mult in [1, 4] {
        for keys in (40..=800).step_by(40) {
            b512k16::run(b512k16::min_blocks() * mult, keys, 4);
        }
    }
}

#[test]
fn snapshot_sweep_b512k24() {
    for mult in [1, 4] {
        for keys in (40..=520).step_by(20) {
            b512k24::run(b512k24::min_blocks() * mult, keys, 4);
        }
    }
}

/// Fewer snapshots over more keys: the 2-round shape of issue #90.
#[test]
fn one_snapshot_sweep() {
    for keys in (300..=780).step_by(40) {
        b512k16::run(b512k16::min_blocks(), keys, 2);
    }
    for keys in (300..=520).step_by(20) {
        b512k24::run(b512k24::min_blocks() * 4, keys, 2);
    }
}

/// Issue #98: no snapshot at all, 490 distinct 24-byte keys (81% of what
/// the region holds). Level 0 held three flushed tables over keys nothing
/// below held, at the reserve. A flushed table needs more than one
/// compaction output (an output keeps index room for a key's run of
/// versions), so the tight job that rewrote it could never retire it,
/// and the request answered `RegionFull`. A tight job now moves such a
/// table down instead.
#[test]
fn issue_98_a_tight_job_moves_a_table_it_cannot_rewrite() {
    use b512k24::*;
    assert_eq!(run(min_blocks(), 490, 1), Outcome::AllWritten);
}

/// Issue #98's sweep point: 400 keys over four rounds on 4x
/// `MIN_DEVICE_BLOCKS`. After the release, a level-0 table spanning every
/// key sat over a bottom level of released versions; it had to move down
/// two empty levels before it could merge.
#[test]
fn issue_98_released_versions_merge_away() {
    use b512k24::*;
    run(min_blocks() * 4, 400, 4);
}
