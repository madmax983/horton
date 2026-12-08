//! Every shape fits its own worst case (ADR-0046 to ADR-0048).
//!
//! Issues #67, #79, #81 and #82 were one class of bug: a `db_types!` shape
//! that compiles and opens, but whose flush or compaction job needs more
//! than its budget once the entries are long. Each wedged the store or
//! lost data, and each was found by hand at one shape. This sweep drives
//! a range of shapes, at `MIN_DEVICE_BLOCKS`, with entries biased to
//! their maximum lengths: TTL puts, deletes and range deletes with long
//! bounds, held snapshots, flushes and compaction. No flush and no
//! compaction step may fail, and every read must match a model, before
//! and after a reopen.

// The 128 KiB shape builds a `Db` on the stack before it is boxed; the
// tests run on a thread with a stack sized for it.
#![allow(clippy::large_stack_frames)]
// One macro body per shape is the sweep: splitting it would only scatter
// the model it checks. Lengths and ids are small test values.
#![allow(clippy::too_many_lines, clippy::cast_possible_truncation)]

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, block_on};
use horton::{Config, Error, Progress};

/// The model: the live value of each key.
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Keys from a pool of `POOL` ids: a 4-digit prefix (so key order is id
/// order), padded with `b'k'` to a length fixed per id. Most ids get the
/// longest key the shape takes.
const POOL: u64 = 96;

fn key(id: u64, key_max: usize) -> Vec<u8> {
    let mut k = format!("{id:04}").into_bytes();
    let len = if id.is_multiple_of(5) {
        4 + (id as usize * 7) % (key_max - 3)
    } else {
        key_max
    };
    k.resize(len.max(4), b'k');
    k
}

/// A value of `len` bytes that names its key id and step.
fn value(id: u64, step: u64, len: usize) -> Vec<u8> {
    let mut v = format!("{id}:{step}:").into_bytes();
    v.resize(len, b'v');
    v.truncate(len);
    v
}

/// Runs `f` on a thread with a 256 MiB stack.
fn on_big_stack(f: fn()) {
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(f)
        .expect("spawn")
        .join()
        .expect("test thread");
}

/// Seeds a longer soak found failing, run on every shape every time:
/// with `long_keys_4096_200_64`, 115 and 47 looped (a small neighbour
/// table joined a one-slot job, which rewrote only it, again and again)
/// and 192 read a retired table's blocks (an output that ended at a
/// range-tombstone start retired a table the coverage stream had not
/// read to its end).
const REGRESSION_SEEDS: [u64; 3] = [47, 115, 192];

macro_rules! sweep {
    ($name:ident, $steps:expr, $block:literal, $kmax:literal, $vmax:literal $(, $knob:ident : $val:expr)*) => {
        #[test]
        fn $name() {
            on_big_stack(|| {
                horton::db_types! {
                    block: $block, key_max: $kmax, val_max: $vmax $(, $knob: $val)*;
                    type Db = Shape;
                    type Compaction = ShapeC;
                }
                type Store = Box<Shape<MemDevice<$block>>>;
                let blocks = Shape::<MemDevice<$block>>::MIN_DEVICE_BLOCKS;
                let open = |dev: MemDevice<$block>| -> Store {
                    let mut db = Box::new(Shape::new(dev, Config::whole_device(blocks)));
                    block_on(db.open()).expect("open");
                    db
                };
                // Compacts until nothing is pending. `Err(())` is
                // `RegionFull`; any other error fails the test.
                let settle = |db: &mut Store, c: &mut ShapeC, at: u64| -> Result<(), ()> {
                    // A job that never ends, or jobs that never clear the
                    // backlog, is a wedge: fail instead of hanging.
                    let mut steps = 0u32;
                    while db.compaction_pending() {
                        loop {
                            steps += 1;
                            assert!(steps < 200_000, "step {at}: compaction does not finish");
                            match block_on(db.compact_step(c)) {
                                Ok(Progress::More) => {}
                                Ok(Progress::Done) => break,
                                Err(Error::RegionFull) => return Err(()),
                                Err(e) => panic!("step {at}: compact: {e:?}"),
                            }
                        }
                    }
                    Ok(())
                };
                let flush = |db: &mut Store, c: &mut ShapeC, at: u64| -> Result<(), ()> {
                    for _ in 0..1000 {
                        match block_on(db.flush()) {
                            Ok(()) => return Ok(()),
                            Err(Error::NeedsCompaction) => settle(db, c, at)?,
                            Err(Error::RegionFull) => return Err(()),
                            Err(e) => panic!("step {at}: flush: {e:?}"),
                        }
                    }
                    panic!("step {at}: flush still asks for compaction after 1000 rounds");
                };
                let check = |db: &Store, model: &Model, at: &str| {
                    let mut out = [0u8; $vmax];
                    for id in 0..POOL {
                        let k = key(id, $kmax);
                        let got = block_on(db.get(&k, &mut out))
                            .unwrap_or_else(|e| panic!("{at}: get {id}: {e:?}"));
                        let want = model.get(&k);
                        assert_eq!(
                            got.map(|n| out[..n].to_vec()).as_ref(),
                            want,
                            "{at}: key {id}"
                        );
                    }
                    for (k, v) in model {
                        let got = block_on(db.get(k, &mut out))
                            .unwrap_or_else(|e| panic!("{at}: get: {e:?}"));
                        assert_eq!(got.map(|n| &out[..n]), Some(v.as_slice()), "{at}");
                    }
                    db.check_invariants().unwrap_or_else(|e| panic!("{at}: {e}"));
                };

                // Seeds per shape: `SHAPE_SWEEP_SEEDS` (default 2) for a
                // longer local soak.
                let seeds = std::env::var("SHAPE_SWEEP_SEEDS")
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(2);
                // `SHAPE_SWEEP_FIRST` starts at a later seed, to rerun one.
                let first = std::env::var("SHAPE_SWEEP_FIRST")
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                for seed in (first..first + seeds).chain(REGRESSION_SEEDS) {
                println!("{} seed {seed}: start", stringify!($name));
                let mut c = Box::new(ShapeC::new());
                let mut db = open(MemDevice::new());
                let mut model = Model::new();
                let mut rng = Lcg::new(
                    u64::from($block as u32) ^ ($kmax << 20) ^ ($vmax << 40) ^ (seed << 52),
                );
                let mut snaps = Vec::new();
                // Consecutive `RegionFull` answers: the store full of live
                // data, a capacity limit and not a wedge. The remedy the
                // docs give runs first; only if it cannot help does the
                // run stop early.
                let mut full = 0u32;
                let mut fulls = 0u32;
                for step in 0..$steps {
                    let id = rng.next() % POOL;
                    let k = key(id, $kmax);
                    // Values mostly at their longest.
                    let vlen = if rng.next() % 4 == 0 {
                        (rng.next() % ($vmax as u64 + 1)) as usize
                    } else {
                        $vmax
                    };
                    let v = value(id, step, vlen);
                    let roll = rng.next() % 100;
                    let end = key((id + 1 + rng.next() % 6).min(POOL), $kmax);
                    // Memtables fill to the store's own limits and level 0
                    // fills before any compaction: flushes and jobs come
                    // only when the store asks, at their largest.
                    let r = if roll < 30 {
                        block_on(db.put(&k, &v)).map(|_| ())
                    } else if roll < 70 {
                        block_on(db.put_with_ttl(&k, &v, u64::MAX - 1)).map(|_| ())
                    } else if roll < 78 {
                        block_on(db.delete(&k)).map(|_| ())
                    } else if roll < 95 {
                        block_on(db.delete_range(&k, &end)).map(|_| ())
                    } else {
                        // Hold a few snapshots, so compaction keeps versions.
                        if snaps.len() < 3 {
                            if let Ok(s) = db.snapshot() {
                                snaps.push(s);
                            }
                        } else {
                            db.release_snapshot(snaps.remove(0));
                        }
                        Ok(())
                    };
                    match r {
                        Ok(()) => {
                            if roll < 70 {
                                model.insert(k, v);
                            } else if roll < 78 {
                                model.remove(&k);
                            } else if roll < 95 {
                                model.retain(|m, _| m.as_slice() < k.as_slice() || m.as_slice() >= end.as_slice());
                            }
                        }
                        Err(Error::TableFull | Error::ArenaFull | Error::WalFull)
                            if flush(&mut db, &mut c, step).is_ok() =>
                        {
                            continue;
                        }
                        Err(Error::NeedsCompaction) if settle(&mut db, &mut c, step).is_ok() => {
                            continue;
                        }
                        Err(
                            Error::RegionFull
                            | Error::TableFull
                            | Error::ArenaFull
                            | Error::WalFull
                            | Error::NeedsCompaction,
                        ) => {
                            full += 1;
                            fulls += 1;
                            if full > 3 {
                                break;
                            }
                            for s in snaps.drain(..) {
                                db.release_snapshot(s);
                            }
                            db.request_compaction(0).expect("request");
                            let _ = settle(&mut db, &mut c, step);
                            continue;
                        }
                        Err(e) => panic!("step {step}: {e:?}"),
                    }
                    full = 0;
                }
                // The worst memtable for a flush's index (issue #81): only
                // full-length TTL puts, as many as the store takes.
                if full <= 3 {
                    let mut i = 0u64;
                    let mut flushes = 0;
                    while flushes < 3 && i < 100_000 {
                        let mut k = format!("{:04}", POOL + 1 + i % 9000).into_bytes();
                        k.resize($kmax, b'w');
                        let v = value(i, i, $vmax);
                        match block_on(db.put_with_ttl(&k, &v, u64::MAX - 1)) {
                            Ok(_) => {
                                model.insert(k, v);
                                i += 1;
                            }
                            Err(Error::TableFull | Error::ArenaFull | Error::WalFull) => {
                                if flush(&mut db, &mut c, $steps).is_err() {
                                    break;
                                }
                                flushes += 1;
                            }
                            Err(Error::RegionFull) => break,
                            Err(e) => panic!("worst memtable, put {i}: {e:?}"),
                        }
                    }
                }
                check(&db, &model, "end");
                for s in snaps.drain(..) {
                    db.release_snapshot(s);
                }
                if flush(&mut db, &mut c, $steps).is_ok() && settle(&mut db, &mut c, $steps).is_ok() {
                    check(&db, &model, "settled");
                }
                println!("{} seed {seed}: {} RegionFull answers", stringify!($name), fulls);
                let dev = db.into_device();
                let db = open(dev);
                check(&db, &model, "reopened");
                }
            });
        }
    };
}

// The smallest shape, every knob at its default (issue #81's TTL case;
// the README quick-start is 4096/64/256).
sweep!(smallest_512_16_64, 1500, 512, 16, 64);
// Issue #81's first shape.
sweep!(long_keys_512_24_64, 1500, 512, 24, 64);
sweep!(tiny_512_8_8, 1500, 512, 8, 8);
// Issue #82's shape.
sweep!(long_keys_4096_200_64, 1500, 4096, 200, 64, memtable_entries: 32);
// Issue #81's 4 KiB shape.
sweep!(wide_4096_100_28, 3000, 4096, 100, 28, memtable_entries: 1024);
sweep!(values_4096_32_256, 1500, 4096, 32, 256);
sweep!(long_both_8192_400_400, 1000, 8192, 400, 400);
sweep!(levels_2x2_4096_64_64, 1500, 4096, 64, 64, levels: 2, tables_per_level: 2);
// Blocks over 64 KiB (issue #67).
sweep!(big_131072_16_128, 3000, 131_072, 16, 128, memtable_entries: 1024);
