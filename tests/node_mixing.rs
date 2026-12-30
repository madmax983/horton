//! A store holds any number of nodes: under region pressure the bottom
//! tables of several nodes merge into mixed ones, where each entry names
//! its own origin (issue #127, ADR-0092).
//!
//! Compaction jobs were pure-node (ADR-0067), so each node kept a table
//! slot for good however little it held, and a store with tables of
//! `levels * tables_per_level - 2` nodes answered `RegionFull` for ever.
//!
//! Walls rise with every seal here, so a key's newest write is its winner
//! whichever node made it, and the model is a plain map.

mod common;

use std::collections::BTreeMap;

use common::{Lcg, MemDevice, block_on};
use horton::{Config, Error, MIXED_NODE, MemProbe, ReadScratch, RevScan, Scan, TableRef};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

const KEY: usize = 16;
const VAL: usize = 24;
/// A write to one key, or from it to another.
enum Does {
    Put(String),
    Delete,
    DeleteTo(Vec<u8>),
}

fn key(i: usize) -> Vec<u8> {
    format!("k{i:03}").into_bytes()
}

fn as_id(n: usize) -> u32 {
    u32::try_from(n).unwrap()
}

/// A debug build compacts slowly: it runs a part of each workload.
const fn rounds(release: u32) -> u32 {
    if cfg!(debug_assertions) {
        release / 4
    } else {
        release
    }
}

/// Keys in the pool.
const POOL: usize = 40;

macro_rules! shape {
    ($name:ident, block: $b:literal, levels: $l:literal, tables_per_level: $t:literal, compaction_cursors: $c:literal) => {
        mod $name {
            use super::*;

            horton::db_types! {
                block: $b, key_max: 16, val_max: 24, memtable_entries: 32,
                levels: $l, tables_per_level: $t, compaction_cursors: $c;
                type Db = S;
                type Compaction = C;
            }

            type Dev = MemDevice<$b>;
            type Store = Box<S<Dev>>;
            const SLOTS: u32 = $l * $t;

            fn open_on(dev: Dev, mult: u64, node: u32) -> Store {
                let blocks = S::<Dev>::MIN_DEVICE_BLOCKS * mult;
                let cfg = Config::whole_device(blocks).with_node_id(node);
                let mut db = Box::new(S::new(dev, cfg));
                block_on(db.open()).unwrap();
                db
            }

            fn open(mult: u64, node: u32) -> Store {
                open_on(Dev::new(), mult, node)
            }

            fn mixed(db: &Store) -> Vec<TableRef<KEY>> {
                db.manifest()
                    .tables()
                    .iter()
                    .filter(|t| t.is_mixed())
                    .copied()
                    .collect()
            }

            fn settle(db: &mut Store, c: &mut C) {
                let mut steps = 0;
                while db.compaction_pending() {
                    block_on(db.compact_step(c)).unwrap();
                    db.check_invariants().unwrap();
                    steps += 1;
                    assert!(steps < 20_000, "compaction does not end");
                }
            }

            /// Flushes as `node`, sealed at `wall`.
            fn seal(db: &mut Store, c: &mut C, node: u32, wall: u64) {
                settle(db, c);
                match block_on(db.flush()) {
                    Ok(()) => {}
                    // What the README says to do about a full region.
                    Err(Error::RegionFull) => {
                        db.request_compaction(0).unwrap();
                        settle(db, c);
                        block_on(db.flush()).unwrap();
                    }
                    Err(e) => panic!("flush: {e:?}"),
                }
                let l0 = db.tables(0).unwrap();
                if let Some(t) = l0.iter().rev().find(|t| t.node_id == 0 && t.seal_wall == 0) {
                    let id = t.id;
                    assert!(block_on(db.stamp_table(id, node, wall)).unwrap());
                }
                db.check_invariants().unwrap();
            }

            /// Writes `does`; a full log is flushed as `node` first.
            fn write(
                db: &mut Store,
                c: &mut C,
                key: &[u8],
                does: &Does,
                node: u32,
                wall: &mut u64,
            ) {
                loop {
                    let done = match does {
                        Does::Put(v) => block_on(db.put(key, v.as_bytes())),
                        Does::Delete => block_on(db.delete(key)),
                        Does::DeleteTo(end) => block_on(db.delete_range(key, end)),
                    };
                    match done {
                        Ok(_) => return,
                        Err(Error::WalFull) => {
                            *wall += 1;
                            seal(db, c, node, *wall);
                        }
                        Err(e) => panic!("write: {e:?}"),
                    }
                }
            }

            fn check(db: &Store, model: &Model, view: u64, keys: impl Iterator<Item = Vec<u8>>) {
                let (mut k, mut v) = ([0u8; KEY], [0u8; VAL]);
                let manifest = *db.manifest();
                let tables = horton::TableView::<_, $b, 16, 24, $l, $t, 256>::new(
                    db.device(),
                    &manifest,
                    None,
                );
                for key in keys {
                    let want = model.get(&key);
                    let got = block_on(db.get_at(&key, &mut v, view)).unwrap();
                    assert_eq!(got.map(|n| &v[..n]), want.map(Vec::as_slice), "get {key:?}");
                    let mut probe = MemProbe::<KEY, VAL>::new();
                    db.probe_memtable_into(&key, view, &mut probe).unwrap();
                    let got = block_on(tables.resolve(&probe, &mut ReadScratch::new(), &mut v, 0));
                    assert_eq!(
                        got.unwrap().map(|n| &v[..n]),
                        want.map(Vec::as_slice),
                        "detached {key:?}"
                    );
                }
                let mut got = Vec::new();
                let mut scan = Scan::new(db);
                block_on(scan.seek(b"", None, view)).unwrap();
                while let Some((n, m)) = block_on(scan.next(&mut k, &mut v)).unwrap() {
                    got.push((k[..n].to_vec(), v[..m].to_vec()));
                }
                let want: Vec<_> = model.iter().map(|(a, b)| (a.clone(), b.clone())).collect();
                assert_eq!(got, want, "scan");
                got.clear();
                let mut scan = RevScan::new(db);
                block_on(scan.seek_prev(b"", None, view)).unwrap();
                while let Some((n, m)) = block_on(scan.prev(&mut k, &mut v)).unwrap() {
                    got.push((k[..n].to_vec(), v[..m].to_vec()));
                }
                got.reverse();
                assert_eq!(got, want, "reverse scan");
            }

            /// Archives each table, alone, from a copy of the store: a
            /// missing key stays missing, or the archive is refused.
            fn archives_bring_nothing_back(db: &Store, model: &Model) {
                let tables = (0..$l).flat_map(|l| {
                    let tables = db.level_tables(l).unwrap();
                    tables.iter().map(move |t| (l, t.id))
                });
                for (level, id) in tables {
                    let mut copy = open_on(db.device().clone(), 1, 0);
                    match block_on(copy.archive_commit(level, id)) {
                        Ok(gone) => assert!(gone),
                        Err(Error::WouldResurrect { .. }) => continue,
                        Err(e) => panic!("archive: {e:?}"),
                    }
                    let mut v = [0u8; VAL];
                    for i in (0..POOL).filter(|&i| !model.contains_key(&key(i))) {
                        let got = block_on(copy.get(&key(i), &mut v)).unwrap();
                        assert_eq!(got, None, "key {i} came back");
                    }
                }
            }

            /// The issue's repro: one key per seal, the nodes taking
            /// turns, at several region sizes. More nodes than slots.
            #[test]
            fn any_number_of_nodes_write_on() {
                for mult in [1, 2, 8] {
                    for nodes in [2, SLOTS - 2, SLOTS + 1, 3 * SLOTS] {
                        let (mut db, mut c) = (open(mult, 0), Box::new(C::new()));
                        let mut model = Model::new();
                        for i in 0..100u32 {
                            let key = i.to_be_bytes().to_vec();
                            block_on(db.put(&key, b"v")).unwrap();
                            model.insert(key, b"v".to_vec());
                            seal(&mut db, &mut c, 1 + i % nodes, 1000 + u64::from(i));
                        }
                        check(&db, &model, u64::MAX, model.keys().cloned());
                        settle(&mut db, &mut c);
                        let dev = db.device().clone();
                        let db = open_on(dev, mult, 0);
                        db.check_invariants().unwrap();
                        check(&db, &model, u64::MAX, model.keys().cloned());
                    }
                }
            }

            /// Each key has a seat, and a seat's node is replaced now and
            /// then by a new one, which goes on writing and deleting its
            /// predecessor's keys, one by one or by the range. Over a hundred nodes, one small pool, and
            /// far more history than the region could hold.
            #[test]
            fn nodes_that_come_and_go_read_as_the_newest_write() {
                for seed in 0..6 {
                    let mut rng = Lcg::new(0x127 + seed as u64);
                    let (mut db, mut c) = (open(1, 0), Box::new(C::new()));
                    let seats = [1, 3, SLOTS as usize + 1][seed % 3];
                    let mut node_of: Vec<u32> = (1..).take(seats).collect();
                    let mut next_node = node_of[seats - 1] + 1;
                    let mut model = Model::new();
                    let mut mixes = 0;
                    let ranges = seed >= 3;
                    let mut wall = 1000;
                    for round in 0..rounds(600) {
                        let seat = rng.next_bounded(seats);
                        if rng.next_bounded(4) == 0 {
                            node_of[seat] = next_node;
                            next_node += 1;
                        }
                        let node = node_of[seat];
                        for _ in 0..=rng.next_bounded(8) {
                            let i = seat + seats * rng.next_bounded(POOL / seats);
                            let k = key(i);
                            // Of its own keys alone: a lone seat has all.
                            let reach = if seats == 1 {
                                1 + rng.next_bounded(12)
                            } else {
                                1
                            };
                            let does = match rng.next_bounded(if ranges { 8 } else { 6 }) {
                                0 | 1 => Does::Delete,
                                6 | 7 => Does::DeleteTo(key(i + reach)),
                                _ => Does::Put(format!("r{round}")),
                            };
                            write(&mut db, &mut c, &k, &does, node, &mut wall);
                            match does {
                                Does::Put(v) => drop(model.insert(k, v.into_bytes())),
                                Does::Delete => drop(model.remove(&k)),
                                Does::DeleteTo(end) => model.retain(|x, _| *x < k || *x >= end),
                            }
                        }
                        wall += 1;
                        seal(&mut db, &mut c, node, wall);
                        mixes += mixed(&db).len();
                        if round % 40 == 0 {
                            archives_bring_nothing_back(&db, &model);
                        }
                        if rng.next_bounded(50) == 0 {
                            db = open_on(db.device().clone(), 1, 0);
                            c = Box::new(C::new());
                        }
                        if round % 7 == 0 {
                            check(&db, &model, u64::MAX, (0..POOL).map(key));
                        }
                    }
                    assert!(mixes > 0, "no table ever mixed");
                    db.request_compaction(0).unwrap();
                    settle(&mut db, &mut c);
                    check(&db, &model, u64::MAX, (0..POOL).map(key));
                }
            }

            /// Several nodes put the same keys, all at one wall: the
            /// greatest node id wins, however their tables were merged.
            #[test]
            fn nodes_that_share_keys_have_one_winner() {
                for seed in 0..6 {
                    let mut rng = Lcg::new(0x1270 + seed as u64);
                    let (mut db, mut c) = (open(1, 0), Box::new(C::new()));
                    let nodes = [2, SLOTS as usize, 3 * SLOTS as usize][seed % 3];
                    let mut newest: BTreeMap<Vec<u8>, (u32, Vec<u8>)> = BTreeMap::new();
                    let mut wall = 1000;
                    for round in 0..rounds(400) {
                        let node = 1 + as_id(rng.next_bounded(nodes));
                        for _ in 0..=rng.next_bounded(8) {
                            let k = key(rng.next_bounded(POOL));
                            let v = format!("r{round}");
                            write(&mut db, &mut c, &k, &Does::Put(v.clone()), node, &mut wall);
                            wall = 1000;
                            let best = newest.entry(k).or_default();
                            if node >= best.0 {
                                *best = (node, v.into_bytes());
                            }
                        }
                        seal(&mut db, &mut c, node, 1001);
                        if round % 7 == 0 {
                            let model = newest.iter().map(|(k, v)| (k.clone(), v.1.clone()));
                            check(&db, &model.collect(), u64::MAX, (0..POOL).map(key));
                        }
                    }
                }
            }
        }
    };
}

shape!(four_by_one, block: 4096, levels: 4, tables_per_level: 1, compaction_cursors: 2);
shape!(two_by_two, block: 512, levels: 2, tables_per_level: 2, compaction_cursors: 3);
shape!(four_by_two, block: 512, levels: 4, tables_per_level: 2, compaction_cursors: 8);
shape!(four_by_four, block: 4096, levels: 4, tables_per_level: 4, compaction_cursors: 5);

/// The rules of mixed tables, one by one, in the smallest shape.
mod rules {
    use super::*;

    horton::db_types! {
        block: 4096, key_max: 16, val_max: 24, memtable_entries: 128,
        levels: 4, tables_per_level: 2, compaction_cursors: 3;
        type Db = S;
        type Compaction = C;
    }

    type Dev = MemDevice<4096>;
    type Store = Box<S<Dev>>;

    fn open() -> Store {
        open_as(0)
    }

    fn open_as(node: u32) -> Store {
        let blocks = S::<Dev>::MIN_DEVICE_BLOCKS * 8;
        let mut db = Box::new(S::new(
            Dev::new(),
            Config::whole_device(blocks).with_node_id(node),
        ));
        block_on(db.open()).unwrap();
        db
    }

    fn settle(db: &mut Store, c: &mut C) -> Result<(), Error<core::convert::Infallible>> {
        while db.compaction_pending() {
            block_on(db.compact_step(c))?;
            db.check_invariants().unwrap();
        }
        Ok(())
    }

    /// Flushes and stamps the table, then compacts what is due.
    fn seal(db: &mut Store, c: &mut C, node: u32, wall: u64) {
        block_on(db.flush()).unwrap();
        let id = db.tables(0).unwrap().last().unwrap().id;
        assert!(block_on(db.stamp_table(id, node, wall)).unwrap());
        settle(db, c).unwrap();
    }

    fn get(db: &Store, key: &[u8]) -> Option<Vec<u8>> {
        let mut v = [0u8; VAL];
        block_on(db.get(key, &mut v))
            .unwrap()
            .map(|n| v[..n].to_vec())
    }

    fn find_mixed(db: &Store) -> Option<(usize, TableRef<KEY>)> {
        (0..4).find_map(|l| {
            let t = db.level_tables(l)?.iter().find(|t| t.is_mixed())?;
            Some((l, *t))
        })
    }

    /// One key a node, until a mixed table holds some of them. Returns
    /// the number of nodes.
    fn fill(db: &mut Store, c: &mut C) -> u32 {
        fill_as(db, c, 0)
    }

    /// [`fill`], by nodes whose ids are `above` higher.
    fn fill_as(db: &mut Store, c: &mut C, above: u32) -> u32 {
        for node in 1..40 {
            let k = key(node as usize);
            let v = format!("n{:04}", node + above);
            block_on(db.put(&k, v.as_bytes())).unwrap();
            seal(db, c, node + above, 1000 + u64::from(node));
            if find_mixed(db).is_some_and(|(_, t)| t.entry_count >= 4) {
                return node;
            }
        }
        panic!("nothing mixed");
    }

    /// `u32::MAX` marks a mixed table, so no node may have it, and a mixed
    /// table's origins are not a stamp's to change.
    #[test]
    fn the_mixed_mark_is_no_nodes_id() {
        let cfg = Config::whole_device(S::<Dev>::MIN_DEVICE_BLOCKS).with_node_id(MIXED_NODE);
        assert_eq!(
            block_on(S::new(Dev::new(), cfg).open()).map(drop),
            Err(Error::BadConfig)
        );

        let (mut db, mut c) = (open(), Box::new(C::new()));
        block_on(db.put(b"a", b"v")).unwrap();
        block_on(db.flush()).unwrap();
        let id = db.tables(0).unwrap()[0].id;
        let refused = block_on(db.stamp_table(id, MIXED_NODE, 5));
        assert!(
            matches!(refused, Err(Error::StampConflict { .. })),
            "{refused:?}"
        );
        assert!(block_on(db.stamp_table(id, 1, 5)).unwrap());

        fill(&mut db, &mut c);
        let t = find_mixed(&db).unwrap().1;
        for node in [1, MIXED_NODE] {
            let refused = block_on(db.stamp_table(t.id, node, t.seal_wall + 1));
            assert!(
                matches!(refused, Err(Error::StampConflict { .. })),
                "{refused:?}"
            );
        }
    }

    /// A tombstone set the merge cannot track at once (twelve ranges, each
    /// newer one shorter) still hides every key it covers for good.
    #[test]
    fn a_staircase_of_range_deletes_is_applied_whole() {
        let (mut db, mut c) = (open(), Box::new(C::new()));
        for i in 0..30 {
            block_on(db.put(&key(100 + i), b"old")).unwrap();
        }
        seal(&mut db, &mut c, 1, 900);
        for i in 0..12 {
            block_on(db.delete_range(&key(100), &key(127 - 2 * i))).unwrap();
        }
        seal(&mut db, &mut c, 2, 901);
        fill(&mut db, &mut c);
        for more in 40..60 {
            block_on(db.put(&key(more), b"v")).unwrap();
            seal(&mut db, &mut c, as_id(more), 2000 + more as u64);
        }
        let rdels: u32 = db.manifest().tables().iter().map(|t| t.rdel_blocks).sum();
        assert_eq!(rdels, 0, "the tombstones went");
        for i in 0..30 {
            let want = (i >= 27).then(|| b"old".to_vec());
            assert_eq!(get(&db, &key(100 + i)), want, "key {i}");
        }
    }

    /// A mixed table leaves for the archive and comes back, here or in
    /// another store, with every entry's origin: a node's own later write
    /// and a foreign newer one win over it, an older one does not.
    #[test]
    fn a_mixed_table_ships_with_its_origins() {
        let (mut db, mut c) = (open(), Box::new(C::new()));
        fill(&mut db, &mut c);
        let (level, t) = find_mixed(&db).unwrap();
        let held: Vec<usize> = (1..40)
            .filter(|&n| {
                t.first_key.as_slice() <= &key(n)[..] && &key(n)[..] <= t.last_key.as_slice()
            })
            .filter(|&n| get(&db, &key(n)).is_some())
            .collect();
        let plan = db.archive_plan(level, t.id).unwrap();
        let base = plan.table.first_block;

        // A replica that holds, for each key, an older or a newer write.
        let (mut to, mut tc) = (open(), Box::new(C::new()));
        for (i, &n) in held.iter().enumerate() {
            block_on(to.put(&key(n), b"replica")).unwrap();
            // The entry's wall is `1000 + n`, whatever the table's is.
            let wall = if i % 2 == 0 { 999 + n } else { 1001 + n };
            seal(&mut to, &mut tc, 500 + as_id(n), wall as u64);
        }
        let mut attached = block_on(to.ingest_table(&plan.sealed(), db.device(), base));
        if matches!(attached, Err(Error::NeedsCompaction | Error::RegionFull)) {
            to.request_compaction(0).unwrap();
            settle(&mut to, &mut tc).unwrap();
            attached = block_on(to.ingest_table(&plan.sealed(), db.device(), base));
        }
        assert!(attached.unwrap().attached);
        let check = |to: &Store| {
            for (i, &n) in held.iter().enumerate() {
                let want = if i % 2 == 0 {
                    format!("n{n:04}")
                } else {
                    "replica".into()
                };
                assert_eq!(get(to, &key(n)), Some(want.into_bytes()), "key {n}");
            }
        };
        to.check_invariants().unwrap();
        check(&to);
        to.request_compaction(0).unwrap();
        settle(&mut to, &mut tc).unwrap();
        check(&to);
        // Back where it came from, after it left.
        assert!(block_on(db.archive_commit(level, t.id)).unwrap());
        for &n in &held {
            assert_eq!(get(&db, &key(n)), None, "key {n}");
        }
    }

    /// Two stores' mixed tables can agree on every descriptor field and
    /// hold other nodes' versions: only one with the same content is a
    /// retry.
    #[test]
    fn mixed_tables_of_two_stores_with_one_descriptor_both_attach() {
        let ship = |to: &mut Store, from: &Store| {
            let (level, t) = find_mixed(from).unwrap();
            let plan = from.archive_plan(level, t.id).unwrap();
            let base = plan.table.first_block;
            block_on(to.ingest_table(&plan.sealed(), from.device(), base)).unwrap()
        };
        let (mut low, mut high) = (open(), open());
        fill_as(&mut low, &mut Box::new(C::new()), 0);
        fill_as(&mut high, &mut Box::new(C::new()), 1000);
        let (a, b) = (find_mixed(&low).unwrap().1, find_mixed(&high).unwrap().1);
        assert_eq!(
            (
                a.first_key,
                a.last_key,
                a.block_count,
                a.max_seq,
                a.seal_wall
            ),
            (
                b.first_key,
                b.last_key,
                b.block_count,
                b.max_seq,
                b.seal_wall
            ),
        );
        let mut to = open();
        let first = ship(&mut to, &low);
        let second = ship(&mut to, &high);
        assert!(first.attached && second.attached);
        for (from, id) in [(&low, first.id), (&high, second.id)] {
            let again = ship(&mut to, from);
            assert_eq!((again.id, again.attached), (id, false));
        }
        assert_eq!(
            get(&to, a.first_key.as_slice()),
            get(&high, a.first_key.as_slice())
        );
        to.check_invariants().unwrap();
    }

    /// A mixed table brings a store its own node's later write, while the
    /// memtable holds an earlier one: every read takes the later.
    #[test]
    fn a_mixed_table_can_be_newer_than_the_memtable() {
        let mut db = open();
        fill(&mut db, &mut Box::new(C::new()));
        let (level, t) = find_mixed(&db).unwrap();
        let k = t.last_key.as_slice();
        let want = get(&db, k).unwrap();
        let node: u32 = core::str::from_utf8(&want[1..]).unwrap().parse().unwrap();
        let mut own = open_as(node);
        assert_eq!(block_on(own.put(k, b"early")).unwrap(), 1);
        let plan = db.archive_plan(level, t.id).unwrap();
        let base = plan.table.first_block;
        block_on(own.ingest_table(&plan.sealed(), db.device(), base)).unwrap();
        assert_eq!(get(&own, k), Some(want.clone()), "get");
        let mut v = [0u8; VAL];
        let mut probe = MemProbe::<KEY, VAL>::new();
        own.probe_memtable_into(k, u64::MAX, &mut probe).unwrap();
        let manifest = *own.manifest();
        let tables =
            horton::TableView::<_, 4096, 16, 24, 4, 2, 256>::new(own.device(), &manifest, None);
        let n = block_on(tables.resolve(&probe, &mut ReadScratch::new(), &mut v, 0));
        assert_eq!(n.unwrap().map(|n| &v[..n]), Some(&want[..]), "detached");
        let mut kb = [0u8; KEY];
        let mut scan = Scan::new(&own);
        block_on(scan.seek(k, None, u64::MAX)).unwrap();
        let (_, n) = block_on(scan.next(&mut kb, &mut v)).unwrap().unwrap();
        assert_eq!(v[..n], want[..], "scan");
        let mut scan = RevScan::new(&own);
        block_on(scan.seek_prev(k, None, u64::MAX)).unwrap();
        let (_, n) = block_on(scan.prev(&mut kb, &mut v)).unwrap().unwrap();
        assert_eq!(v[..n], want[..], "reverse scan");
    }

    /// A fresh primary's one table, after `skip` earlier writes.
    fn primary(node: u32, wall: u64, skip: usize, does: &Does, at: &[u8]) -> Store {
        let mut db = open_as(node);
        for _ in 0..skip {
            block_on(db.put(at, b"skipped")).unwrap();
        }
        match does {
            Does::Put(v) => block_on(db.put(at, v.as_bytes())),
            Does::Delete => block_on(db.delete(at)),
            Does::DeleteTo(end) => block_on(db.delete_range(at, end)),
        }
        .unwrap();
        block_on(db.flush()).unwrap();
        let id = db.tables(0).unwrap()[0].id;
        assert!(block_on(db.stamp_table(id, node, wall)).unwrap());
        db
    }

    /// Ships `from`'s level 0 table; false when the replica has no room.
    fn deliver(to: &mut Store, c: &mut C, from: &Store) -> bool {
        let plan = from.archive_plan(0, from.tables(0).unwrap()[0].id).unwrap();
        let base = plan.table.first_block;
        for _ in 0..2 {
            match block_on(to.ingest_table(&plan.sealed(), from.device(), base)) {
                Ok(_) => return true,
                Err(Error::NeedsCompaction | Error::RegionFull) => match settle(to, c) {
                    Ok(()) | Err(Error::RegionFull) => {}
                    Err(e) => panic!("compact: {e:?}"),
                },
                Err(e) => panic!("ingest: {e:?}"),
            }
        }
        false
    }

    fn put(v: &str) -> Does {
        Does::Put(v.into())
    }

    fn scan_one(db: &Store, k: &[u8]) -> Option<Vec<u8>> {
        let (mut kb, mut v) = ([0u8; KEY], [0u8; VAL]);
        let mut scan = Scan::new(db);
        block_on(scan.seek(k, None, u64::MAX)).unwrap();
        let hit = block_on(scan.next(&mut kb, &mut v)).unwrap();
        hit.filter(|&(n, _)| kb[..n] == *k)
            .map(|(_, n)| v[..n].to_vec())
    }

    /// The memtable outranks other nodes only while it holds its node's
    /// newest version. An ingested later one, with a table's wall, may
    /// lose to them, whatever their ids and sequences.
    #[test]
    fn a_superseded_memtable_does_not_outrank_other_nodes() {
        for other in [1, 3] {
            for (wall, want) in [(800, "own"), (1000, "other")] {
                let (mut db, mut c) = (open_as(2), Box::new(C::new()));
                for _ in 0..3 {
                    block_on(db.put(b"k", b"early")).unwrap();
                }
                assert!(deliver(
                    &mut db,
                    &mut c,
                    &primary(2, 900, 5, &put("own"), b"k")
                ));
                assert!(deliver(
                    &mut db,
                    &mut c,
                    &primary(other, wall, 0, &put("other"), b"k")
                ));
                let want = Some(want.as_bytes().to_vec());
                assert_eq!(get(&db, b"k"), want, "get, node {other} at {wall}");
                assert_eq!(scan_one(&db, b"k"), want, "scan, node {other} at {wall}");
            }
        }
    }

    /// While the memtable holds an older version of the store's own node,
    /// a mix may not drop what hides it: a range tombstone, or a later
    /// version of the node that loses to another's.
    #[test]
    fn a_mix_does_not_uncover_the_memtable() {
        for hides_all in [true, false] {
            let (mut db, mut c) = (open_as(2), Box::new(C::new()));
            block_on(db.put(b"k000", b"early")).unwrap();
            let want = if hides_all {
                let rdel = Does::DeleteTo(b"k001".to_vec());
                assert!(deliver(
                    &mut db,
                    &mut c,
                    &primary(2, 900, 3, &rdel, b"k000")
                ));
                None
            } else {
                assert!(deliver(
                    &mut db,
                    &mut c,
                    &primary(2, 900, 3, &put("own"), b"k000")
                ));
                assert!(deliver(
                    &mut db,
                    &mut c,
                    &primary(3, 950, 0, &put("other"), b"k000")
                ));
                Some(b"other".to_vec())
            };
            for node in 10..60 {
                let from = primary(as_id(node), 1000 + node as u64, 0, &put("v"), &key(node));
                let more = deliver(&mut db, &mut c, &from);
                assert_eq!(get(&db, b"k000"), want, "node {node}");
                assert_eq!(scan_one(&db, b"k000"), want, "node {node}");
                if !more {
                    break;
                }
            }
        }
    }

    /// A snapshot that sees one node's version and not the other's keeps
    /// the two from mixing, and says so; releasing it lets them.
    #[test]
    fn a_snapshot_between_two_nodes_versions_holds_the_mix_back() {
        let (mut db, mut c) = (open(), Box::new(C::new()));
        block_on(db.put(b"k", b"one")).unwrap();
        seal(&mut db, &mut c, 1, 900);
        let snap = db.snapshot().unwrap();
        block_on(db.put(b"k", b"two")).unwrap();
        seal(&mut db, &mut c, 2, 901);
        let mut full = false;
        for node in 3..40 {
            block_on(db.put(&key(node), b"v")).unwrap();
            let done = block_on(db.flush()).and_then(|()| {
                let id = db.tables(0).unwrap().last().unwrap().id;
                block_on(db.stamp_table(id, as_id(node), 1000 + node as u64)).unwrap();
                settle(&mut db, &mut c)
            });
            let mut v = [0u8; VAL];
            assert_eq!(block_on(db.get_at(b"k", &mut v, snap)).unwrap(), Some(3));
            assert_eq!(&v[..3], b"one");
            assert_eq!(get(&db, b"k").unwrap(), b"two");
            if done.is_err() {
                assert_eq!(done, Err(Error::RegionFull));
                full = true;
                break;
            }
        }
        assert!(full, "the versions mixed under a snapshot");
        db.release_snapshot(snap);
        settle(&mut db, &mut c).unwrap();
        for node in 40..80 {
            block_on(db.put(&key(node), b"v")).unwrap();
            seal(&mut db, &mut c, as_id(node), 1000 + node as u64);
        }
        assert_eq!(get(&db, b"k").unwrap(), b"two");
    }
}
