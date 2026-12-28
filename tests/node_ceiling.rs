//! Each node keeps at least one table slot for good, so a shape holds a
//! fixed number of nodes: `Db::MAX_NODES` (issue #127, ADR-0092).
//!
//! Compaction jobs are pure-node (ADR-0067). Once a store held tables of
//! `levels * tables_per_level - 2` nodes, flush found only the compaction
//! reserve free and answered `RegionFull` for good, whose remedies (a
//! bigger region, deletes) do nothing here. Now `ingest_table` refuses
//! the node that would pass the ceiling, before the store wedges, and a
//! store that passes it another way answers `TooManyNodes`.

mod common;

use common::{MemDevice, block_on};
use horton::{Config, Error};

/// The tests for one shape. `$max` is the ceiling, written out so a
/// change of the formula shows.
macro_rules! shape {
    ($name:ident, $max:literal, levels: $l:literal, tables_per_level: $t:literal, compaction_cursors: $c:literal) => {
        mod $name {
            use super::*;

            horton::db_types! {
                block: 4096, key_max: 16, val_max: 16,
                levels: $l, tables_per_level: $t, compaction_cursors: $c;
                type Db = S;
                type Compaction = C;
            }

            type Store = Box<S<MemDevice<4096>>>;

            const MAX: u32 = S::<MemDevice<4096>>::MAX_NODES;

            fn open(mult: u64, node: u32) -> Store {
                let blocks = S::<MemDevice<4096>>::MIN_DEVICE_BLOCKS * mult;
                let mut db = Box::new(S::new(
                    MemDevice::<4096>::new(),
                    Config::whole_device(blocks).with_node_id(node),
                ));
                block_on(db.open()).unwrap();
                db
            }

            fn settle(db: &mut Store, c: &mut C) {
                while db.compaction_pending() {
                    if block_on(db.compact_step(c)).is_err() {
                        break;
                    }
                }
            }

            /// `flush`, with the README recovery when it fails.
            fn flush(db: &mut Store, c: &mut C) -> Result<(), Error<core::convert::Infallible>> {
                if block_on(db.flush()).is_ok() {
                    return Ok(());
                }
                db.request_compaction(0).unwrap();
                settle(db, c);
                block_on(db.flush()).map_err(|e| match e {
                    Error::TooManyNodes { nodes, max } => Error::TooManyNodes { nodes, max },
                    e => panic!("flush: {e:?}"),
                })
            }

            /// One key per seal, `nodes` nodes taking turns. Stops at the
            /// first flush that fails, with its key.
            fn fill(
                db: &mut Store,
                c: &mut C,
                nodes: u32,
                keys: u32,
            ) -> Result<(), (u32, Error<core::convert::Infallible>)> {
                for i in 0..keys {
                    block_on(db.put(&i.to_be_bytes(), b"v")).unwrap();
                    flush(db, c).map_err(|e| (i, e))?;
                    let id = db.level_tables(0).unwrap().last().unwrap().id;
                    let wall = 1000 + u64::from(i);
                    assert!(block_on(db.stamp_table(id, 1 + i % nodes, wall)).unwrap());
                    settle(db, c);
                    db.check_invariants().unwrap();
                }
                Ok(())
            }

            fn assert_reads(db: &Store, keys: u32) {
                let mut buf = [0u8; 16];
                for i in 0..keys {
                    let got = block_on(db.get(&i.to_be_bytes(), &mut buf)).unwrap();
                    assert_eq!(got, Some(1), "key {i}");
                }
            }

            /// Archives every table of `node`.
            fn archive_node(db: &mut Store, node: u32) {
                while let Some((level, id)) = (0..8).find_map(|l| {
                    let t = db.level_tables(l)?.iter().find(|t| t.node_id == node)?;
                    Some((l, t.id))
                }) {
                    assert!(block_on(db.archive_commit(level, id)).unwrap());
                }
            }

            #[test]
            fn as_many_nodes_as_the_ceiling_write_on() {
                assert_eq!(MAX, $max);
                let (mut db, mut c) = (open(1, 0), Box::new(C::new()));
                assert_eq!(fill(&mut db, &mut c, MAX, 100), Ok(()));
                assert_reads(&db, 100);
            }

            /// The issue's repro: the error names the cause at every
            /// region size, reads go on, and the remedy it names works.
            #[test]
            fn one_node_more_says_so_and_archiving_a_node_recovers() {
                for mult in [1, 2, 8] {
                    let (mut db, mut c) = (open(mult, 0), Box::new(C::new()));
                    let nodes = MAX + 1;
                    assert_eq!(
                        fill(&mut db, &mut c, nodes, 100),
                        Err((nodes, Error::TooManyNodes { nodes, max: MAX })),
                        "MIN_DEVICE_BLOCKS x {mult}"
                    );
                    assert!(!db.compaction_pending(), "no retry loop spins on it");
                    assert_reads(&db, nodes);
                    archive_node(&mut db, 1);
                    block_on(db.flush()).unwrap();
                    db.check_invariants().unwrap();
                }
            }

            /// Seals one key at a fresh primary `node` and ships the
            /// table to `replica`.
            fn ship(
                replica: &mut Store,
                c: &mut C,
                node: u32,
                key: u32,
            ) -> Result<horton::Ingested, Error<core::convert::Infallible>> {
                let mut primary = open(1, node);
                block_on(primary.put(&key.to_be_bytes(), b"v")).unwrap();
                block_on(primary.flush()).unwrap();
                let id = primary.level_tables(0).unwrap()[0].id;
                let wall = 1000 + u64::from(key);
                assert!(block_on(primary.stamp_table(id, node, wall)).unwrap());
                let plan = primary.archive_plan(0, id).unwrap();
                let base = plan.table.first_block;
                loop {
                    match block_on(replica.ingest_table(&plan.sealed(), primary.device(), base)) {
                        Ok(done) => return Ok(done),
                        Err(Error::NeedsCompaction) => settle(replica, c),
                        Err(Error::TooManyNodes { nodes, max }) => {
                            return Err(Error::TooManyNodes { nodes, max });
                        }
                        Err(e) => panic!("ingest: {e:?}"),
                    }
                }
            }

            /// Ingest refuses the node past the ceiling and changes
            /// nothing, so the nodes the replica holds keep shipping.
            #[test]
            fn a_replica_refuses_one_primary_too_many_and_keeps_the_rest() {
                let (mut db, mut c) = (open(1, 0), Box::new(C::new()));
                for node in 1..=MAX {
                    assert!(ship(&mut db, &mut c, node, node - 1).unwrap().attached);
                }
                let before = db.slot_stats();
                let refused = Err(Error::TooManyNodes {
                    nodes: MAX + 1,
                    max: MAX,
                });
                assert_eq!(ship(&mut db, &mut c, MAX + 1, 900), refused);
                assert_eq!(db.slot_stats(), before);
                // A retry of an attached table is still a retry.
                assert!(!ship(&mut db, &mut c, MAX, MAX - 1).unwrap().attached);
                for (key, node) in (MAX..60).zip((1..=MAX).cycle()) {
                    let done = ship(&mut db, &mut c, node, key).unwrap();
                    assert!(done.attached, "key {key}");
                    settle(&mut db, &mut c);
                    db.check_invariants().unwrap();
                }
                assert_reads(&db, 60);
                assert_eq!(ship(&mut db, &mut c, MAX + 1, 900), refused);
                // Archiving a node makes room for another.
                archive_node(&mut db, 1);
                assert!(ship(&mut db, &mut c, MAX + 1, 900).unwrap().attached);
                db.check_invariants().unwrap();
            }
        }
    };
}

shape!(four_by_one, 1, levels: 4, tables_per_level: 1, compaction_cursors: 2);
shape!(two_by_two, 1, levels: 2, tables_per_level: 2, compaction_cursors: 8);
shape!(four_by_two, 5, levels: 4, tables_per_level: 2, compaction_cursors: 8);
shape!(four_by_four, 13, levels: 4, tables_per_level: 4, compaction_cursors: 8);

mod one_level {
    use super::*;

    horton::db_types! {
        block: 4096, key_max: 16, val_max: 16, levels: 1, tables_per_level: 2;
        type Db = S;
    }

    /// One level never compacts, so its nodes share no reserve: every
    /// slot can hold a node, and a full store is `RegionFull` as ever.
    #[test]
    fn every_slot_can_hold_a_node() {
        type D = MemDevice<4096>;
        assert_eq!(S::<D>::MAX_NODES, 2);
        let blocks = S::<D>::MIN_DEVICE_BLOCKS;
        let mut db = Box::new(S::new(D::new(), Config::whole_device(blocks)));
        block_on(db.open()).unwrap();
        for i in 0..2u32 {
            block_on(db.put(&i.to_be_bytes(), b"v")).unwrap();
            block_on(db.flush()).unwrap();
            assert!(block_on(db.stamp_table(i, i + 1, 1000)).unwrap());
        }
        block_on(db.put(b"x", b"v")).unwrap();
        assert_eq!(block_on(db.flush()), Err(Error::RegionFull));
    }
}
