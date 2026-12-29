//! Issue #171 (ADR-0094): one key written by several nodes has one winner,
//! whatever order the tables came in and whichever read asks.
//!
//! Within a node the higher sequence wins; across nodes the later wall.
//! When a node's older version carries the later wall (its clock stepped
//! back, or a merge raised the table's wall) the two rules form a cycle,
//! and a running winner depended on the order the tables were visited.
//! Now each node's newest version is found first, and those are compared.

mod common;

use common::{Lcg, MemDevice, TestDb, block_on, test_config};
use horton::{Error, MemProbe, ReadScratch, RevScan, Scan};

type Db = TestDb<MemDevice<4096>>;

/// What a table does to the key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Does {
    Put(u8),
    Delete,
    DeleteRange,
}

/// One table: its node, its wall, and its version of the key. Tables are
/// written in order, so a later one has the higher sequence.
type Table = (u32, u64, Does);

fn build(tables: &[Table]) -> Box<Db> {
    let mut db = Box::new(Db::new(MemDevice::new(), test_config()));
    block_on(db.open()).unwrap();
    for &(node, wall, does) in tables {
        write(&mut db, does);
        block_on(db.flush()).unwrap();
        let id = db.tables(0).unwrap().iter().map(|t| t.id).max().unwrap();
        assert!(block_on(db.stamp_table(id, node, wall)).unwrap());
    }
    db
}

fn write(db: &mut Db, does: Does) {
    match does {
        Does::Put(v) => block_on(db.put(b"k", &[v])),
        Does::Delete => block_on(db.delete(b"k")),
        Does::DeleteRange => block_on(db.delete_range(b"j", b"l")),
    }
    .unwrap();
}

/// The key as of `view`, by every read path, which must agree.
fn read(db: &Db, view: u64) -> Option<u8> {
    let mut key = [0u8; 256];
    let mut value = [0u8; 1024];
    let got = block_on(db.get_at(b"k", &mut value, view))
        .unwrap()
        .map(|_| value[0]);
    let mut scan = Scan::new(db);
    block_on(scan.seek(b"", None, view)).unwrap();
    let forward = block_on(scan.next(&mut key, &mut value))
        .unwrap()
        .map(|_| value[0]);
    assert_eq!(forward, got, "a scan and a get differ");
    let mut scan = RevScan::new(db);
    block_on(scan.seek_prev(b"", None, view)).unwrap();
    let reverse = block_on(scan.prev(&mut key, &mut value))
        .unwrap()
        .map(|_| value[0]);
    assert_eq!(reverse, got, "a reverse scan and a get differ");
    // The detached read, over a copy of the manifest.
    let mut probe = MemProbe::<256, 1024>::new();
    db.probe_memtable_into(b"k", view, &mut probe).unwrap();
    let manifest = *db.manifest();
    let tables =
        horton::TableView::<_, 4096, 256, 1024, 7, 4, 1024>::new(db.device(), &manifest, None);
    let detached = block_on(tables.resolve(&probe, &mut ReadScratch::new(), &mut value, 0))
        .unwrap()
        .map(|_| value[0]);
    assert_eq!(detached, got, "a detached read and a get differ");
    got
}

/// The rule, stated plainly: each node's last table, then the greatest
/// `(wall, node)`.
fn winner(tables: &[Table]) -> Option<u8> {
    let last_of_node = tables
        .iter()
        .enumerate()
        .filter(|(i, t)| tables[i + 1..].iter().all(|u| u.0 != t.0))
        .map(|(_, t)| *t);
    match last_of_node.max_by_key(|t| (t.1, t.0))?.2 {
        Does::Put(v) => Some(v),
        Does::Delete | Does::DeleteRange => None,
    }
}

/// The issue's three tables, in the orders that disagreed. B is node 1's
/// newest version in all three, so C wins.
#[test]
fn a_clock_that_steps_back_leaves_one_winner() {
    let a = (1, 100, Does::Put(b'a'));
    let b = (1, 50, Does::Put(b'b'));
    let c = (2, 70, Does::Put(b'c'));
    for tables in [[a, b, c], [a, c, b], [c, a, b]] {
        assert_eq!(read(&build(&tables), u64::MAX), Some(b'c'), "{tables:?}");
    }
}

/// Every mix of three tables over two nodes, three walls and the three
/// kinds of write, against the rule.
#[test]
fn every_three_tables_match_the_rule() {
    let all: Vec<Table> = [1, 2]
        .into_iter()
        .flat_map(|n| [50, 70, 100].map(|w| (n, w)))
        .flat_map(|(n, w)| [Does::Put(0), Does::Delete, Does::DeleteRange].map(|d| (n, w, d)))
        .collect();
    let named = |t: Table, v: u8| match t.2 {
        Does::Put(_) => (t.0, t.1, Does::Put(v)),
        _ => t,
    };
    for &x in &all {
        for &y in &all {
            for &z in &all {
                let tables = [named(x, b'x'), named(y, b'y'), named(z, b'z')];
                assert_eq!(
                    read(&build(&tables), u64::MAX),
                    winner(&tables),
                    "{tables:?}"
                );
            }
        }
    }
}

/// Four tables over three nodes, with a snapshot after each and an
/// unflushed write on top: a view sees the rule over the tables it can
/// see, and the memtable outranks them all.
#[test]
fn snapshots_and_the_memtable_follow_the_rule() {
    let mut rng = Lcg::new(0x171);
    for round in 0..300 {
        let tables: Vec<Table> = (0..4u8)
            .map(|i| {
                let node = 1 + u32::try_from(rng.next_bounded(3)).unwrap();
                let wall = [50, 70, 100][rng.next_bounded(3)];
                let does = match rng.next_bounded(4) {
                    0 => Does::Delete,
                    1 => Does::DeleteRange,
                    _ => Does::Put(b'a' + i),
                };
                (node, wall, does)
            })
            .collect();
        let mut db = build(&tables);
        for seen in 1..=tables.len() {
            let view = u64::try_from(seen).unwrap();
            assert_eq!(
                read(&db, view),
                winner(&tables[..seen]),
                "{round}: {tables:?} at {view}"
            );
        }
        let (does, want) = match rng.next_bounded(3) {
            0 => (Does::Delete, None),
            1 => (Does::DeleteRange, None),
            _ => (Does::Put(b'm'), Some(b'm')),
        };
        write(&mut db, does);
        assert_eq!(
            read(&db, u64::MAX),
            want,
            "{round}: {tables:?} then {does:?}"
        );
    }
}

/// Node 1's newest version is a plain value that loses to node 2's
/// delete. Its older one, with the later wall, would beat that delete:
/// archiving the newest one would bring the key back.
#[test]
fn an_archive_does_not_uncover_a_nodes_older_version() {
    let mut db = build(&[
        (1, 100, Does::Put(b'a')),
        (1, 50, Does::Put(b'b')),
        (2, 70, Does::Delete),
    ]);
    assert_eq!(read(&db, u64::MAX), None);
    let id = db.tables(0).unwrap()[1].id;
    assert_eq!(
        block_on(db.archive_commit(0, id)),
        Err(Error::WouldResurrect { table: id })
    );
    assert_eq!(read(&db, u64::MAX), None);
}
