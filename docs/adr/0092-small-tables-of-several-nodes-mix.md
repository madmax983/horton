# ADR-0092: Under region pressure, small tables of several nodes merge

Status: Accepted (2026-12-30)

Index: Under region pressure, bottom tables of several nodes merge into mixed tables, whose entries each name their own origin (12 bytes); before, each node kept a table slot for good and a store wedged at `levels × tables_per_level − 2` nodes (issue #127)

## Context

A table has one origin, `(node_id, seal_wall)`, so a compaction job took
tables of one node only (ADR-0067). A node's last table could then merge
with nothing. It kept its slot for good, even for one key.

Compaction keeps two slots free. Once `levels × tables_per_level − 2`
nodes had a table, `flush()` answered `RegionFull` for ever: at 2 nodes
in a 4 × 1 shape, at 14 in the default one. None of the remedies the
error named helped. The region had room, but no slot: a larger device
makes larger slots, and there was nothing to delete.

The first plan was a documented cap on the number of nodes, with an
error of its own. Mark chose to remove the limit instead (2026-12-29),
and accepted a format change and more bytes on flash for it.

## Decision

**A table may be mixed.** Its entries come from several nodes, and each
ends in its own origin. Its `TableRef` has `node_id = MIXED_NODE`
(`u32::MAX`) and the greatest wall of its versions as `seal_wall`.

```mermaid
flowchart LR
    subgraph before["Bottom level, no slot free"]
      a["node 1: a"]
      b["node 2: b"]
      c["node 3: c"]
    end
    subgraph after["After one job"]
      m["mixed: a (1), b (2), c (3)"]
      f1["free"]
      f2["free"]
    end
    before -->|"compact_step"| after
```

**The format.** A data entry of a mixed table has bit 7 of its `op` byte
set and ends in `node u32 | wall u64`, after the value and any expiry. A
mixed table's footer has the magic `hrtmix05`. Tables of one node are
written byte for byte as before, so a store with one node pays nothing.
Mixed tables occur only under a manifest of format `hrtman12`
(ADR-0086), which no released version reads, so no version misreads one.
An older image that holds a table stamped with node `u32::MAX` is
refused (`CorruptManifest`).

**When.** Only under region pressure (flush is down to the compaction
reserve), only in the bottom level, and only where it can free a slot:
tables under three quarters of a slot, and tables that overlap a mixed
one. The levels above are drained first. A store that never runs out of
slots never mixes. The job runs alone, as a requested one does.

**Mixed tables are a node of their own to the level rules.** They are
disjoint and in key order in a level, other nodes' tables may overlap
them, and later merges of mixed tables are ordinary jobs of that node. A
mix job treats the bottom level's mixed tables as the level below its
sources. It turns tables of one node into mixed ones and nothing does
the reverse, so the chain of jobs ends.

**One node's versions of a key.** A mixed table holds versions of a key
from one node only: the winner's, by the rule every read follows
(ADR-0094). The others can win no live read again. Reads and scans look
a key up once in a mixed table and rank what they find by the entry's
own origin.

**Range tombstones are applied, not stored.** A mixed table has none. A
table with range tombstones joins a mix job when they can go with it:
the job applies them to the mixed tables it merges, every live snapshot
sees them, and no other table in their range is older. The table with
the least `(seal_wall, node_id)` in a range qualifies first, then the
next. A job takes one such table at a time.

**Point tombstones** go as they did, but a mixed table outside the job
may hold any node's versions, so it is always looked in for the key
(ADR-0070), and a job that writes mixed tables looks in every table.

## Consequences

- A store holds any number of nodes. `tests/node_mixing.rs` runs
  over a hundred nodes through four slots against a model. The issue's
  reproduction passes at every region size.
- An entry in a mixed table takes 12 bytes more. With 16-byte keys and
  values that is about a quarter more; under pressure, small tables that
  share a slot save far more than that.
- Mixing rewrites bottom tables under pressure, so such a store wears
  its flash more than one with free slots. More `tables_per_level` still
  helps a store with many nodes.
- `MIXED_NODE` is no node's id: `open()` answers `BadConfig` for it, and
  `stamp_table` `StampConflict`. A mixed table takes no stamp.
- **Stamp every table.** One without a wall cannot mix, since its
  entries would have none to name.
- A live snapshot can hold a mix back: if two nodes wrote a key and the
  snapshot sees only one of the versions, or if a range tombstone is
  newer than the snapshot. `compact_step` then returns `RegionFull`
  until the snapshot is released.
- So can the memtable, in a store that ingested later writes of its own
  node: a mix may not drop what hides an older version there. Flushing
  the memtable ends that.
- A merge that drops the losing nodes' versions can change a later read
  only where a node's walls run backwards, as any merge could
  (ADR-0094).
- The conflation gap of ADR-0067 stays for tables of one node, whose
  versions still share the greatest wall of a merge. A version keeps the
  wall it had when it was mixed.
- A shape whose largest entry leaves no 12 bytes free in a block, or
  with one level, does not mix. Such a store keeps the old limit.
- Archives carry mixed tables, and `ingest_table` takes them with their
  origins. An older build refuses the footer. The descriptor of a mixed
  table names no node, so two stores' tables can share one: `ingest_table`
  compares the data blocks before it calls a delivery a retry.

## Alternatives

- **A cap on nodes** with an error that names it: the store stays small
  and the format unchanged, but a fleet larger than the cap has no way
  on. Mark decided against it.
- **An origin in every entry of every table:** also closes the
  conflation gap, but every single-node store pays 12 bytes an entry for
  nothing.
- **Every node's versions of a key in one mixed table:** a snapshot
  would never hold a mix back, but each lookup and scan step would have
  to rank a run of versions within one table.
- **Range tombstones with origins in mixed tables:** one key could then
  be covered by several nodes' tombstones in one table, which every read
  would have to rank. Applying them needs no format and no read change.

## References

- SPEC §4.4 (tables), §4.5 (manifest), §4.7 (compaction)
- `docs/tiered-sweeper.md` §7
- ADR-0067, ADR-0070, ADR-0076, ADR-0086, ADR-0094
- Issue #127
