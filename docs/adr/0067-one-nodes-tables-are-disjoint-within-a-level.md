# ADR-0067: Only one node's tables are disjoint within a level; ingest gives tables local ids

Status: Accepted (2026-12-14)

## Context

A store can hold tables sealed by several primaries: a replica fed by
`ingest_table`, or a host running the sweeper's seal log, stamps each
table with `stamp_table(id, node, wall)`. Reads rank versions by
`(node, wall, seq)` (`src/version.rs`), and compaction jobs are
pure-node so that table-level origin stays a sound proxy. Snag session
#103 found two gaps in this, and one bug:

1. **Bug #102: interleaved nodes wedge the store.** A foreign table
   that overlapped a job's range *vetoed* the job, on the argument that
   "the foreign side drains down through its own selectable jobs, so
   the veto always clears" (`docs/tiered-sweeper.md` §7). At the bottom
   level there is nowhere left to drain. Two nodes writing interleaved
   keys (timestamps, UUIDs: the conflict-free case the design calls
   home turf) left one table per alternation of nodes across the key
   space. With 16 slots, 14 one-byte values filled the region for good:
   `RegionFull` from every recovery, and from a reopen. A range
   tombstone's exclusive end made adjacent node ranges "overlap" too,
   and the vetoes then formed a cycle across levels.
2. **Two primaries cannot ship to one replica.** Both number their
   first table 0, and `ingest_table` kept the source id, so the second
   ingest returned `IngestConflict { id: 0 }`.
3. **The conflation gap shows inside one store.** A merge gives its
   output the job's greatest wall, so a node's older range tombstone
   can come to outrank another node's newer put with no write between.

## Decision

**Below level 0, only the tables of one node must be disjoint.** A
level's invariant becomes: the tables of one origin node never overlap
and sit in key order. Tables of different nodes may overlap and
interleave. Nothing on the read path changes: a point read already
considers every table whose bounds cover the key and keeps the highest
version, and a scan already opens one cursor per overlapping table. The
compaction side changes:

```mermaid
flowchart LR
    subgraph before["Before: a foreign table vetoes"]
      a1["L3 n1 [0]"] --- b1["L3 n2 [1]"] --- a2["L3 n1 [2]"] --- b2["L3 n2 [3]"]
    end
    subgraph after["After: each node merges its own"]
      n1["L3 n1 [0..2]"]
      n2["L3 n2 [1..3]"]
    end
    before -->|request_compaction| after
```

- A job's **targets** are its node's tables at the target level that
  its range overlaps (`overlap_run` searches the node's tables). Other
  nodes' tables there stay where they are. The veto is gone.
- A job's **neighbours** (consolidation, and the bottom-level rewrite)
  are the node's next tables in key order, across other nodes' tables.
- A table **moves** down whole when no table of its node overlaps it
  below.
- **Placement** (`manifest::insert_position`, modelled by
  `model::model_insert_position`): a table joins a level before the
  first table that does not start below it, searched only between its
  own node's neighbours. A narrowing raises a first key and can leave
  the level as a whole out of first-key order; this rule never needs it
  in order, and in a level that is in order (every single-node level)
  it is the first-key position, so single-node stores lay out exactly
  as before. `view_level` (the encoded manifest) and
  `add_table_to_level` (the manifest in RAM) use the same rule.
- `check_invariants` checks the per-node rule; `model::model_level_ok`
  states it as a pure function for Verus to lift, with a property test
  that random inserts, narrowings and removals keep it.

The drop gates are unchanged. `outside_set` already counts every
overlapping table outside the job, foreign ones by `(wall, node)`, and
`is_bottommost_output` stays conservative: a foreign table below still
keeps the job's tombstones.

**`ingest_table` gives each copy a fresh local id** (Mark's call,
2026-12-14). Only the replica sees every primary, so it is the one
place ids can be kept unique without coordinating primaries. It now
returns `Ingested { id, attached }`. A live table that matches every
descriptor field but the id (keys, sequences, counts, origin) is a
retry: nothing is attached, and its id is returned. `IngestConflict`
had no remaining use and is removed.

**The conflation gap is documented, not closed.** The exact fix is a
per-entry origin in the table format; it costs bytes per entry on
firmware and a format change, for a gap that needs two nodes writing
the same key. `docs/tiered-sweeper.md` §7 now describes the in-store
case.

## Consequences

- The #102 shapes all write on: one key per seal from 2 and 4 nodes,
  3 to 12 keys per seal, interleaved and adjacent node ranges with
  range deletes, against an exact model with point reads and both scan
  directions (`tests/multi_node_levels.rs`). Each fails on 0.22.
- A read probes one table per node per level where node ranges
  interleave, instead of one per level. The bloom filter and version
  prune keep most probes off the device. A single-node store is
  unaffected.
- A node's merge across other nodes' tables raises its older entries'
  wall to the job's greatest. For keys no two nodes write this changes
  nothing; for colliding keys it is the documented conflation gap, now
  reachable from more merges.
- `ingest_table`'s return type changed (API break, pre-1.0), and a
  retry after the attached copy was compacted away attaches the table
  again, as it did before: its versions are already there, so reads do
  not change. (Corrected by ADR-0077: this fails when a later delete was
  merged away in between; issue #137.)
- `stamp_table` claims a legacy `(0, 0)` table in place, so below
  level 0 it now refuses (`StampConflict`) a claim that would make the
  table overlap the claiming node's tables in its level, or sit out of
  key order among them. Under global disjointness that could not
  happen. Claims at level 0, where a sweeper stamps fresh flushes, are
  unaffected. A claim also aborts any compaction job in flight, as an
  ingest does: the job chose its targets by the table's old node.
- No format change. A store with overlapping nodes' tables opens and
  reads the same in 0.22; 0.22's compaction vetoes those jobs as before.

## References

- SPEC §4.5 (manifest levels), §4.7 (compaction selection), §4.9
  (archive and ingest)
- `docs/tiered-sweeper.md` §2, §7
- Issue #102, Snag session report #103
- ADR-0005 (ingest grafts at L0), ADR-0053 (moves)
