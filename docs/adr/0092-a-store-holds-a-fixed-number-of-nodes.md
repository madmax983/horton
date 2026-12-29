# ADR-0092: A store holds a fixed number of nodes, and says so

Status: Accepted (2026-12-28)

Index: `Db::MAX_NODES` (`levels × tables_per_level − 3`): each node keeps a table slot for good, so `ingest_table` refuses a node past it with `Error::TooManyNodes`, which also replaces `RegionFull` in a store already past it (issue #127); merging across nodes is not taken; format unchanged

## Context

Compaction jobs are pure-node, so that a table's one origin stays true
for all its entries (ADR-0067). Two nodes' tables therefore never merge,
and each node a store holds keeps at least one table slot for good, even
with one key in it. Flush and ingest also leave compaction a reserve of
two slots. A store with tables of `levels × tables_per_level − 2` nodes
has no slot a flush may take, and no compaction can free one.

Issue #127 reached that with two nodes and three one-byte values on a
4-slot shape, and with 14 nodes at the default one. The store answered
`RegionFull` for good. That error's remedies are to delete, to archive
or to grow the region. The slot count is the shape's, so a bigger region
did nothing; the tombstones of a delete could not be flushed; only
archiving worked. No document named the limit.

## Decision

- **`Db::MAX_NODES`** is the most nodes a store can hold and still take a
  flush: `levels × tables_per_level − 3` (the reserve, and the slot the
  flush takes), at least 1. With one level nothing compacts, no reserve
  is kept, and it is the slot count. `model::model_max_nodes` states it;
  a test checks it against the flush rule for every slot count.
- **`ingest_table` refuses a table that would bring the store past it**,
  with `Error::TooManyNodes { nodes, max }`, before it copies anything.
  The nodes the replica already holds keep shipping. A retry of an
  attached table is still recognised first.
- **In a store past the ceiling, `TooManyNodes` replaces `RegionFull`**
  wherever flush, ingest or `compact_step` would return it. The nodes'
  tables alone then leave flush no slot, so that is the cause, and the
  error names the remedy that works: archive every table of a node, or
  build with a larger shape. `NeedsCompaction` still comes first while
  compaction has work.
- **`stamp_table` is not refused.** The table already holds its slot and
  counts as a node (node 0) before the stamp. Refusing would free
  nothing and leave its versions ranked below every stamped table.

```mermaid
flowchart TD
    I["ingest_table"] --> R{"already attached?"}
    R -->|yes| Same["Ok, attached: false"]
    R -->|no| N{"nodes with this one > MAX_NODES?"}
    N -->|yes| T["TooManyNodes"]
    N -->|no| S{"slot beyond the reserve?"}
    S -->|yes| Ok["attach"]
    S -->|no| P{"compaction pending?"}
    P -->|yes| C["NeedsCompaction"]
    P -->|no| F["RegionFull"]
```

## Not done

- **Merging tables of different nodes**, which would remove the ceiling.
  A merged table needs an origin per entry: with one origin for all, an
  entry takes the other node's rank, and a table shipped late can then
  win or lose wrongly. That is a format change, and it reaches the read
  path, the drop gates and the ingest descriptor. ADR-0067 declined it
  for the conflation gap, and it stays the way to lift this ceiling.
- **Refusing a flush that adds a node.** A host that stamps each table
  after its flush holds node 0 only in between; at the ceiling that
  flush is legitimate.
- **Counting the replica's own node at ingest** before it has a table. A
  replica that never writes locally would lose a primary for nothing.

## Consequences

- A replica stops at the ceiling with an error it can act on and still
  takes the tables of the nodes it has (`tests/node_ceiling.rs`, four
  shapes).
- The ceiling stands: a 4-slot shape holds one node. A replica at the
  ceiling that then flushes local writes of its own passes it, and gets
  `TooManyNodes` until a node is archived. Leave a node for it.
- Each node below the ceiling still takes a slot from the space the
  others' live data can use, so a store near it can be `RegionFull` with
  little data.
- A host that archives on `RegionFull` must do so on `TooManyNodes` too,
  if it holds several nodes.
- The count is a pass over at most 64 table records in RAM, on an ingest
  and on the error path only.

## References

- SPEC §4.9 (archive and ingest), §6 (errors)
- `docs/tiered-sweeper.md` §7
- Issue #127; ADR-0067 (pure-node levels), ADR-0013 (errors name their
  remedy), ADR-0064 (the region-size ceiling)
