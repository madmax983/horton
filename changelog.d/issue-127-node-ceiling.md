### Added

- **`Db::MAX_NODES` and `Error::TooManyNodes { nodes, max }`** (issue
  #127, ADR-0092): how many nodes' tables a store of a shape can hold,
  `levels × tables_per_level − 3`, and the error for passing it.

### Fixed

- **One primary too many no longer wedges a replica** (issue #127,
  ADR-0092). Compaction never merges two nodes' tables, so each node
  keeps a table slot for good; at `levels × tables_per_level − 2` nodes
  (14 at the defaults, 2 on a 4-slot shape) no flush or ingest found a
  slot again, and `RegionFull` named remedies that do nothing there.
  `ingest_table` now refuses a node past `MAX_NODES` with
  `TooManyNodes` before it takes the slot. A store that passes the
  ceiling through `stamp_table` or its own flushes gets `TooManyNodes`
  where it got `RegionFull`; archiving a node's tables recovers it. The
  ceiling itself stands. Format unchanged.
