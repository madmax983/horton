### Fixed

- **A store with tables of many nodes no longer runs out of slots**
  (issue #127, ADR-0092). Each node kept a table slot for good, so at
  `levels × tables_per_level − 2` nodes every `flush()` failed with
  `RegionFull`, whatever the region size. Under region pressure,
  compaction now merges small bottom tables of several nodes into mixed
  tables. Tables must be stamped to take part, and a live snapshot can
  hold a merge back until it is released.

### Changed

- **Mixed tables are new in the format.** Each of their entries ends in
  its own origin (12 bytes), and their `TableRef::node_id` is the new
  `MIXED_NODE` (`u32::MAX`). Tables of one node are written as before.
- `u32::MAX` is no longer a node id: `open()` returns `BadConfig` for it,
  and `stamp_table` returns `StampConflict`.
