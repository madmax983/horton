### Fixed

- **A smaller memtable no longer locks out a store with unflushed
  writes** (issue #147, ADR-0085). After an update that lowered
  `memtable_entries` or `memtable_arena`, a log holding more than the
  new memtable made `open()` return `CorruptWal`, whose documented
  remedy is to erase the store. `open()` now writes such a log to one
  level-0 table, in one manifest commit. If that table has no room,
  `open()` returns `NeedsCompaction`, and `compact_step` runs on the
  closed handle to make some. A log holding a value longer than a
  lowered `val_max` is reported as `ValueTooLarge`, not `CorruptWal`.
  Peak RAM and the format are unchanged.
