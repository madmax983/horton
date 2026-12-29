### Fixed

- **A wall stamped while compaction reads the table is no longer lost**
  (issue #135). A job took its outputs' `seal_wall` from its inputs once,
  at the start. A `stamp_table` that landed later returned `Ok(true)` and
  reads reflected it, but the job's outputs kept the old wall, so an
  older value from another node won the read afterwards. A job now reads
  the walls again before each commit, the stamp also raises the wall of
  outputs that already hold some of the table's versions, and a
  tombstone whose wall may still rise is kept wherever another node's
  table holds a key it covers. Single-node stores are unaffected
  (ADR-0076, `tests/stamp_mid_compaction.rs`). Format unchanged.
