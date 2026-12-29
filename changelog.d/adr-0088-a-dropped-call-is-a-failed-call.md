### Fixed

- **A `Db` call dropped at a device wait** (a timeout, or the losing arm
  of a `select`, over a `BlockDevice` that returns `Pending`) no longer
  loses acknowledged writes. After a dropped `put`, the next write took
  the same sequence number and was rejected at the next open; a dropped
  `compact_step` run again could commit a corrupt table; a flush after a
  dropped `flush` could overwrite a table that the manifest on the device
  named. A dropped call now leaves what a call that failed with a device
  error leaves, and the next call cleans up. A dropped `compact_step` or
  `merge_detached` gives up the job's uncommitted output. `BlockDevice`
  documents what it owes a caller that stops polling (issue #141,
  ADR-0088, `tests/dropped_call.rs`). Format unchanged.
