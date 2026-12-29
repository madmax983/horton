### Fixed

- **Archiving a table that holds an expired value no longer brings an
  older value back** (issue #139). `archive_commit` reviewed only
  tombstones, so a table whose value had expired archived with
  `Ok(true)` and the key read as the older version in another table. It
  now refuses (`WouldResurrect`) a table holding a value with an expiry
  over an older value that outlives it, in the live view or any held
  snapshot; values written once and renewed TTLs still archive. The
  docs now also say that archiving a table that only overwrote a key
  makes the older version readable again (ADR-0079,
  `tests/archive_expired.rs`). Format unchanged.
