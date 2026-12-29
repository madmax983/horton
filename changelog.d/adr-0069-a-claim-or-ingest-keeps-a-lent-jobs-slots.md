### Fixed

- **Claiming a table with `stamp_table` while a compaction scratch is
  lent to `merge_detached` no longer loses flushed writes** (issue #133,
  ADR-0069). The claim abandoned the job and freed its output slot; a
  flush could put a table there, and the merge, still running, wrote
  over it, so acknowledged keys read `Ok(None)`, also after a reopen.
  The job now keeps its slots until its lane's next `compact_step`.
  `ingest_table` had the same hole, though the contract ruled it out;
  both calls may now run while a scratch is lent. Format unchanged.
