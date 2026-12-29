### Documentation

- **`ingest_table` states the delivery order it needs** (issue #137,
  ADR-0077). The docs promised that a retry never changes reads. It does
  when the replica has compacted a later delete: the deleted key comes
  back. Deliver one primary's flushed tables in flush order, not its
  compaction outputs, and replay every later table when you redeliver
  one. No code or format change; pinned by `tests/redelivery.rs`.
