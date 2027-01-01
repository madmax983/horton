### Fixed

- **A power cut during `ingest_table` could leave a table that never
  reached the device** (issue #180). The copied blocks and the manifest
  that names them shared one device sync, so a device that caches and
  reorders writes could land the manifest alone. The table then read as
  `CorruptBlock`, or as whatever older table its slot had held, and
  delivering it again answered `attached: false`. `ingest_table` now syncs
  the copy before it commits, as a flush does: one more `poll_flush` a
  call. Devices without a write cache, such as `FlashBlockDevice`, were
  not affected. Format unchanged.
