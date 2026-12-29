### Fixed

- **A scan carried on after a failed read or a dropped future no longer
  returns deleted keys or old values** (issues #151 and #142). `Scan::next`
  and `RevScan::prev` moved the merge off a key one source at a time
  before returning; cut short, the retry saw an older version of the key,
  and `Diff` could put deleted keys back on a replica. The move is now
  finished at the start of the next call (ADR-0082,
  `tests/scan_retry_versions.rs`, `tests/dropped_futures.rs`). The
  ESP32-S3 peak grows by 48 bytes. Format unchanged.
