### Fixed

- **A scan with no position says so** (issue #132, ADR-0074).
  `Scan::next` and `RevScan::prev` before any seek returned `Ok(None)`,
  as an empty store does. After a seek that failed on a device read or
  was dropped half-way, they could yield the entries of the sources the
  seek had reached, with the other tables' keys missing. Both now return
  the new `Error::NotPositioned` until a seek succeeds (`NotOpen` over a
  `Db` that is not open), and so do `fingerprint` and `Diff` over such a
  scan. **Behaviour change:** code that stepped a scan without a
  successful seek and relied on `Ok(None)` now gets the error. Format
  unchanged.
