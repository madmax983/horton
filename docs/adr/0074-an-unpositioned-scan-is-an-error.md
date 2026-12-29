# ADR-0074: An unpositioned scan is an error, not an empty one

Status: Accepted (2026-12-28)

Index: Stepping a scan that no seek has positioned is `NotPositioned`, never `Ok(None)`

## Context

`Scan::new` and `RevScan::new` return a scan with no cursors. A step
before the first seek found no live head and returned `Ok(None)`, the
answer for an exhausted range. The rustdoc said to seek first, but a
caller who forgot got a confident "the store is empty" (issue #132; the
reporter's own test harness did this and compared empty dumps).
`fingerprint` and `Diff` step the caller's scan, so an unseeked replica
fingerprinted as empty and an unseeked left side diffed as "delete
everything on the right".

A seek that did not finish was worse. It parks the memtable first, then
adds one cursor per table. If a device read failed part-way, or the
caller dropped the future (a timeout), the sources reached so far stayed
live. A step then yielded `Ok` entries with the other tables' keys, and
their tombstones, missing.

## Decision

**A scan knows whether its last seek succeeded, and a step without one
is `Error::NotPositioned`.** One `positioned` flag per scan starts false.
A seek clears it on entry and sets it on its last line, so every other
way out (an error, refused bounds, a dropped future) leaves it false.
`next` and `prev` test it before they look at a cursor.

- `Ok(None)` now means one thing: the range is exhausted.
- Over a `Db` that is not open the step says `NotOpen`, the first thing
  to fix, as `seek` does.
- A re-seek with refused bounds also drops the old position. The caller
  asked to be elsewhere; going on with the old range would answer a
  question it no longer asks.
- An error from `next` or `prev` itself does not clear the flag. A retry
  there still yields the same entry.

## Alternatives

- **A debug assertion.** Firmware ships in release, and the library does
  not panic.
- **`NotOpen` for both.** Its remedy, `open()`, would be the wrong one.
- **An implicit seek to the first key.** It would guess the bounds and
  the snapshot, and hide the failed seek.
- **A separate positioned type returned by `seek`.** The compiler would
  catch the mistake, but every caller changes, and a re-seek over one
  scan's buffers (ADR-0037) becomes a move of a multi-kilobyte value.

## Consequences

- Code that stepped a scan without a successful seek and took `Ok(None)`
  for the end now gets an error. `Error` is `#[non_exhaustive]`, so the
  new variant breaks no `match`.
- One `bool` per scan and one branch per step. No struct or future on the
  ESP32-S3 profile grows (`tests/profile.rs`): the flag sits in padding.
- `tests/scan_unpositioned.rs` covers forgotten, failed, dropped and
  refused seeks, both ways. `tests/detached_scan.rs` covers kept states.

## References

- `SPEC.md` §4.8 (read path) and §6 (error model); ADR-0037 (kept states)
