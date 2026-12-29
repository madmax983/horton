# ADR-0082: A scan leaves a key at the start of the next call

Status: Accepted (2026-12-28)

Index: A scan moves its sources off a key at the start of the next call, so a failed read or a dropped future never exposes an older version

## Context

A scan merges the memtable and one cursor a table. When `Scan::next` or
`RevScan::prev` was done with a key, because it had copied the entry out
or found it hidden, it moved every source sitting on that key off it,
the memtable first and then the tables one by one. Moving a table cursor
can read a block.

If one of those reads failed, the sources already moved stayed moved,
and the call returned the error without yielding its entry. The next
call no longer saw the newest version of the key, so an older one won:
the scan returned a deleted key or an old value, or left out a live key
that had been deleted before (issue #151). `Diff` passed it on, and a
repair from it put deleted keys back on a replica. A future dropped at
such a read (a timeout, a `select`) stopped in the same place, with the
same result (issue #142). ADR-0035 made one cursor safe to retry; this
is the case of a key with several versions.

## Decision

**A call records the key it is done with, and the next turn of the merge
moves the sources off it before it looks at any head.**

- The scan keeps the key in `leave` (with its other key buffers) and its
  length in `leaving`.
- Moving off the key is safe to run again: a source already past the key
  is left alone. `leaving` is cleared only once every source has moved.
- `next` and `prev` read nothing between copying an entry out and
  returning it, so an entry is never lost with the call that found it.
- A seek clears `leaving`.

Rejected:

- **Moving the winner last.** It needs no buffer, but a cursor holding
  two versions of the key in one table still steps onto the older one
  first.
- **Refusing to go on after an error until the next seek.** The `Diff`
  and `SortedEntries` docs promise a retry, and a dropped future returns
  no error to act on.

## Consequences

- After `Error::Device` or `Error::CorruptBlock`, or a dropped future,
  calling `next` or `prev` again yields what an undisturbed scan yields.
- A block read that a call made after its entry is now made by the next
  call. A scan that stops early skips it.
- `KEY_MAX` bytes and a length more in each scan, and one key buffer
  less in the futures. On the ESP32-S3 profile `Scan::next`'s future
  goes from 1,352 to 1,320 bytes, `RevScan::prev`'s from 1,424 to 1,360,
  and the peak from 84,208 to 84,256 bytes.
- A seek that fails or is dropped still has to be made again.

Tests: `tests/scan_retry_versions.rs`, `tests/dropped_futures.rs`.

## References

- SPEC §4.8 (read path); ADR-0019, ADR-0035, ADR-0041.
