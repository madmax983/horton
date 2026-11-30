# ADR-0041: A `Diff` retry with larger buffers keeps the held entries

Status: Accepted (unreleased, 2026-11-30)

## Context

Issue #61. `Diff::next` said that a retry, with larger buffers, loses
nothing. A `Diff` cannot change its buffers, so the caller built a new
`Diff` over the same sources. The new `Diff` starts with no held entry.
If one side had read its entry and the other side then failed, the
source had already moved past the held entry. The entry was lost. A
right-only retry then gave `OnlyRight` for a key that both sides hold,
and the repair rule deleted it.

## Decision

**Add `Diff::with_buffers(self, ..) -> Result<Diff, Diff>`.**

- It moves the join to new buffers and copies the held entry of each
  side. The sources and the join state do not change.
- When a new buffer is too small for a held entry, it gives `self` back
  unchanged.
- The docs say: retry on the same `Diff`; to use larger buffers, call
  `with_buffers`; never build a new `Diff` over the same sources.

Not done:

- **No re-read of the held entry.** `SortedEntries` cannot go back.
- **Only a doc change.** The buffer-size retry then has no safe path.

## Consequences

- A retry after `BufferTooSmall` loses no entry, on either side.
- `Diff::new` over sources that a `Diff` has used is still wrong. The
  docs say so; the type does not stop it.

## References

- Issue #61.
- `src/diff.rs` (module doc; `SortedEntries`: an error leaves the
  source where it was; `Diff::with_buffers`), `tests/diff.rs` (the retry
  tests).
