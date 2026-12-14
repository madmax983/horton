# ADR-0062: A bottom-level rewrite reads a source with every cursor

Status: Accepted (2026-12-14)

## Context

ADR-0055 lets a `Compaction` hold 2 to 8 merge cursors and caps a
requested bottom-level consolidation at `CURSORS - 1` tables, "since
one cursor reads the level below". A bottom rewrite has no level
below: it rewrites the due table and its small neighbours in place and
reads no targets. The range-tombstone merge (`RdelMerger::new`) kept
one head back for the targets in the same way.

At `CURSORS = 2`, which ADR-0055 allows with `tables_per_level: 1`,
that left one source per job. Each job rewrote one table and never
merged two, so small bottom tables left by a TTL purge or deletes held
their slots for good. Issue #108 measured it: after the README's purge
the 8-cursor store's bottom level was one table of 150 entries and took
6,594 more puts before `RegionFull`; the 2-cursor store kept two tables
(102 and 48) and took 4,979 (−25%). More requests freed nothing. Three
cursors matched eight.

## Decision

- `pick_sources` takes up to `CURSORS` tables for a bottom rewrite
  (the due table plus small same-node neighbours). Other jobs keep
  their limits: a level-0 job still reads at most `TABLES` sources plus
  the target cursor, and every other level reads one.
- `RdelMerger::new` gives the last head to a source when the job has
  no targets: `min(sources, HEADS - with_targets)`. Without this the
  second source's range tombstones would be left out of a 2-cursor
  rewrite.
- `open_next_target` parks the target cursor only when it exists: a
  job with no targets may use every cursor for sources.

## Consequences

- A 2-cursor store consolidates its bottom level two tables per job
  and holds what an 8-cursor one does: in #108's workload, the
  bottom becomes `[150]` and 6,594 puts fit, for 2, 3 and 8 cursors.
- An 8-cursor bottom rewrite takes up to 8 tables instead of 7. The
  retired-source bitmask is a `u8`, so 8 still fits.
- RAM is unchanged; the trade ADR-0055 describes is again only about
  how many requests a long run of small bottom tables needs.
- Format unchanged.
- Tests: `tests/compaction_cursors.rs` runs #108's purge-then-fill
  workload at 2, 3 and 8 cursors and asserts equal bottom levels and
  capacity within 10%; the existing consolidation test now expects a
  2-cursor job to read two tables. `compact::tests` checks that a
  merger without targets reads a source with every head.

## References

- ADR-0055 (cursor count per shape), issue #108.
- SPEC: requested compaction and bottom-level consolidation.
