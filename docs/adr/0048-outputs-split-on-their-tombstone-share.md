# ADR-0048: Compaction outputs split on their own range-tombstone share

Status: Accepted (v0.21, 2026-12-06)

## Context

Before a compaction job starts, `compact_start` budgets one output slot.
Until v0.21 every output set aside room for the merged range-tombstone
section of *all* the job's inputs (`RdelDryRun::blocks_bound`, with
`2 × depth × KEY_MAX` of clipping slack), whatever share of it the output
would really hold. A long-key tombstone is up to `12 + 2 × KEY_MAX`
bytes.

Slots are sized for one flush (`MIN_SLOT_BLOCKS = max_flush_blocks`). At
`MIN_DEVICE_BLOCKS` with long keys, one slot holds any single L0 table,
but not the bound for merging four of them, and often not the bound for
an L0 table and its L1 targets. The job failed with `TableTooLarge`, was
chosen again on the next step, and failed the same way. `flush`
answered `NeedsCompaction`, so the store took no more writes, before or
after a reopen (issue #82: 4096/200/64 with a 32-entry memtable, 131 to
163 blocks).

A first fix merged fewer of the oldest L0 tables when the budget did not
fit (kept, below). On its own it still wedged under mixed load from the
minimum device up to 32 blocks above it: the bound for one L0 table and
its targets could still exceed the slot.

## Decision

**Each output counts its own share of the range-tombstone section as the
merge runs, and ends before the share would overflow its slot.**

- The merge's tombstone stream (the `RdelMerger` that already fed key
  coverage) now takes each merged tombstone once, in start order, before
  the key it starts at, and counts it into the current output's share as
  well as into coverage. Tombstones that share a start form a group. A
  group goes in one output with the key it starts at (or, past the last
  key, on its own); it carries over to the next output when it does not
  fit. One stream, not a second beside it: a second `RdelMerger` costs
  1.6 KB at the ESP32-S3 profile and took it past its RAM budget
  (`tests/profile.rs`).
- An output fits when its data blocks, the margin for one more key, the
  packed bound of the tombstones counted so far, and its bloom and
  footer fit the slot. The bound adds a slack of `depth` pieces for
  tombstones that reach into the output from before its range and are
  clipped at its start, and `depth` more `KEY_MAX` ends for those clipped
  at its end (`Compaction::share_blocks`). `depth` comes from the dry run
  `compact_start` already does.
- An output can now end after a data key or after the start of a
  tombstone group (`Compaction::split_after`), so a non-final output's
  last key can be a tombstone start. The seal clips its pieces to
  `[out_lo, succ(split_after))`, and the rdel writer gets what the data
  left of the slot.
- `compact_start` requires only that one key and the slack fit:
  `slot − bloom − 2 ≥ margin + share_blocks(0, 0)`.
- The L0 fallback stays: if even that does not fit, an L0 job of several
  tables is selected again with one table fewer, down to the oldest alone.

Two rules keep a job that ends early from making no progress. A job ends
after its current output when the next finds no slot, and a tight job
may not commit an output that retires nothing. If the first output held
only a small neighbour that the consolidation rule joined below the run,
with its range-tombstone share filling the rest, the job rewrote that
table unchanged, and the next job joined it again, forever. So:

- A small neighbour below the run joins a tight job only when no input
  holds range tombstones (outputs then split on data alone).
- Coverage reads the same stream, so when an output ends before a key,
  every tombstone not yet taken starts past the output's last key. The
  output can end at a tombstone start past its last data key and retire
  a target that holds only tombstones; the stream has read that target
  to its end before its blocks are reused. (A separate coverage stream
  lagged at the last data key, and read such a target after its slot
  held another table: `CorruptBlock`, found by the sweep.)

## Not done

- **Raising `MIN_DEVICE_BLOCKS`** to cover the old whole-job bound.
  Stores sized at today's minimum would fail to open (`BadConfig`).
- **Splitting a group of tombstones that share a start.** A group goes
  whole into one output; one larger than an empty output can hold is
  still `TableTooLarge`. The memtable's own bound (ADR-0046) keeps groups
  small, and the sweep never found one.

## Consequences

- Shapes at `MIN_DEVICE_BLOCKS` with long-key tombstones keep compacting
  and taking writes. `tests/shape_budgets.rs` drives nine shapes with
  entries at their longest; 1,200 seeds a shape passed, and the seeds
  that found the two no-progress loops run every time.
- Outputs no longer reserve room they do not use: the same keys take
  fewer tables (`tests/compaction_lanes.rs` uses 19 of 28 slots, was 21).
- Outputs split more often in tombstone-heavy jobs: more, smaller tables
  there, and a little more manifest traffic.
- The on-disk format is unchanged. A table's last key may now be a
  range-tombstone start, which the format already allowed for flushed
  tables.

## References

- Issue #82 (the bug), issue #83 (the session that found it).
- SPEC §4 (compaction), §7 (slot sizing).
- `src/compact.rs` (`share_gap`, `share_at`, `settle_group`,
  `share_blocks`, `should_split`, `splits_before`, `take`, `cover_add`),
  `src/db/compaction.rs` (`compact_start`, `compact_seal_output`,
  `try_select_group`).
- `tests/shape_budgets.rs`, `tests/l0_rdel_budget.rs`.
