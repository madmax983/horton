# ADR-0051: Region pressure merges a lone level-0 table

Status: Accepted (v0.22, 2026-12-07)

## Context

Once flush is down to the compaction reserve, region pressure selects
jobs that levels below their trigger would not ask for (ADR-0010): any
table of an intermediate level, and level 0 once it held **two** tables.

The shape-budget sweep (`tests/shape_budgets.rs`, ADR-0048) found that
`levels: 2, tables_per_level: 2` at `MIN_DEVICE_BLOCKS` answered
`RegionFull` on nearly every flush: 201 answers per seed, the first at
step 25 with about 1.6 KB of live data in 4 slots of 9 blocks (issue
#93). The tree was one table in level 0 and one in level 1. Two of the
four slots are the reserve, so the flush was refused, and with one
table in level 0 pressure wanted no job, so `compaction_pending()` was
false and the answer was `RegionFull` instead of `NeedsCompaction`. The
store moved only because the sweep's remedy called
`request_compaction(0)` each time.

Any region whose slots above the reserve are the bottom level's tables
plus one hits this: level 0 can never reach the second table that
pressure waited for. `tests/flush.rs::table_region_exhaustion` and
`review_findings::f10` had encoded it as a genuinely full region, with
four 1-byte keys.

## Decision

Under pressure, a level above the bottom wants a job once it holds any
table, level 0 included (`wants_job`). A lone level-0 table merged into
the overlapping tables below frees its slot whenever the merge fits
fewer outputs than inputs, and otherwise still moves the data deeper.

Admission is unchanged: the job still needs its free slots (or, as a
tight job, one free slot and no growth), and an L0 job still shrinks to
its oldest tables to fit.

## Consequences

- `RegionFull` now means what its docs say: no flush fits beyond the
  reserve and no job is left that could free one, so nothing is above
  the bottom level. On the swept shape the answers drop from 201 per
  seed to 0 to 3, each with a bottom level of two near-full tables
  holding versions the sweep's snapshots kept.
- Termination is as before: every pressure job moves data strictly
  deeper, and with level 0 empty pressure wants nothing at level 0.
- A one-job caller under pressure may now merge a single L0 table
  where it used to wait for a second flush. That happens only at the
  reserve, where the old rule refused the flush instead.
- The two-lane reserve rule (ADR-0025) is unchanged: it still asks
  for room for two level-0 tables before keeping a second reserve. Its
  argument that a second lane costs no capacity is stronger now: a
  `RegionFull` region has no table above the bottom.
- Behaviour only; no format or API change. No RAM added.

## References

- Issue #93. ADR-0010 (selection under pressure; this amends its
  "two or more tables" for L0), ADR-0025 (reserves per lane), ADR-0048
  (the shape-budget sweep that found it).
- SPEC §4.7 (selection).
- `src/db/compaction.rs` (`wants_job`, `full_level`).
- `tests/flush.rs::table_region_exhaustion`,
  `tests/review_findings.rs::f10_capacity_errors_name_their_remedy`,
  `tests/shape_budgets.rs::levels_2x2_4096_64_64`.
