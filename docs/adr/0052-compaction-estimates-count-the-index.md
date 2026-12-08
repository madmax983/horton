# ADR-0052: Compaction estimates count the index, and no commit takes the last free slot

Status: Accepted (v0.22, 2026-12-08)

## Context

A table has one index block, with one entry of `18 + key` bytes per
data block (ADR-0034). Slots are sized for a full memtable's blocks
(`MIN_SLOT_BLOCKS`), not for an index, and on a device above
`MIN_DEVICE_BLOCKS` they grow with it. Where blocks are small, the
index ends a table long before its slot does: at 512-byte blocks and
16-byte keys an index names 14 data blocks, and a slot at
`MIN_DEVICE_BLOCKS` holds 87. `Compaction::should_split` ends an output
on whichever comes first, so outputs were right. Compaction's
*estimates* still measured against the slot:

- `output_capacity` counted an output at `slot − 5` data blocks, so
  `job_need` (free slots a job needs) came out at a sixth of the truth.
- `is_small` called a table small below three quarters of a slot, so
  every table at that shape was small, full or not.

With snapshots held while keys are overwritten, the Snag session of
2026-12-07 (#92) found two failures at 512/16/64 and 512/24/64, both on
0.20 and 0.21:

- **#90, livelock.** A tight job took the full table just below its
  range as a "small" neighbour. Its first output was that table,
  unchanged; it retired that one input, so the tight rule let it
  commit. The next output retired nothing, so the job gave up, with
  progress, `Done`. The next select chose the same job. The compaction
  loop never ended and rewrote one 16-block table about 77,000 times per
  million steps, until the snapshot was released.
- **#91, permanent write wedge.** A regular job admitted with the two
  reserve slots needed about six. It committed two outputs, found no
  slot for a third, and ended with no input retired: 16 tables of 16.
  A tight job needs one free slot, flush keeps two, so nothing could
  run again, after `release_snapshot`, `request_compaction(0)` and a
  reopen alike.

A sweep over the issues' workloads (`tests/snapshot_pressure.rs`)
failed on `main` from 60 keys at both shapes.

## Decision

1. **Estimates count the index.** `output_capacity(key_len)` is the
   lesser of the slot's `slot − 5` and `sstable::index_output_floor`:
   the most entries one index holds while `should_split`'s margin for a
   key's run of versions (`key_run_blocks` under the live snapshots,
   reserved at `20 + KEY_MAX` bytes an entry, as `should_split` does)
   still fits beside them. `key_len` is the longest first or last key
   among the job's sources and targets: the index stores real key
   lengths, and budgeting every job at `KEY_MAX` starved short-key
   shapes of regular jobs (four two-lane tests in
   `tests/compaction_lanes.rs` hit `RegionFull`). Keys inside a range can be longer than its bounds, so this is
   an estimate; rule 3 holds wherever it is wrong.
2. **No neighbour from below joins a tight job.** ADR-0048 kept that
   neighbour out when range tombstones filled the first output. A full
   table "small" against its slot does the same thing, and so might any
   other way the first output ends at the neighbour's last key. A
   neighbour above the range comes after the job's own keys, so it
   still joins. `is_small` is unchanged: it decides how full tables get,
   and measured against the index it cost fill (`f6`).
3. **No commit takes the last free slot unless the job has not grown
   the region** (`commit_ok`, modelled as `model_commit_ok` and
   `model_job`). Tight jobs keep ADR-0015's rule, outputs at most
   retired inputs. A regular job may grow the region, as it must, its
   sources retiring last, but a commit that would leave no slot free
   lands only under the tight rule. Otherwise the output is dropped and
   the job ends, `Done`; what it committed stays and the next select
   merges on. A regular job is admitted with two free slots or more and
   its first output holds one, so its first commit always lands: the
   rule cannot turn a job that would have progressed into a failure.

Not done:

- **Letting a tight job grow the region while a slot stays free.** It
  lifts more snapshot-pinned regions out of `RegionFull` after a
  release, but it spends the reserve on a region of live data, which
  ADR-0015 promised never to do (`tests/reclaim.rs`).
- **An index-aware `is_small`.** See 2.
- **Moving a lone level-0 table down by a manifest edit in a tight
  job.** No sweep point up to the limit below needed it. ADR-0053 adds
  it, at every level, to lift that limit.

## Consequences

- Issues #90 and #91 no longer reproduce, nor does any point of their
  sweeps up to about two thirds of the distinct keys the region holds:
  no livelock, a slot free after every step, and recovery after the
  snapshots go, before and after a reopen.
- The last free slot is an invariant now. `tests/mutants.rs`'s seed 5
  used to end its fill at no free slot; it no longer can, and the
  mutant that test killed ("a request with no free slot skips its
  level") is unreachable through the API (`MUTATION_TRIAGE.md`).
- Limit, stated honestly (lifted by ADR-0053, issue #98): at 512/24/64, after snapshots pinned versions
  of more than about two thirds of the distinct keys the region holds,
  the released versions can sit in tables that only a job that grows
  the region first could merge. Tight jobs never do, so `RegionFull`
  stays after the release. Without snapshots the same writes, once
  each, recover up to about 80%.
- At these shapes a device above `MIN_DEVICE_BLOCKS` stores no more:
  the 16 tables are what the index lets them be, and the rest of each
  slot stays empty. That was so before; the estimates now say it.
- Behaviour only; no format or API change. RAM: none added
  (`tests/profile.rs`).

## References

- Issues #90, #91, #92 (the Snag report). ADR-0015 (tight jobs, the
  reserve), ADR-0034 (one index block per table), ADR-0047 (flush keeps
  a memtable within one index), ADR-0048 (no-progress tight jobs,
  output budgets).
- SPEC §4.6 (slots and the reserve), §4.7 (selection, tight jobs).
- `src/db/compaction.rs` (`output_capacity`, `job_need`, `commit_ok`,
  `try_select_group`), `src/sstable.rs`
  (`index_output_floor`), `src/model.rs` (`model_commit_ok`,
  `model_job`).
- `tests/snapshot_pressure.rs`, `tests/mutants.rs`
  (`a_fill_never_takes_the_last_free_slot`).
