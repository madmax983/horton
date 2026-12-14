# ADR-0060: A detached merge quantum checks its job against the manifest

Status: Accepted (2026-12-14)

## Context

`Compaction::merge_detached` (ADR-0024) runs a compaction job's merge
quanta without the `Db`, often on another thread outside the lock that
guards it. The `Db` cannot see a merge that does not borrow it, so the
docs put the job in the caller's keeping: from the `compact_step` that
returned `More` until the next one with the same scratch, the caller
must not call `open`, `request_compaction`, `ingest_table`,
`archive_commit` or `compact_step` with another scratch.

`compact_step` itself is safe with a stale scratch: it compares the
scratch's job generation with its lane's and resets the scratch before
it touches the device. The detached path had no such check. Snag's
session report of 2026-12-11 (issue #111) drove it: lane 1 stepped
(`More`), a new `Db` was opened on the same storage, writes flushed a
level-0 table into the slot the old job had reserved, and then a
detached quantum with the old scratch and the new `Db`'s manifest wrote
its next output block over that table. The table's data was lost, and
the next step failed `CorruptBlock`.

That breaks the contract, so it was a digest entry rather than a bug.
But a host bug of that kind should cost work, not data, and the
quantum already takes the `Manifest` it needs.

The job generation cannot be the check here: it lives in the `Db`, it
restarts at zero on every `open`, and the quantum only sees the
manifest copy the caller hands it.

## Decision

Before it reads or writes, `merge_detached` checks that the manifest
it was given still holds its job as the job left it
(`Compaction::job_stands_in`):

1. every live input (a source not yet retired, and a target past
   `tgt_retired`) is still in the manifest, sources at the same first
   block; and
2. no live table on any level holds a block of the current output's
   data region, `[out_base, out_base + data_budget)`, which is every
   block a quantum writes.

If either fails, the quantum returns `Detached::NeedsDb` with no I/O
and the scratch is marked as given up, as `abandon` marks it. The next
`compact_step` with it either resets it (the job is not its lane's: a
reopened `Db`, or another scratch's job) or, if the job is still the
lane's, abandons the job as it abandons one whose quantum failed: what
it committed stays, its reservation is freed, and the step returns
`Done`.

```mermaid
flowchart TD
    q[merge_detached] --> m{state is Merging?}
    m -->|no| nd[NeedsDb, no I/O]
    m -->|yes| c{inputs live in manifest<br/>and output blocks owned by no table?}
    c -->|no| f[mark given up] --> nd
    c -->|yes| run[run one quantum]
    nd --> step[compact_step: stale scratch resets,<br/>own given-up job is abandoned]
```

The check is `LEVELS × TABLES` comparisons per quantum against a
quantum's block reads and writes, and runs in the same `core`-only
code.

## Consequences

- The case Snag drove, and any other where the `Db` has *committed* a
  table into the job's slot or retired one of its inputs, now loses the
  job instead of a table. Table ids are never reused (`next_table_id`
  is persisted), so a reopened `Db`'s new tables cannot pose as the
  job's inputs.
- The contract still stands. A slot another job has *reserved* but not
  committed is not in the manifest, so a quantum that races it is not
  caught; neither is a manifest copy older than the last
  `compact_step`, which can make the check refuse a sound job (that
  costs the job, never data).
- A manifest copy from the documented point never trips the check: the
  twin test (`a_detached_merge_leaves_the_image_compact_step_leaves`)
  still yields byte-identical images.

## References

- ADR-0024 (detached compaction merges), ADR-0025 (two lanes).
- `src/compact.rs` (`merge_detached`, `job_stands_in`).
- `tests/detached_compaction.rs`
  (`a_detached_quantum_on_a_reopened_db_writes_no_live_table`,
  `a_detached_quantum_without_its_inputs_is_refused`).
- Issue #111.
