# ADR-0069: A claim or an ingest keeps a lent job's slots

Status: Accepted (2026-12-28)

Index: A claim (`stamp_table`) or an ingest abandons the compaction jobs in flight but holds their slots until each lane's next step, so a merge still running detached writes over no live table (issue #133)

## Context

`stamp_table` claiming a legacy `(0, 0)` table abandons every
compaction job in flight (ADR-0067), and so does `ingest_table`: the
tables the jobs were selected over changed. Abandoning a job freed its
reserved output slot at once.

A job's scratch may be out at that moment, lent to
`Compaction::merge_detached` on another thread (ADR-0024). Nothing
tells that merge its job is gone. It goes on writing the job's output,
and a flush or the other lane's job may by then have put a live table in
the freed slot. The merge writes over it with blocks whose checksums are
valid, so an acknowledged key read `Ok(None)`, live and after a reopen
(issue #133).

ADR-0066's check does not see this. The merge compares its job with the
manifest copy it was lent, and that copy is older than the new table.

The contract of `merge_detached` listed `ingest_table` among the calls
to keep away from a lent scratch, but not `stamp_table`. A sweeper that
stamps fresh flushes (`docs/tiered-sweeper.md` §4) beside two detached
lanes followed every written rule and lost data.

## Decision

A claim and an ingest **disown** the jobs in flight instead of aborting
them (`Db::disown_jobs`). A disowned job takes a new generation, which
no scratch carries, and is otherwise left in its lane: its output slot
stays reserved and its input tables stay its own. The next
`compact_step` in that lane finds its scratch stale, resets it, frees
the slot and selects afresh. This is the path a stale scratch always
took, so the job can commit nothing after the claim.

```mermaid
sequenceDiagram
    participant M as merge thread
    participant D as Db
    D->>M: compact_step: More, scratch lent
    D->>D: stamp_table claims: job disowned, slot held
    D->>D: flush: takes another slot
    M->>M: merge_detached writes the held slot
    M->>D: scratch comes back
    D->>D: compact_step: stale, reset, slot freed, select afresh
```

Both calls may now run while a scratch is lent, and the
`merge_detached` contract says so. `request_compaction`,
`archive_commit`, `open` and a step of the same lane with another
scratch stay on its list and still free the slot at once.

Rejected:

- **Only listing `stamp_table` in the contract.** It leaves a trap that
  loses data silently, and the sweeper would have to wait for every
  merge before it stamps.
- **Refusing the claim while a job runs.** A busy store always has a job
  in flight, so the caller would need a retry loop, and the table would
  sort as wall 0 meanwhile.
- **Freeing the inputs and holding only the output slot.** The other
  lane could then merge an input away and its slot be reused under the
  merge, which would read another table's blocks and fail with
  `CorruptBlock`.

## Consequences

- No acknowledged write is lost to a claim or an ingest beside a
  detached merge. The merge's work is, as before.
- After a claim or an ingest, a job's slot, inputs and target level stay
  taken until its lane steps again, where they were free at once.
  Until then the other lane works around the job as around a live one,
  and `compaction_pending` stays true. A host that steps every lane it
  uses sees no difference beyond that step.
- The merge cannot tell that its job was disowned, so it runs on to the
  end of the output for nothing. A host that wants to save that work can
  call the scratch back when it claims or ingests.
- No new state: `Db` and `Compaction` keep their size, and the format is
  unchanged.

## References

- SPEC.md, "Detached merge"; ADR-0024, ADR-0025, ADR-0066, ADR-0067.
- `src/db/mod.rs` (`disown_jobs`), `src/db/archive.rs` (`stamp_table`,
  `ingest_table`).
- `tests/detached_compaction.rs`
  (`a_claim_while_a_scratch_is_lent_frees_no_slot`,
  `an_ingest_while_a_scratch_is_lent_frees_no_slot`,
  `writes_while_a_scratch_is_lent_keep_the_job`,
  `a_held_slot_comes_free`), and `tests/lent_scratch.rs`, a seeded sweep
  of claims with either lane or both lent.
- Issues #133, #134.
