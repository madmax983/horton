# ADR-0076: A wall stamp reaches every copy of a table's versions

Status: Accepted (2026-12-28)

Index: A wall filled in mid-compaction covers every copy of the table's versions: jobs re-read walls at each commit, the stamp raises same-node tables whose sequences meet the table's, and tombstones whose wall may still rise are kept (issue #135)

## Context

On a multi-node store a flush seals with wall 0, and the host's seal log
fills in the wall afterwards with `stamp_table`. Reads rank versions of
different nodes by `(seal_wall, node_id)`. A compaction output takes the
largest wall of its inputs.

A job read those walls once, when it started. Issue #135: node 1's table
T was an input of a running job when its wall (100) arrived. The stamp
returned `Ok(true)` and `get` returned T's value, but the job committed
its output with wall 61. An older value of node 2, at wall 80, then won
the read, with no write in between and no error.

Reading the walls again at the last commit fixes that report and leaves
two more ways to lose the stamp:

- **An output already committed.** A job commits output by output and
  narrows T past each one. A stamp that lands between two commits reaches
  only what is left of T.
- **A tombstone already dropped.** A bottommost merge drops a tombstone
  that ranks below every foreign table it overlaps. Judged at wall 0 or
  61, one of T's tombstones may go although it outranks node 2 once T is
  stamped.

## Decision

A stamp that returns `Ok(true)` holds for every version the table had.

1. **Jobs read the walls again.** Before an output commits, its wall is
   the largest seen so far over the job's inputs, as the manifest holds
   them now (`live_inputs_wall`).
2. **The stamp raises the copies.** Filling in T's wall also raises, to
   at least the same wall, each table of T's node whose
   `[min_seq, max_seq]` meets T's, in the same manifest write. Every
   table holding a version of T meets that rule. A node's flushes have
   disjoint sequence ranges, so no other flush meets it. A merge output
   that meets it without holding any of T's versions still holds one
   sealed no earlier than T, so the wall is not above its true one.
3. **Tombstones that may still rise are kept.** At the start, a job
   checks whether a stamp to come could raise an input's wall: some table
   of the node has no wall and its sequences meet the input's. If so, the
   drop gate treats the job's tombstones as above every foreign table
   (`job_drop_wall = u64::MAX`). Each such table is then looked in, and
   the tombstone stays only if one holds a key it covers (ADR-0070).

The rule in step 2 uses only what the manifest stores. It therefore also
holds after the job was abandoned, after a power loss and reopen, and
after another job merged the outputs again.

### Rejected

- **Abort the job on a wall fill**, as a claim of a legacy table does. It
  discards the job's work on every flush of a busy store, does not help
  versions already committed, and frees a slot that a detached merge may
  still be writing (issue #133).
- **Record each job's outputs in the `Db`.** It costs RAM, and a reopen
  or an abandoned job loses the record.
- **Never compact an unstamped table.** A host that stops stamping would
  wedge its store.

## Consequences

- A wall fill does not disturb a running job, and the contract of
  `merge_detached` is unchanged: a merge quantum reads only
  `job_drop_wall`, which is fixed for the job.
- A multi-node store that never stamps its own flushes keeps each
  tombstone that covers a key in another node's table, where it used to
  drop it. Only those: the rest are looked up and drop
  (`tests/foreign_tombstones.rs`). The lookups cost a job reads it would
  skip if its inputs were stamped and older.
- The wall of an output is still one number for the whole table, so the
  conflation described in `docs/tiered-sweeper.md` §7 stays.
- A stamp that arrives after compaction took the whole table still
  returns `Ok(false)`, and the output keeps the wall it has. The host
  must stamp promptly.
- Claims of legacy `(0, 0)` tables are unchanged. A claim moves only what
  is left of the table to the new node; versions a job already committed
  stay with node 0.
- No format change. `Compaction` grows by 8 bytes.

## References

- Issue #135; issue #133 (a claim while a merge is detached).
- ADR-0067 (one node's tables are disjoint within a level), ADR-0024
  (detached merges), `docs/tiered-sweeper.md` §7.
- `tests/stamp_mid_compaction.rs` stamps after every step of a job, with
  and without an abandoned job or a reopen in between.
