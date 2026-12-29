# ADR-0070: A tombstone stays for another node's table only if it holds the key

Status: Accepted (2026-12-28)

## Context

A bottommost compaction may drop a tombstone that hides nothing. For
tables outside the job that belong to another node, "hides" compares
`(seal_wall, node_id)` (`src/version.rs`), and the check used one number
for the whole job: the least `(seal_wall, node_id)` over every foreign
table overlapping the job's key range. The key itself was never asked
about.

So one older foreign table inside the range kept every tombstone of
every job over it. If its node went quiet, that lasted for good. In
issue #125 a retired node's table held two keys, and another node kept
50 live UUID keys, putting and deleting. The store stopped taking writes
at op 26,271 with 52 live keys and 20,329 entries. The README says that
`RegionFull` after its purge loop means the rest is live data; here
99.7% was tombstones. Issue #126 found the same check in milder form:
with several live nodes writing interleaved TTL keys, the purge loop
left up to seven times the live entries.

ADR-0067 made the shape common: other nodes' tables now sit inside a
node's ranges on every level by design.

## Decision

**A tombstone stays only if an older foreign table holds a key it
covers.** `model::model_foreign_drop_ok` states the rule. The merge finds
out by looking:

```mermaid
flowchart TD
    t[bottommost tombstone, older than every<br/>snapshot and its own node's outside tables] --> m{every overlapping foreign<br/>table newer than the job?}
    m -->|yes| d[drop]
    m -->|no| b{key inside an older<br/>table's bounds?}
    b -->|in none| d
    b -->|yes| s[seek that table to the key<br/>with an idle merge cursor]
    s -->|not there| d
    s -->|holds it| k[keep]
```

- **Exact, not bloom filters.** A filter's false positive repeats on
  every job, so its tombstone would never drop, and small profiles have
  filters too short to rule anything out. A range tombstone cannot ask a
  filter at all; with a cursor it asks for the first key at or above its
  start.
- **With cursors the merge leaves idle.** No new block buffer. Keys come
  in ascending order, so a cursor stays parked on the foreign table's
  next key and answers for every tombstone below it with no I/O. With a
  cursor per foreign table, each table's blocks are read at most about
  once through, plus an index read per block.
- **A job that would use every cursor goes with one source fewer**
  (`lacks_a_spare_cursor`), when it is bottommost and an older foreign
  table overlaps it. Otherwise a shape with the fewest cursors it may
  have (`compaction_cursors = tables_per_level + 1`, as on the ESP32-S3)
  would still wedge: its full level-0 jobs have none to spare.
- **The tables a job looks in are held** (`Job::foreign`). A merge may run
  detached (ADR-0024) while the other lane commits, and a table retired
  under it would leave its slot to be rewritten. The other lane does not
  take a held table; two jobs may hold the same one. If the other lane's
  job already has one as an input, this job does not look, and keeps its
  tombstones as before. `archive_commit` of a held table aborts the job,
  as for an input. `check_invariants` checks the hold.

## Consequences

- The #125 store runs on with 52 entries for 52 live keys, and the #126
  purge gives back as much space with four nodes as with one.
- Single-node stores do nothing new: no foreign table, no look.
- A bottommost merge across other nodes' older tables reads them where
  its tombstones fall. More such tables than idle cursors share them, at
  a seek (an index and a data block) each time a cursor changes tables.
- A tombstone for a key an older foreign table does hold still stays,
  even if that table holds only a tombstone for it. These are bounded by
  that table's entries. A range tombstone over one such key stays whole.
- With `compaction_cursors: 2` (one table per level), a bottom rewrite
  that merges two tables has no cursor to spare and keeps its tombstones;
  taking one source would mean never merging small tables (issue #108).
- With two lanes, a job may wait for a table the other holds. It could
  already wait for an input.
- `Compaction` grows by 48 bytes and the `Db` by 16 on the ESP32-S3
  profile. No format or API change.
- The conflation gap (ADR-0067) is unchanged: the job's greatest wall
  still stands for every tombstone in it, which can only keep more.

## References

- SPEC §4.7 (compaction), `docs/tiered-sweeper.md` §7
- Issues #125, #126; ADR-0024, ADR-0025, ADR-0055, ADR-0062, ADR-0067
- `src/compact.rs` (`ForeignTables`), `src/db/compaction.rs`
  (`outside_set`, `lacks_a_spare_cursor`)
- `tests/foreign_tombstones.rs`, `tests/multi_node_purge.rs`
