# ADR-0053: A tight job moves a table it would only rewrite

Status: Accepted (v0.22, 2026-12-08)

## Context

ADR-0052 left one limit (issue #98). At 512/24/64, writes that held
snapshots of more than about two thirds of the distinct keys the region
holds (603 at `MIN_DEVICE_BLOCKS`) answered `RegionFull` after every
snapshot was released, and kept answering it. The same writes with no
snapshot at all stopped at about 81% (490 keys): the request after the
fill answered `RegionFull` at 14 of 16 tables.

Both had one cause. At the reserve only tight jobs run, and a tight job
commits an output only when its outputs do not exceed its retired inputs
(ADR-0015). A table that overlaps nothing below moved down by a manifest
edit only when it was not small, and never from level 0. Otherwise it was
rewritten. A rewrite of one table can need two outputs. An output ends
with room left in its index for a key's run of versions (ADR-0052). A
flushed table keeps no such room (ADR-0047), and neither does a table
written when fewer snapshots were live. So the tight job's first output
retired nothing, the job gave up, and nothing else could run:

- With no snapshot: three flushed level-0 tables over keys that nothing
  below held, and empty levels 1 and 2.
- After a release: a level-0 table that spanned every key (a memtable
  that straddled two rounds) over two empty levels. It had to reach the
  bottom level to merge with the versions the snapshots had pinned.

## Decision

A tight job whose one source overlaps nothing in the level below moves
that table down with one manifest edit, at any level and of any size
(`movable`). Regular jobs are unchanged: they move only tables that are
not small, and only from below level 0, since consolidating small tables
is what keeps tables full.

At level 0 the moved table is its node's oldest. A tight pick takes only
the oldest table of the node, and a request's due tables are older than
any table it did not count. So no older table of its node stays above
it. Reads rank other nodes' tables by version (`seal_wall`, `node_id`),
not by level, so their position does not matter.

Not done:

- **Letting a tight job grow the region while a slot stays free.**
  ADR-0052 rejected it: it spends the reserve on live data. A move grows
  nothing.
- **A flush that leaves the same index margin as an output.** Flushes
  would hold fewer entries, and tables at every shape would hold fewer
  versions.

## Consequences

- With snapshots held and then released, the writes recover about as
  far as the same writes with no snapshot. At 512/24/64 both recover to
  530 of 603 keys, at 1x and 4x `MIN_DEVICE_BLOCKS`. At 512/16/64 both
  recover to 840 of 902 at 1x; at 4x the snapshot runs recover to 800
  and the runs with no snapshot to 840. Past that the live data fills
  the region (14 tables at the bottom, nearly full), and the flush after
  the release answers `RegionFull`, as designed (README: "`RegionFull`
  from this loop means the rest is live data"). The sweeps run to 520
  and 800.
- A tight job never rewrites a table that it could move, so it reads and
  writes less flash. A moved table keeps the compression and range
  tombstones it had, as moves between deeper levels already did.
- Termination is unchanged: a move takes data strictly deeper.
- Behaviour only. No format change, no API change, no RAM added.

## References

- Issue #98. ADR-0015 (tight jobs), ADR-0047 (a flush fits one index),
  ADR-0052 (output estimates count the index; this lifts its stated
  limit).
- SPEC §4.7 (selection, tight jobs).
- `src/db/compaction.rs` (`movable`, `try_select_group`).
- `tests/snapshot_pressure.rs` (`issue_98_*`, the sweeps).
