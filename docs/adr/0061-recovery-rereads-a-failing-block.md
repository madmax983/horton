# ADR-0061: Recovery reads a block that fails its check again before believing it

Status: Accepted (2026-12-14)

## Context

The deterministic simulation (ADR-0058) flips bits in what a read
returns, without changing the medium: a bus glitch, which a brown-out or
EMI during boot makes plausible on SPI NOR. Outside `open` the store
always catches one: every read, compaction step and detached read
returns the right value or a typed `Corrupt*` error. During `open`,
about one seed in sixty lost acknowledged writes, and `open` returned
`Ok` (issue #112):

- **The WAL scan** took a block whose record failed its CRC for the
  torn tail, the crash boundary, and stopped there. Every record after
  it was gone, and writing resumed over them.
- **The manifest probe** took a copy that failed its check for a torn
  commit and fell back to the older copy. Its `wal_head` and tables
  were stale: writes read back as older values, or `open` failed with
  `CorruptWal` on WAL blocks the newer commit had already reused.
- **A group that spans blocks** (ADR-0029) is re-read when it replays,
  and the manifest body is re-read when it decodes. A glitch there
  failed `open` with `CorruptWal` or `CorruptManifest`.
- **The stranded-block scrub** (ADR-0028) reads the blocks past the
  stop for records newer than what was recovered. A glitch could hide
  one, leave the block unzeroed, and number new writes too low.

Recovery cannot tell a glitch from a tear from one read: both fail the
CRC. But it can from two. A torn block fails every read, and a glitch
almost never repeats.

The contract so far covered power loss and torn writes, not read
glitches, so this is a change to the fault model: transient read
glitches during recovery are now in it.

## Decision

Recovery reads a block that fails its check again, up to
`RECOVERY_READS` (3) reads in all, and takes the first read that
passes. Only a block that fails every read is torn.

```mermaid
flowchart LR
    read[read block] --> check{passes its check?}
    check -->|yes| take[take it]
    check -->|no| more{reads < RECOVERY_READS?}
    more -->|yes| read
    more -->|no| torn[torn: as before]
```

| Where | Fails its check means | Re-read |
|---|---|---|
| WAL scan (`recover_from`) | `scan_block` reports torn | until not torn |
| Group replay (`replay_span`) | its records no longer parse | until they do |
| Stranded-block scrub | a record's magic starts a record that fails its CRC | take the newest record any read found |
| Manifest probe (`probe_copy`) | `Corrupt` | until not `Corrupt`; `Foreign` is final at once |
| Manifest body decode | a block fails `check_block` | until it passes |

A really torn block reads torn every time, but a glitch can still cut
short the intact records before its tear on one of those reads, and the
scan would then end the log too early. So the WAL scan keeps the longest
intact prefix any read showed (`BlockScan::valid`): when its last torn
read is shorter, it reads on, up to `RECOVERY_READS` more times, until
a read is as long (found in review).

Taking the first read that passes is safe because a glitch can only
make a block fail its check, never pass one it would fail: every record,
manifest block and copy is CRC-protected. For the same reason the scrub
takes the newest record of any read: a glitch can hide a record, never
make one.

A copy of another format version (`Foreign`) is never re-read: it
carries a valid CRC over its own magic, so a glitch cannot make one, and
re-reading it let a glitch on the last read demote it to `Corrupt`. Beside
a blank copy that made an older image a fresh device, its WAL replayed
over tables this version never sees (found in review after merge;
`tests/manifest.rs`,
`a_glitch_never_turns_an_older_image_into_a_fresh_one`).

`RECOVERY_READS` is public, in `device.rs`, beside `BlockDevice`.

## Consequences

- One flipped read anywhere in `open` no longer loses an acknowledged
  write (`tests/read_glitch_at_open.rs` flips every read `open` makes,
  at six offsets each). The simulator now flips reads during `open` too;
  `HORTON_DST_FLIP_AT_OPEN` is gone. 4,000 seeds of 1,500 ops with
  flips at open pass; the three seeds from #112 are regressions in
  `seeds_that_found_bugs`.
- `a_torn_wal_block_still_ends_the_log` tears a block after an intact
  record and flips every read of that open in turn, the torn block's
  re-reads included: nothing changes.
- **Cost.** Nothing on the write path, and nothing on an open that
  finds no failing block, which is the usual case: the log ends at a
  clean or stale block, which passes. A really torn block costs two
  extra reads, only on the open after a crash mid-write. A scrubbed
  block holding a torn record also costs up to two.
- **Limits.** Three glitches in a row on one block still read as a
  tear. A glitch inside a record's two magic bytes hides the record
  from the scrub without marking the block as failing, so the scrub
  does not re-read it; the scrub only matters for a block that also
  holds a stranded record newer than everything recovered, so the
  window is two bytes of a rare block. Bit rot at rest (a flip that
  stays on the medium) is still out of scope: re-reading cannot fix
  it.
- The on-disk format is unchanged.

## References

- Issue #112; ADR-0028 (stranded blocks), ADR-0029 (groups that span
  blocks), ADR-0058 (the simulator).
- SPEC §4.5 (manifest recovery), §5 (WAL recovery).
