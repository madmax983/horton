# ADR-0060: The largest useful device has a name

Status: Accepted (2026-12-14)

## Context

Snag's report of 2026-12-10 (issue #109, digest 1) filled a store of
512-byte blocks, 24-byte keys and six levels of one table with
sequential 40-byte puts. It hit `RegionFull` at about 430 keys at 2, 4,
8 and 16 times `MIN_DEVICE_BLOCKS`. Every table ended at 21 data blocks
while its slot grew from 30 to 246 blocks.

That is the design working, not a bug. A table has one index block,
and the index names each data block by its first key, in an entry of
`18 + key` bytes. One block of index therefore names at most
`(block - 4) / (18 + key)` data blocks, whatever the slot. A flush is
admitted only while its blocks fit one index (ADR-0047), and a
compaction output ends before its index outgrows the room (ADR-0052).
The README already said so in its Limits ("the block size bounds a
table"). But its `RegionFull` remedy row, its reclaim section ("give it
a bigger region") and SPEC §6 all recommended a bigger region, with no
word of where that stops working. A firmware developer who doubles a
partition to cure `RegionFull` gets nothing for it, and nothing says
why.

## Decision

- `Db::useful_device_blocks(min_key_len)` is the smallest device whose
  `Config::whole_device` layout gives every slot as many blocks as the
  largest table of point data with keys of at least `min_key_len` bytes
  can fill. That slot is the most data blocks the index names (no
  margin reserved), plus the split margin a compaction output keeps
  beside them (`key_run_blocks(MAX_SNAPSHOTS)`), a full bloom filter,
  the index and the footer, which is what `compact_begin` budgets. It is
  never smaller than the floor slot, so the function never returns less
  than `MIN_DEVICE_BLOCKS`. Key lengths are clamped to `1..=KEY_MAX`.
- `Db::MAX_USEFUL_DEVICE_BLOCKS` is `useful_device_blocks(1)`, the
  ceiling for any key.
- `MIN_DEVICE_BLOCKS` and the new ceiling share one helper,
  `device_blocks_for_slot`, which finds the least device by bisection
  (`space - wal_share(space)` never decreases). `MIN_DEVICE_BLOCKS`
  keeps its values: the README's 166 for the quick start is pinned in
  `tests/region_ceiling.rs`.
- The README (Limits, Flash, the `RegionFull` row and the reclaim loop),
  SPEC §6 and the rustdoc say that past the ceiling a store needs fewer
  live keys, more tables or larger blocks.

## Consequences

- The ceiling is an upper bound, not an estimate. It assumes the
  shortest index entries and a full bloom filter, so real workloads stop
  gaining a little before it. It is exact about the direction: past it,
  no table of puts and deletes grows.
- Range tombstones are not bounded by the index: a table's tombstone
  section can use a larger slot, and so can the WAL, which stays an
  eighth of the region. The ceiling ignores both. A store dominated by
  range deletes can still gain from a bigger device; the docs say so.
- For the shipped shapes the ceiling is far above any partition firmware
  uses: 3988 blocks (about 16 MiB) for the quick start at one-byte keys,
  989 at 64-byte keys, 1574 for the ESP32-S3 profile at 32-byte keys. It
  binds on small-block shapes with small memtables, such as the report's.
- No code path checks against it: a larger device still opens, and its
  extra blocks are not wasted when range tombstones use them.
- The key count a fill reaches still moves by a few percent past the
  ceiling, because the WAL grows with the device and shifts where
  flushes fall. The test allows 5%.

## References

- Issue #109 (Snag report, digest 1); `tests/region_ceiling.rs`.
- ADR-0047 (a flush fits one index), ADR-0052 (compaction estimates
  count the index).
- SPEC §6 (errors), README "Limits" and "Flash".
