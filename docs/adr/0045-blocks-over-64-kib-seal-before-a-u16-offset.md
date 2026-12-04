# ADR-0045: Blocks over 64 KiB seal before a `u16` offset overflows

Status: Accepted (unreleased, 2026-12-04)

## Context

A data block's restart offsets and an index block's stride offsets are
`u16` (SPEC §4.2). The table writer checked an entry only against the
block's bytes (`entry_fits`). So with `BLOCK` over 64 KiB it filled a
data block past byte 65,535, and the next restart offset failed its
`u16::try_from` with `TableTooLarge`.

That failure is a wedge (issue #67). With a 128 KiB block and 120-byte
entries, the restart of entry 560 sits at byte 67,200. The flush fails.
Every retry and every reopen replays the same memtable and fails the
same way. The WAL fills, and then the store takes no writes, deletes
included. Nothing the caller can do gets it out. The `Db` shape
compiles, passes `open()`, and its error names "larger blocks" as the
remedy.

The index block had the same gap: past 64 KiB of entries a stride
offset fails when the index is written, and compaction's split rule
sized the index against the whole block.

## Decision

The writer treats a `u16` offset as part of what fits.

- **Data blocks.** `entry_fits` refuses an entry that would start a
  restart run (every 16th entry) at an offset past 65,535. The writer
  seals the block and starts the entry in a new one. Entries after the
  last restart may still run on to the block's end, so a block holds up
  to 64 KiB plus one restart run of payload.
- **Index blocks.** `append_index` refuses an entry that would take the
  index's entries past 64 KiB (`index_room`). `index_holds`, the
  `ASSERT_INDEX` shape check, and compaction's `should_split` use the
  same room, so compaction ends an output before its index gets there.
- **Bounds.** Slot sizing (`max_flush_data_blocks`) and compaction's
  `key_run_blocks` pack against `data_room`: the block less its largest
  tail, capped at 65,536 bytes. A block sealed for its restart holds
  more than 65,535 bytes, so the greedy-packing bound still holds.

For `BLOCK` up to 64 KiB plus the 262-byte tail nothing changes: both
caps are above what the block holds, so tables are byte-identical.

Not done:

- **A const assert `BLOCK ≤ 64 KiB`.** It removes a shape that the
  README, ADR-0039 and ADR-0040 treat as supported, such as a 128 KiB
  NAND erase block.
- **`u32` offsets.** A format change for every image, to spend space
  that blocks under 64 KiB never use.

## Consequences

- A `Db` with blocks over 64 KiB flushes and compacts. It uses at most
  about 64 KiB plus one restart run of each data block, and at most
  64 KiB of each index block. The rest is padding. A 128 KiB block
  wastes up to about half of itself; pick a block of 64 KiB or less to
  use flash fully.
- The on-disk format is unchanged. A reader already read such blocks;
  blocks over 64 KiB still carry no entry points and inflate whole
  (ADR-0039, ADR-0040).
- `MIN_SLOT_BLOCKS` and `MIN_DEVICE_BLOCKS` grow for blocks over
  64 KiB, because a block holds less than the block. Shapes at or under
  64 KiB keep their numbers.

## References

- Issue #67 (the wedge), issue #68 (its next charter).
- SPEC §4.4 (data and index blocks).
- `src/sstable.rs` (`entry_fits`, `data_room`, `index_room`,
  `append_index`, `index_holds`), `src/compact.rs` (`should_split`,
  `key_run_blocks`).
- `tests/big_blocks.rs`; the `sstable` unit tests
  `an_entry_fits_only_where_its_restart_offset_fits_a_u16`,
  `greedy_packing_stays_within_the_block_bound_past_64_kib` and
  `an_index_block_stops_where_its_u16_offsets_do`.
