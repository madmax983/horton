# ADR-0046: Rdel blocks cap their count at 32,767

Status: Accepted (v0.21, 2026-12-05)

## Context

An rdel block (SPEC §4.4) holds range tombstones and ends in a `u16`
entry count. Rdel blocks are never compressed, so the reader treats bit
15 of that count, the compression flag on data blocks, as corruption
(`rdel_count_verified`).

The writer packed tombstones into a block by bytes alone
(`plan_rdel_blocks`, `RdelWriter::push`) and narrowed the count with
`u16::try_from` when it sealed. ADR-0045 capped the other `u16` fields
for blocks over 64 KiB, but not this one. The smallest tombstone is 14
bytes (12 of header and a 1-byte start and end), so a block of about
448 KiB or more can take 32,768 of them by bytes. Issue #79 found two
failures:

- **32,768 to 65,535 tombstones in one block.** The flush returns `Ok`
  and commits a table the reader rejects. Every read and every
  compaction then fails with `CorruptBlock`, through any key, before
  and after a reopen. That is data loss: acknowledged writes can no
  longer be read.
- **65,536 or more.** `u16::try_from` fails, and the flush returns
  `TableTooLarge` on every retry and reopen: the write wedge of issue
  #67 again.

## Decision

An rdel block holds at most `MAX_RDEL_PER_BLOCK` = 32,767 tombstones.

- **Writer.** `plan_rdel_blocks` and `RdelWriter::push` seal the
  current block when the next tombstone no longer fits its bytes *or*
  the block already holds 32,767. The plan and the writer keep the same
  rule, so the section's planned block count stays exact.
- **Seal.** `seal_rdel_block` refuses a count past the cap with
  `TableTooLarge` before it writes, so no path can commit a count the
  reader rejects.
- **Bounds.** The slot bound (`max_flush_blocks`), the per-block floor
  (`rdel_entries_per_block`) and compaction's dry-run bound
  (`RdelDryRun::blocks_bound`) pass the cap to `packed_blocks_bound`, so
  a block sealed on its count is still counted. With fewer than 32,767
  entries the cap adds nothing to any bound.

Not done:

- **A `u32` count.** A format change for every image, for a limit only
  blocks over about 448 KiB reach.
- **Using bit 15.** Rdel blocks have no compressed form, so the bit
  could carry the count. Keeping it as a corruption check costs at most
  one more block per 32,767 tombstones and keeps the reader's check.

## Consequences

- A flush or compaction of any number of range tombstones writes rdel
  blocks the reader accepts, at any block size.
- The on-disk format is unchanged. Tables with blocks under about
  448 KiB are byte-identical. A table written before this fix with a
  count of 32,768 or more was already unreadable, and still is.
- `MIN_SLOT_BLOCKS` and `MIN_DEVICE_BLOCKS` change only for shapes with
  a memtable of 32,767 entries or more.

## References

- Issue #79 (the bug), issue #80 (the session that found it).
- SPEC §4.4 (rdel block); ADR-0045 (the other `u16` limits).
- `src/sstable.rs` (`MAX_RDEL_PER_BLOCK`, `plan_rdel_blocks`,
  `RdelWriter::push`, `seal_rdel_block`, `rdel_entries_per_block`,
  `max_flush_blocks`), `src/compact.rs` (`RdelDryRun::blocks_bound`,
  `rdel_blocks_bound`).
- `tests/big_rdel.rs`; the `sstable` unit tests
  `rdel_blocks_seal_at_32_767_entries_at_any_block_size` and
  `an_rdel_block_never_seals_a_count_with_bit_15_set`.
