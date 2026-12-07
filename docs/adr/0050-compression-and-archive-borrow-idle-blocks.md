# ADR-0050: Compression and the archive review borrow idle block buffers

Status: Accepted (v0.22, 2026-12-07)

## Context

The ESP32-S3 profile peaked at 114,336 bytes of a 114,688-byte budget
(`tests/profile.rs`), 352 bytes to spare. Any new feature broke the
gate; ADR-0048 already had to give up a second range-tombstone stream
(1,640 bytes) for that reason. The peak was the structs (96,656) plus
the largest `&mut self` future: `archive_commit()` at 17,680, with
`flush()` at 17,648 just behind it.

Three buffers in those numbers held nothing most of the time:

- **The compressed-stream staging.** `CompressScratch<BLOCK>` owned a
  `BLOCK`-sized `out` buffer beside its hash table. A data block is
  compressed into `out`, and the stream is copied back into the block at
  once, so `out` is dead between seals. `Compaction` owned one (in its
  scratch) next to `raw`, the physical-read buffer its cursors share,
  which is equally dead between fills, and fills and seals never overlap.
  `flush()` held one in its future while the `Db`'s decompression buffer,
  used only by point reads, sat idle (a flush is `&mut self`).
- **The hash table's width.** 1,024 buckets of `u32` positions (4 KiB).
  A match never reaches more than 32 KiB back, so the low 16 bits of a
  position, widened from the current one, name every candidate the
  encoder can use.
- **The archive review's entry stream.** `EntryStream` owned a physical
  read buffer beside its cursor, and its `async fn open() -> Self` built
  both in its own future before moving them into the caller's: two
  copies of 8.4 KiB live across the first read. The `Db`'s block scratch
  is free whenever the stream reads (the point probes borrow it only
  while they run).

## Decision

- `CompressScratch<BLOCK>` keeps only the hash table, as `u16` low
  position bits (2 KiB, `u16::MAX` empty). `compress` and
  `compress_chunked` take the staging buffer as a `&mut [u8; BLOCK]`.
  The writer takes a `Compressor { scratch, out }` pair in place of
  `&mut CompressScratch`.
- Compaction stages in its `raw` buffer; `flush()` stages in the `Db`'s
  decompression buffer.
- `EntryStream` is built empty in the caller's future (`new`), then
  opened in place, and reads through a buffer the caller lends to each
  `open` and `advance`: `archive_commit` lends the `Db`'s block scratch.

## Consequences

| | before | after |
|---|---|---|
| `Compaction` | 59,800 | 53,648 |
| **Structs** | **96,656** | **90,504** |
| `archive_commit()` future | 17,680 | 6,104 |
| `flush()` future | 17,648 | 11,504 |
| **Peak** | **114,336** | **102,008** |

12,680 bytes under the unchanged 112 KiB budget. `flush()` is now the
largest future.

- **No format or behaviour change.** For every block up to 64 KiB the
  narrow table finds exactly the candidates the wide one did (a stored
  position is below the current one, and a distance up to 32 KiB is
  exact in 16 bits), so the encoder's output is byte-identical;
  `tests/compress.rs` pins it with digests taken from the v0.21.0
  encoder over 4, 16 and 64 KiB blocks, entry points included.
- **Past 64 KiB** a position's low bits can alias one 64 KiB further
  on, and a position whose low bits are `0xFFFF` is not remembered. The
  encoder checks the four bytes at every candidate and its window, so
  the stream is still correct and decodes the same way; it may take a
  different match or miss one, so a block that size may compress a
  little differently than under v0.21. Readers are unaffected.
- **API change** (pre-1.0, minor version): `CompressScratch::compress`
  and `compress_chunked` take an output buffer, `compressed()` is gone,
  and `TableWriter::push`, `seal_data`, `finish` and
  `sstable::write_table` take `Option<&mut Compressor<'_, BLOCK>>`.
  A caller that wrote tables by hand lends any block buffer that is idle
  while the writer seals.
- The archive review reads through the `Db`'s block scratch, borrowed
  from its `RefCell` for each read. `archive_commit` is `&mut self`, so
  nothing else can hold it; a failed borrow would report `Error::Busy`,
  as `get` does, never panic.
- `tests/profile.rs` asserts the new shapes: the hash table is 2 KiB,
  `archive_commit` holds one block buffer, `flush` holds no staging
  buffer.

## References

- `BUDGET.md` (the measured table and history), `tests/profile.rs`.
- ADR-0008 (the LZ77 codec), ADR-0040 (entry points), ADR-0045 (blocks
  over 64 KiB), ADR-0048 (the stream it could not afford).
- `src/compress.rs` (`CompressScratch`, `Compressor`), `src/compact.rs`
  (`EntryStream`), `src/db/flush.rs`, `src/db/archive.rs`.
