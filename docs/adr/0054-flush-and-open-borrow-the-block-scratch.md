# ADR-0054: A flush and `open()` borrow the `Db`'s block scratch

Status: Accepted (2026-12-09)

## Context

After ADR-0050 the ESP32-S3 profile peaked at 102,008 bytes: 90,504 of
structs plus the `flush()` future, 11,504 bytes, the largest. `open()`
came next at 7,216. Both held a block buffer while a `Db` buffer that
nothing could use sat idle.

- **The flush's index block.** `flush()` builds a `TableWriter` in its
  future, and the writer owns two blocks: the data block it fills and
  the index block it appends one entry to per sealed data block. The
  `Db`'s block scratch (`get_scratch`) serves point reads (`&self`) and
  manifest commits. A flush is `&mut self`, so no read can run, and its
  one manifest commit comes after the writer has written the index and
  footer. The scratch is idle for the writer's whole life.
- **`open()`'s recovery buffer.** `open()` declared a block of its own
  for `Manifest::recover_from`, and the future kept it to the end of the
  call, across WAL replay. `open()` is `&mut self` too.

`Compaction` cannot borrow the same way: its writer lives across
`compact_step` calls, between which the `Db` serves reads.

## Decision

- `TableWriter` takes a fourth type parameter, the index block's
  storage: `I: BorrowMut<[u8; BLOCK]>`, defaulting to `[u8; BLOCK]`.
  `TableWriter::new` builds the owned form as before;
  `TableWriter::with_index(base, k, index)` takes any storage, such as a
  lent `&mut [u8; BLOCK]`.
- `flush()` builds its writer with `with_index` over the `Db`'s block
  scratch. The manifest commit borrows the scratch again only after the
  writer's block is closed.
- `open()` recovers the manifest through the block scratch.

The lent block's prior contents do not matter: index entries are
written from the front, and `finish_meta` zeroes the gap between them
and the trailer before sealing (it already did, for a writer reused by
`restart`). A test writes the same rows through an owned index and
through lent blocks filled with `0x00`, `0xA5` and `0xFF`, compressed
and raw, and compares the device images byte for byte.

## Consequences

| ESP32-S3 profile | before | after |
|---|---|---|
| `flush()` future | 11,504 | 7,416 |
| `open()` future | 7,216 | 3,120 |
| **Peak** | **102,008** | **97,920** |

16,768 bytes under the unchanged 112 KiB budget. `flush()` is still the
largest future: its writer's data block (4 KiB) and the compressor's
hash table (2 KiB, held even when level 0 is stored raw).
`tests/profile.rs` now asserts `flush()` stays under two blocks and
`open()` under one.

- **No format or behaviour change.** The tables a flush writes are
  byte-identical.
- **API: additive.** Existing `TableWriter<BLOCK, BLOOM_BYTES, KEY_MAX>`
  spellings name the owned form, unchanged. `Compaction` keeps the
  owned form.

## Not done

The writer's data block could come from the block cache's slots, which
a flush does not read, but that empties the cache on every flush, a
read-latency cost, and a cacheless shape has no slots to lend. The
largest remaining item in the profile is `Compaction`'s eight merge
cursors, 4,280 bytes each; cutting their number changes which tables
bottom-level consolidation merges per job, a behaviour change decided
separately.
