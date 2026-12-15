# ADR-0060: Crash tests cover compressed flushes and compaction seals

Status: Accepted (2026-12-14)

## Context

ADR-0050 moved the compressor's staging into borrowed buffers: a flush
stages compressed blocks in the decompression scratch, a compaction seal
in its `raw` buffer, and the archive review reads through `get_scratch`.
Snag's report on it (issue #96) found no bugs and left one charter open:
crash points inside a compressed flush and a compressed compaction seal,
"recovery must expose old or new, never a mix".

No test covered that. The crash injectors (`crash_flush.rs`,
`crash_compact.rs`, `crash_torn.rs`, `crash_ttl.rs`) run with the default
`compression_from_level` of 2, where level 0 flushes and level 1
compaction outputs are raw, and their scripts never reach level 2. The
deterministic simulator (ADR-0058) also ran every seed at the default,
on regions small enough that few runs compress anything.

## Decision

### An exhaustive crash sweep over a compressed script: `tests/crash_compressed.rs`

A fixed script of 14 rounds (six puts, deletes or range deletes over a
40-key pool, a flush, then compaction to idle) runs with
`compression_from_level(0)`, so every flush and every compaction output
compresses its data blocks. A premise test checks that compressed blocks
appear at level 0 and below it, so the sweep cannot quietly fall back to
raw blocks.

Each of the script's 174 block writes is then the fault point in turn,
at five tear lengths: nothing lands, 1 byte, half a block, all but the
CRC, and the whole block (the fault strikes right after it). A second
sweep tears in place: the torn block keeps its old bytes past the tear.
Table slots are recycled, so that tail is often an older table's
compressed data.

The oracle, at every point: after a reopen the store passes
`check_invariants` and holds exactly the model's map after some prefix of
the script's writes. The prefix includes every write whose device writes
all landed, and no write that started after the fault. The reopened store
then compacts to idle, takes a new write, flushes and reopens to the same
map, so the orphaned compressed blocks of a lost job are reclaimed, never
read.

### The simulator draws the compression threshold

`Plan` gains `compress_from`: 0 for a third of the seeds, the default
otherwise. It is drawn after every other plan draw, so a seed's shape,
medium and fault rates keep their meaning; the runs of seeds that draw 0
change. The plan prints it, so a failing seed's report says which.

## Consequences

- Every crash and tear point of a compressed flush and a compressed
  compaction seal is now a test, in both erase-first and in-place tear
  models. Both sweeps pass on the current code: issue #96's charter finds
  no bug.
- The sweeps take about 0.7 s in release and 22 s in debug.
- DST sweeps (the fixed seeds in `cargo test` and the nightly soak) now
  run a third of their seeds fully compressed. 6,000 fresh seeds passed
  before this landed.
- Not covered: crash points inside an archive commit of compressed
  tables (`tests/archive.rs` crashes run at the default threshold), and
  the encoder's over-64 KiB path, which needs blocks larger than any
  crash test's shape.

## References

- SPEC §4.5 (the manifest as the crash-safe root), §4.4 (SSTable data
  blocks), ADR-0008 (block compression), ADR-0050
  (borrowed buffers), ADR-0058 (deterministic simulation).
- Issue #96.
