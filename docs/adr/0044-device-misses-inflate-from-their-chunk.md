# ADR-0044: A seek's device read inflates from the chunk it lands in

Status: Accepted (unreleased, 2026-11-30)

## Context

Since ADR-0040, a compressed data block of 8 to 64 KiB lists entry
points, and a cached read decodes only the chunks it needs. A point read
does this for a block it reads from the device too: the block's image
is checked by its CRC and then searched where it lies
(`lookup_image`). A forward seek does not. A seek that misses the cache
reads the block, checks its CRC and inflates the whole stream into its
buffer, then searches it. Over the full key range of the host store at
1 M keys, most seeks read their data block from the device, and that
inflate is a tenth of the seek (`Inflate::run`, 20,400 instructions of
199,800 after `docs/THROUGHPUT.md` step 27, measured for step 28).

A seek is different from a point read in one way: its cursor reads on.
The steps after the seek, in later calls, may need any part of the
block from the head on. If the seek kept only a short decode, as a cache
lend does (ADR-0039), a step past it would need the rest of the stream.
The cache's copy of the block can serve that, but it may not be there.
On firmware the cache holds two blocks, and a scan of four levels reads
more blocks than that between steps.

So the question was not only how much to decode, but where the rest
comes from, and whether that costs device reads. A device read is the
expensive thing on SPI flash: about 100 µs for 4 KiB, far more than the
inflate saved.

## Decision

On a device miss, a forward scan's load (`Take::Prefix`: a seek, a park,
a value of the head) of a compressed block that carries a table of
entry points is decoded from the chunk the seek lands in to the block's
end (`Blocks::decode_fetched`, `Blocks::decode_part`):

- The device read is split from the inflate:
  `sstable::read_data_image` reads the image into the scan's scratch
  and checks its CRC; `decode_fetched`, synchronous, decodes it.
- `decode_part` runs the same machinery as a cache lend
  (`lend_prefix`: the head search over the table, the decode, the
  prefix gate) over the CRC-checked image, with a check that always
  holds: the CRC has vouched for every byte. It passes the lend count
  that decodes to the block's end (`REST`, `prefix_step`), so the decode
  stops only there.
- A decode begun past chunk 0 that reaches the block's end checks the
  heads against the restart array it has decoded (`heads_hold`, in
  `lend_prefix`, so a cache lend's decode that runs to the end checks
  them too). A table that fails is `CorruptBlock`.
- A decode that keeps no whole grain (a chunk whose point lies in the
  block's last grain) is dropped, and the block is inflated whole, so
  that the buffer holds it.
- The buffer then holds every grain from the chunk's floor to the end,
  and the kept decode (`Resume`), as after a cache lend. No later step
  over the block needs the cache or the device: a step reads grains the
  buffer holds.
- Every other read a scan or compaction makes from the device is
  inflated whole, as before (a point read decodes only its key's chunk,
  `lookup_image`, since ADR-0040): a raw block, a
  block with no table (every block under 8 KiB, so all of the
  firmware's 4 KiB blocks, and every block an older build wrote), a
  reverse scan, a cursor's crossing into its next block, compaction.
  A decode that cannot settle part way (a table that does not parse, a
  decode error) also goes whole, and the whole path reports.

A seek that lands in chunk 0 decodes the whole block from its start,
and that decode checks the table as a whole inflate does.

`sstable::read_data_block` keeps its own body rather than calling
`read_data_image`. Through the extra future level, every future that
holds it grew by 48 bytes on the ESP32-S3 profile.

## Alternatives

Measured in a design panel of three prototypes, each judged on
correctness, speed and simplicity (host store at 1 M keys, 16 KiB
blocks; firmware-shaped stores at 4 KiB with a two-block cache and 16
KiB with eight, with and without a scan pool):

- **A short decode, the rest through the cache** (as a cache lend
  keeps it). The best seek of one entry: −8.6% in instructions against
  −3.5%. But it added device reads: +4.1% per seek at a page of ten on
  the host, +2.7% at a hundred, and up to +9.2% on the 4 KiB firmware
  store with a pool. The extra reads were not re-reads of the block.
  Each lend that went on with the decode marked the block used in the
  cache's CLOCK, so the scan's data block stayed and index blocks were
  evicted instead. Rejected: a device read costs far more than the
  inflate it saves. Limiting it to blocks with a table still added
  1.7% to 4.2% reads at 16 KiB with eight blocks.
- **The same, with the block inserted hot.** +19% device reads per seek
  at 16 KiB with eight blocks: hot data blocks pushed out index blocks.
- **Keep the raw image and go on from it.** The scan's read scratch
  would be tagged with the block it holds, and a step past the decode
  would go on from it with no lend and no device read. This measured
  best: −8.5%, −5.3% and −1.5% at pages of 1, 10 and 100, reads equal
  or fewer. But the scratch is shared with every other device read and
  range-tombstone probe, so each writer of it must clear the tag, and
  nothing but convention would enforce that. The kept image sits in RAM
  with no sum, and a flip in it that decodes to a parseable value would
  be a wrong answer. Since ADR-0035, a lend's flip is a miss, never an
  answer. Most of its firmware read savings came from using the scratch
  as one more cache slot, which works under a whole inflate as well and
  is a lever of its own. Rejected for this step.
- **Check the points below the chunk by walking the stream.** The CRC
  has vouched for the whole stream, so a walk of its token headers from
  the start to the chunk's point, decoding nothing, would check every
  point below as a whole inflate does, and a device-read seek would
  trust nothing. Built and measured in review: the walk cost 14,000
  instructions, about what decoding the same stream does (the decode's
  copies are cheap; its cost is reading tokens), and the seek's gain
  fell from −3.5% to −0.7% at a page of 1. Not taken; the class is the
  one cached seeks already accept.
- **Stop at the head plus a step, then finish to the end from the
  scratch before anything reuses it.** It never adds a read either. It
  measured +1.2% at a page of 100, because nearly every seek's step
  finishes the block anyway, and it needs the same tag.

## Consequences

- **Speed** (`docs/THROUGHPUT.md`, step 28). Host store, 1 M keys, one
  reader, instructions per seek over the full key range: −3.5% for a
  page of 1 (199,764 to 192,684), −2.6% for 10, −0.5% for 100. The
  inflate falls from 20,400 instructions to 10,700, and the decode
  from the chunk and the head search add about 3,000. Cached seeks
  are level (+0.05% to +0.09%: a cached decode that runs to the end
  now checks the heads, about 500 instructions at a page of 100), and
  point reads and reverse scans too (0, +0.01%). Device
  reads, cache hits and misses per op are the same as before, to three
  decimals, in every workload. In wall clock (one reader, medians of 6
  interleaved pairs) every row is level within the run-to-run noise
  (±15%): −2% to +5%. A full-range seek also reads the device, a
  `pread` and a CRC of 16 KiB, which these instructions do not count.
- **Firmware.** No change. Its 4 KiB blocks carry no table, so they
  read as before. On the firmware-shaped stores (4 KiB with two cache
  blocks, 16 KiB with eight; pools of 0 and 4; pages of 1, 10 and 100;
  compression from level 0 and from level 2) device reads per seek and
  the answers are the same as before in all 24 rows.
- **RAM.** None. Every future on the ESP32-S3 profile is the size it
  was, and the peak stays 114,176 bytes.
- **Trust.** A seek that lands past chunk 0 decodes from its chunk's
  point to the block's end. Every point that decode reaches is checked
  as a whole decode checks it (the stream's offset and the output's at a
  token's start, no match reaching below it), and at the end every head
  is checked against the restart array the decode has made
  (`heads_hold`). The points below its chunk, and the chunk's own, are
  trusted, as a cached seek trusts them (ADR-0040). That is ADR-0027's
  class, a block written wrong and checksummed, and the writer checks
  every table it writes by this same walk of its stream
  (`compress::points_hold`) before it writes it. Before this, a device
  read checked the table whole, so such a block was `CorruptBlock` to
  every seek that missed the cache and could answer wrongly to one that
  hit it; now both trust it alike. Review built such a block: a point
  moved into a value whose bytes parse as tokens decodes fake entries
  and falls back into step with the stream, and 88 of 1,827 such
  blocks answered with a fake entry. A whole inflate refuses every one,
  and so do reverse scans, compaction and a completion. The bytes a
  seek decodes are CRC-checked bytes: nothing writes the scratch
  between the CRC check and the decode, which is synchronous. RAM flips
  are not involved: nothing is kept but the decoded grains, as after a
  whole inflate.
- **Tests.**
  - `scan::tests::prefix`:
    - a seek over a device read lands in the chunk a lend's search
      chooses, answers as the whole block does, and leaves its buffer
      holding every grain from the chunk on, its decode at the block's
      end;
    - a device read stays whole for a load other than a forward scan's
      (`Ranged`, `Whole`), a block with no table (4 KiB), and a raw
      block;
    - a wrong table (450 tables with a field moved, and a plain stream
      given a point) is `CorruptBlock` to a device-read seek from the
      start; one past it, over these tables, answers as the intact
      block or is `CorruptBlock`, and the completion after it refuses
      the table;
    - a head moved onto a parseable entry inside another entry's value
      is `CorruptBlock` to every device-read seek it would have misled,
      and to a cached seek's decode once that runs to the block's end;
    - a point moved into a value whose bytes parse as tokens, so that a
      decode from it falls back into step with the stream: over several
      hundred such blocks, a whole inflate refuses each, a device-read
      seek ends, and the completion after an answer refuses the table.
  - `tests/entry_points.rs`: forward scans of pages of 1, 10 and 100
    from 38 starts, uncached and through a two-block cache, with and
    without a pool, and of 3 entries from a start between every two of
    the store's 8,000 keys, make exactly as many device reads and yield
    the same entries over the store as over the same store with its
    tables zeroed, where every block inflates whole.
  - Mutants that stop the decode short of the block's end (lend 0 or
    1), drop the forward-scan gate, or turn the path off each fail a
    test. Dropping the table gate is equivalent: with no table a decode
    starts at the block's start and runs to its end, so it is the whole
    inflate.

- **Review.** Three rounds of independent reviewers by dimension, each
  finding checked by a skeptic. Round 1 (state, trust, tests) found
  two:
  - A seek whose chunk's entry point lies in the block's last 256-byte
    grain kept no whole grain, so the buffer was left empty and the
    cursor's next step read the device again: two reads more for 4 of
    8,000 seeks between keys. Such a decode now falls back to the whole
    inflate, which keeps the block.
  - A head moved onto a parseable entry inside a value made a seek skip
    ten keys where main said `CorruptBlock`. ADR-0040 accepted that for
    partial reads because ruling it out meant decoding the restart
    array; this decode has always decoded it, so the heads are checked
    there (Trust, above).

  Round 2 (the trust claim, the cache paths the heads check now runs
  in, completeness) found:
  - A point moved into a value whose bytes parse as tokens: the decode
    begun there makes fake entries, falls back into step with the
    stream, and passes every later check; a device-read seek answered
    with a fake where main said `CorruptBlock`. Walking the stream below
    by its token headers rules it out, and was built, but cost about
    what it saved (Alternatives, above). The class is ADR-0040's and is
    stated (Trust, above); a test pins what holds.
  - No test reached the heads check on a cached decode, and ADR-0040
    still listed a point read's device read among the whole decodes.

  Each fix has a test that fails without it. Round 3 (the final code,
  and the docs against it) found no code defect; both test suites pass,
  and each mutant named above fails a test. It found sentences that
  said every other device read inflates whole, where a point read's
  does not; they are corrected.

## References

- [ADR-0027](0027-point-reads-inflate-to-the-key.md) (the trust class),
  [ADR-0035](0035-scans-copy-only-what-they-check.md),
  [ADR-0039](0039-seeks-inflate-only-what-they-read.md),
  [ADR-0040](0040-entry-points-in-compressed-blocks.md).
- `src/scan.rs`: `Blocks::load_with`, `decode_fetched`, `decode_part`,
  `lend_prefix`, `heads_hold`, `REST`; `src/sstable.rs`:
  `read_data_image`.
