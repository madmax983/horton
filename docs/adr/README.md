# Architecture Decision Records

Each record captures one load-bearing decision: its context, what was
decided, and what it costs. The first eight record decisions already
made and described in [`SPEC.md`](../../SPEC.md). 0009–0013 record the
v0.17 redesign that fixed the architecture review's findings
([`ARCHITECTURE_REVIEW.md`](../ARCHITECTURE_REVIEW.md)).

ADRs 0001–0008 cite section numbers of the v0.16 `SPEC.md` (git
history keeps it); its §9 milestone log now lives in
[`docs/history/milestones-v0.1-v0.16.md`](../history/milestones-v0.1-v0.16.md).

| ADR | Decision |
|---|---|
| [0001](0001-poll-based-block-device.md) | Poll-based async `BlockDevice` trait; horton ships no executor |
| [0002](0002-no-std-no-alloc-caller-owned-memory.md) | `no_std`, no `alloc`, all memory caller-owned and sized by const generics |
| [0003](0003-double-buffered-manifest-commit.md) | Double-buffered manifest as the single atomic commit point; reserve-then-claim allocation (partly superseded by 0009, 0011) |
| [0004](0004-caller-driven-bounded-compaction.md) | Compaction is caller-driven, one output block per step, with caller-owned scratch (selection and outputs superseded by 0010) |
| [0005](0005-ingest-copies-and-grafts-at-l0.md) | Re-attached archive tables are copied in, relocated, and grafted at L0 |
| [0006](0006-caller-supplied-clock-for-ttl.md) | horton owns no clock; the caller supplies `now` for TTL reads and purges |
| [0007](0007-clock-block-cache.md) | CLOCK block cache inside `Db`, keyed by (table id, block id) |
| [0008](0008-hand-rolled-lz77-block-compression.md) | Hand-rolled per-block LZ77 compression flagged in the block trailer |
| [0009](0009-fixed-slot-table-allocator.md) | The table region is fixed slots, one table each; claim after commit, reserve for compaction |
| [0010](0010-split-output-compaction.md) | Compaction splits outputs at slot size and commits each, narrowing straddling inputs |
| [0011](0011-multi-block-manifest-and-edits.md) | Multi-block manifest copies, an optional copy ring, and commits staged as small edits |
| [0012](0012-nor-flash-endurance.md) | NOR endurance: `WriteBatch` group commit and a manifest ring; no page-program path yet |
| [0013](0013-capacity-errors-name-their-remedy.md) | `NoSpace` split into errors that each name their remedy |
| [0014](0014-cache-hits-reverify-crc.md) | Block-cache hits re-verify the CRC; no skip-on-hit, correctness over speed (superseded by 0016) |
| [0015](0015-tight-jobs-and-requested-compaction.md) | Tight jobs run at the reserve and never grow the region; `request_compaction` compacts below the triggers |
| [0016](0016-cache-hits-reverify-with-a-ram-checksum.md) | Only CRC-verified blocks are cached; hits re-verify against a per-chunk RAM checksum, not CRC-32 |
| [0017](0017-bucketed-bloom-and-ranged-reads.md) | Bloom probes stay in one 64-byte bucket; point reads fetch ranges of the footer and bloom blocks (`hrtsst03`; extended by 0020) |
| [0018](0018-detached-point-reads.md) | A point read is a memtable probe plus a table phase that runs without the `Db`; the caller keeps table writes away from detached readers |
| [0019](0019-detached-scans-block-pool-lazy-seek.md) | Scans read from parts and can run without the `Db` (the memtable copied a page at a time); a scan can be lent block buffers; a forward seek reads only the tables that hold its key |
| [0020](0020-bloom-filters-span-blocks-and-fold.md) | A bloom filter may span blocks; the writer builds it at full length and folds it to the table's entry count (`hrtsst04`) |
| [0021](0021-the-manifest-record-describes-a-table.md) | The manifest record names every section of a table and its filter's shape; readers, scans and compaction do not read footers (`hrtman09`) |
| [0022](0022-host-cache-hits-write-nothing-shared.md) | The host store's block cache: immutable entries and a per-thread view, so a hit takes no lock and writes nothing shared |
| [0023](0023-host-point-reads-take-no-lock.md) | The host store's point reads leave the request queue, and take no lock when a filter over the memtable says it cannot hold the key; flush and compaction shut a gate and wait for per-thread pins |
| [0024](0024-detached-compaction-merges.md) | A compaction job's merge runs without the `Db` (`Compaction::merge_detached`); the host store merges on its compaction thread outside the engine lock, and a write that waits for room gives the lock up |
| [0025](0025-two-compaction-jobs-at-a-time.md) | Two compaction jobs at a time (`Db::compact_step_in`, one job a lane); flush keeps a reserve for each lane that is stepped, and with two lanes pressure merges level 0 first; the host store has a compaction thread for each lane |
| [0026](0026-hot-path-pass-crc-codec-cache-memtable.md) | The hot path measured again: CRC-32 in three chains and across zero runs, a faster LZ77 codec, cache images lent in place (`CachePort::with_range`), no value buffer zeroed per probed table, and a sorted view of positions over the memtable; why no hardware CRC and no group commit across WAL blocks |
| [0027](0027-point-reads-inflate-to-the-key.md) | A point read inflates a compressed data block only as far as its key (a resumable decoder and a scan from the first entry), and leaves what the scan cannot decide to the whole-block search |
| [0028](0028-group-commit-across-wal-blocks.md) | Group commit across WAL blocks: `Db::write_group` commits the longest prefix of atomic units that fits, each inside one block, under one flush, visible only after it; open zeroes blocks a reordering device stranded past the recovered log, so a dropped write never comes back |
| [0029](0029-atomic-batches-across-wal-blocks.md) | An atomic batch may span up to 16 WAL blocks: `SPAN` and `CONT` op-byte flags and consecutive sequence numbers tie its blocks together, recovery replays it only when all are intact, open's scrub reaches 16 blocks past where recovery stopped; manifest `hrtman10` |
| [0030](0030-no-compression-in-shallow-levels.md) | Tables written into levels 0 and 1 store their data blocks raw (`Config::compression_from_level`, default 2): a table's blocks are packed by raw size, so compression saved no blocks there and cost a pass to write and to read |
| [0031](0031-point-reads-check-what-they-read.md) | A point read searches a cached data block where it lies and checks against the RAM checksums only the ranges it acts on (`CachePort::with_checked`); a search that fails on unchecked bytes checks the whole image, so a RAM fault is a miss, never `CorruptBlock` |
| [0032](0032-one-opener-per-host-store.md) | The host store locks `<store>.lock` before it opens the store: a second opener gets `StoreError::Locked`, not a WAL that two processes write over |
| [0033](0033-host-store-refuses-bad-input-first.md) | The host store checks its input before it writes: a size too small for the shape gives `StoreError::TooSmall` and leaves the file unsized; a CLI usage error or inverted range creates no file; `delete_range` and scans refuse `start > end` |
| [0034](0034-index-blocks-end-in-restart-offsets.md) | An index block ends in a trailer, the offset of every 16th entry and the count (`hrtsst05`, manifest `hrtman11`): a search binary-searches it and checks only the cached bytes it reads, for point reads and seeks; a shape whose index cannot hold one key's run of versions no longer builds |
| [0035](0035-scans-copy-only-what-they-check.md) | A scan keeps a map of the grains of each block buffer it has checked, copies from a cached data block only what it checks as it reads it (`CopyIn`), and takes the rest only when it reads further; a forward seek positions by the block's restarts; `CachePort::checks_ranges` |
| [0036](0036-drainer-stalls-on-wal-full.md) | The `multiwriter` drainer stalls on `WalFull`, as on a full memtable; `Drainer::compact_step` and `Drainer::resume` let the host recover in place, because a rebuild after `into_db` stops `durable` |
| [0037](0037-scans-over-a-kept-state.md) | A scan can be built in buffers its caller keeps (`ScanState`, `RevScanState`, `Scan::detached_in`): everything that decides whether a byte of them is read stays in the scan and starts fresh; the host store keeps one forward and one reverse state per reader thread, so a page zeroes nothing |
| [0038](0038-drainer-writes-the-prefix-it-can.md) | The `multiwriter` drainer writes the longest pending prefix that the `Db` takes: a burst over `CAP` or `ARENA` splits, the tickets before a bad ticket complete, `Drainer::bad_ticket` names it, and `Writer::put` checks the `Db`'s limits before the claim |
| [0039](0039-seeks-inflate-only-what-they-read.md) | A forward seek checks and inflates a compressed block's stream only as far as it reads, walking from the first entry; the buffer keeps the whole grains made and the decode, and a step past them goes on with it in one more lend, checking only the stream ahead; a parse error is believed only from the whole block |
| [0040](0040-entry-points-in-compressed-blocks.md) | A compressed data block of 8 to 64 KiB lists points its stream may be decoded from, cut at restarts about 2 KiB apart; a cached point read or seek decodes only the chunk it needs; every whole decode checks the table; no magic bump |
| [0041](0041-diff-retries-keep-their-entries.md) | A `Diff` retry with larger buffers uses `Diff::with_buffers`, which copies the entry that each side holds; a new `Diff` over used sources loses that entry |
| [0042](0042-drainer-reads-and-releases-snapshots.md) | The `multiwriter` drainer lends its `Db` for reads (`Drainer::db`) and frees a snapshot slot (`Drainer::release_snapshot`); a host reads the acknowledged prefix without `into_db`, which drops the pending tickets |
| [0043](0043-sweep-names-the-fenced-ticket.md) | `Drainer::sweep` returns `SweepOutcome::Fenced { ticket }` when it fences a dead writer, so the host can call `force_release_slot` and free the slot |
| [0044](0044-device-misses-inflate-from-their-chunk.md) | A forward seek that reads a compressed block with entry points from the device decodes from the chunk it lands in to the block's end, so no later step needs the cache or the device; every other scan or compaction read from the device inflates whole; no device read added, firmware unchanged |
| [0045](0045-blocks-over-64-kib-seal-before-a-u16-offset.md) | A data block seals before a restart would start past 64 KiB, and an index holds at most 64 KiB of entries, so `BLOCK` over 64 KiB flushes and compacts instead of wedging on `TableTooLarge` (issue #67); format unchanged |
| [0046](0046-rdel-blocks-cap-their-count.md) | An rdel block seals at 32,767 range tombstones as well as when its bytes run out, so its `u16` count never sets the bit the reader rejects; flushes of 32,768 or more tombstones no longer commit unreadable tables (issue #79); format unchanged |
| [0047](0047-writes-keep-a-flush-within-one-index.md) | Every write path refuses, with `TableFull`, an entry that would take the memtable's flush past what one index block names, so a flush of long entries never wedges on `TableTooLarge` (issue #81); format unchanged |
| [0048](0048-outputs-split-on-their-tombstone-share.md) | Each compaction output counts its own share of the merged range tombstones and ends before it would overflow its slot, instead of every output reserving the whole job's bound; an L0 job that still does not fit merges fewer tables. A store at `MIN_DEVICE_BLOCKS` with long-key tombstones keeps compacting (issue #82); format unchanged |
| [0049](0049-the-stall-count-starts-at-the-claim.md) | A drainer sweep of an empty ring resets the stall count, so a claim always gets its full budget of sweeps before a fence and idle sweeps no longer fence live writers early (issue #74); behaviour only |
| [0050](0050-compression-and-archive-borrow-idle-blocks.md) | Trial compression stages its stream in a block buffer the caller lends (compaction's read buffer, the `Db`'s decompression buffer during a flush) and keeps 16-bit positions in its hash table; the archive review reads through the `Db`'s block scratch. The ESP32-S3 peak drops from 114,336 to 102,008 bytes; encoder output unchanged up to 64 KiB blocks, format unchanged |
| [0051](0051-pressure-merges-a-lone-level-0-table.md) | Under region pressure a level above the bottom wants a job once it holds any table, level 0 included, so a lone L0 table merges into the level below instead of the store answering `RegionFull` with almost no data (issue #93); behaviour only |
| [0052](0052-compaction-estimates-count-the-index.md) | Compaction estimates an output at what one index block names when that is less than its slot, no commit takes the last free slot unless the job has not grown the region, and tight jobs take no neighbour from below (issues #90, #91); behaviour only |
| [0053](0053-tight-jobs-move-what-they-cannot-rewrite.md) | A tight job moves a lone source that overlaps nothing below with a manifest edit, at any level and of any size, instead of rewriting it into outputs that could never retire it (issue #98); behaviour only |
| [0054](0054-flush-and-open-borrow-the-block-scratch.md) | A flush's table writer builds its index in the `Db`'s block scratch, and `open()` recovers the manifest through it: `flush()` −4,088 and `open()` −4,096 bytes on the ESP32-S3 profile, peak 97,920; tables byte-identical, format unchanged |
| [0055](0055-compaction-cursors-per-shape.md) | `Compaction` takes its merge-cursor count as a const parameter (default 8); the ESP32-S3 profile holds 5, which caps a requested bottom-level consolidation at 4 small tables per job: `Compaction` −13,752 bytes, peak 84,168; format unchanged |
| [0056](0056-board-smoke-on-silicon.md) | A board smoke (`xtensa-board/`) runs the ESP32-S3 profile on a real chip's SPI flash: ROM-loaded image, watchdogs off, a register-free workload that the host also runs over simulated NOR with power cuts, acks checked across power cuts by `monitor.py`, RAM measured on the target; CI publishes the flashable image |
| [0057](0057-ci-jobs-in-xtask.md) | Every CI job is `cargo xtask <job>` (a separate `xtask/` workspace on smop); workflows only install toolchains and call it; `xtensa-check.sh` and the ground station's `build.sh` become `cargo xtask xtensa-check` / `wasm-build` |
| [0058](0058-deterministic-simulation-testing.md) | Deterministic simulation testing (`tests/dst.rs`): a seed fixes shape, medium, faults, workload and the interleaving of writer ops, detached reads and merges, checked against the model; `cargo xtask dst` soaks fresh seeds nightly. It found that a manifest commit failing with a device error may land: the next write now commits the manifest in RAM over it first; format unchanged |
| [0059](0059-nightly-dst-files-issues.md) | `cargo xtask dst --file-issues` (nightly): every seed runs, each failing seed's report becomes a GitHub issue (label `dst`) with seed, replay, plan, failure and trace; failures group by signature (first panic line, numbers as `#`), an open issue naming the seed or signature gets a comment instead; at most three new issues a run; the job stays red |
| [0060](0060-crash-tests-cover-compressed-blocks.md) | `tests/crash_compressed.rs` drops and tears (erased and in place) every block write of a script compressed from level 0, so crash points land inside compressed flushes and compaction seals; recovery must expose a model prefix holding every landed write, then keep working. DST seeds draw `compression_from_level` 0 a third of the time (issue #96) |
| [0061](0061-recovery-rereads-a-failing-block.md) | Recovery reads a block that fails its check again, up to `RECOVERY_READS` (3) reads, before it believes it: WAL scan, spanning-group replay, stranded-block scrub, manifest probe and body decode. A read glitch during `open` no longer passes for a torn block and silently drops acknowledged writes (issue #112); format unchanged |
| [0062](0062-bottom-rewrites-use-every-cursor.md) | A bottom-level rewrite reads no target, so it takes up to `CURSORS` tables and the range-tombstone merge gives every head to a source: 2 cursors consolidate the bottom level again (issue #108); format unchanged |
| [0064](0064-the-largest-useful-device.md) | `Db::MAX_USEFUL_DEVICE_BLOCKS` and `Db::useful_device_blocks(k)`: past this size a bigger region holds no more point data, because a table's one index block bounds it whatever its slot; the `RegionFull` remedies say so. Layout and format unchanged |
| [0065](0065-every-lane-scratch-carries-the-purge-cutoff.md) | Each job applies its own scratch's `purge_before`, so with two lanes the TTL purge remedy sets the cutoff on every lane's scratch; documented in the README, `compact_step_in`, `request_compaction`, `purge_before` and `RegionFull`, and pinned by a two-lane remedy test; no code or format change |
| [0066](0066-detached-quanta-check-the-manifest.md) | A detached merge quantum checks its job against the manifest it is given: if a live input is gone or a live table holds a block of its output, it writes nothing, returns `NeedsDb` and gives the job up (a reopened `Db` costs work, not data) |
| [0067](0067-one-nodes-tables-are-disjoint-within-a-level.md) | Below level 0 only one node's tables must be disjoint (in key order); other nodes' tables may overlap, and a job's targets and neighbours are its own node's tables, so interleaved nodes no longer wedge the store (#102). `ingest_table` gives each copy a fresh local id and returns `Ingested { id, attached }`; `IngestConflict` is gone. The in-store conflation gap is documented; format unchanged |
| [0068](0068-slots-fit-compactions-floor.md) | `MIN_SLOT_BLOCKS` is the larger of the flush bound and compaction's floor (full bloom + index + footer + `key_run_blocks(0)` + one range-tombstone block); the ESP32-S3 profile's minimum rises from 93 blocks, layouts above it are unchanged, smaller devices get `BadConfig` (issue #107) |
| [0070](0070-tombstones-look-for-the-key.md) | A bottommost tombstone stays for another node's older table only if that table holds a key it covers: the merge looks it up with a cursor it leaves idle, so a quiet node's table no longer wedges a store with tombstones (#125, #126). A job holds the tables it looks in against the other lane; format unchanged |

## Adding a record

A new decision gets a new ADR with the next number that neither `main`
nor an open pull request uses. **Do not add it to the table above.**
Put the row's text in the record's `Index:` line; `cargo xtask
fold-notes` adds the row when a release is prepared
([ADR-0093](0093-one-changelog-file-per-pull-request.md)). Until then
the newest records are only in this directory's file list. Existing records
are not rewritten when a decision changes: write a new ADR that
supersedes the old one, and change the old one's status to
`Superseded by ADR-NNNN`.

Template:

```markdown
# ADR-NNNN: Title

Status: Proposed | Accepted (vX.Y, YYYY-MM-DD) | Superseded by ADR-NNNN

Index: the decision in one or two sentences, for the table above

## Context
## Decision
## Consequences
## References
```

State consequences honestly, including the limits, and point
References at the SPEC sections the decision lives in.
