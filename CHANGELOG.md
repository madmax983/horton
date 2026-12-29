# Changelog

All notable changes to horton are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Entries up to
0.16.0 are extracted from the milestone log in `SPEC.md` §9. Dates are
given where SPEC records one.

Before 1.0 the on-disk format is not compatible across minor versions:
old images are rejected (for example as `CorruptManifest`), never
misread (SPEC §4.5).

## [Unreleased]

### Changed

- **`open()` refuses a store written under another layout, every time**
  (issue #148, ADR-0086). After a change of `block`, `key_max`, `levels`,
  `tables_per_level`, the manifest copies or the device size, a store
  that had not flushed yet could open as empty, and one that had was
  refused at some moments and not at others. Every manifest copy now
  carries a digest of the layout, and a mismatch is the new
  `Error::LayoutChanged`: nothing is damaged or written, and the old
  settings still open the store. The first `open()` of a blank device now
  reads the manifest and WAL regions once and writes one manifest block.
- **The manifest format is `hrtman12`.** Images from v0.20 to v0.22 open
  and keep their data. Those versions refuse an image once this one has
  committed to it.
- `get` of a stored value longer than a lowered `val_max` returns
  `ValueTooLarge { len, max }`, not a `BufferTooSmall` that no buffer
  satisfied. The README now says that `val_max` may grow and must not
  shrink below a stored value (issue #148).

### Fixed

- **Two power cuts in a row, each inside a manifest commit, no longer
  lose acknowledged writes.** After the reopen between them, the second
  commit reused the number of the torn first one, and blocks of both could
  pass as one manifest. Only shapes whose manifest spans several blocks
  were affected. Recovery now numbers past what a torn commit left
  (ADR-0086, `tests/manifest_commit_error.rs`).
- **A quiet node's table no longer stops every tombstone from
  dropping** (issues #125 and #126, ADR-0070). A bottommost tombstone
  stayed whenever *any* older table of another node overlapped its
  job's key range, whether or not that table held the key. One
  two-key table from a retired node was enough: deletes, expired
  values and range deletes piled up until the store stopped taking
  writes (52 live keys, 20,329 entries), and stores whose nodes
  interleave gave back much less than the README purge loop promises.
  Compaction now looks the key up in those tables, with merge cursors
  it leaves idle, and keeps only the tombstones that hide something.
  Reads and the format are unchanged; single-node stores do no extra
  I/O. A `Compaction` grows by 48 bytes on the ESP32-S3 profile.

- **A read glitch during `open` no longer loses acknowledged writes**
  (issue #112). Recovery took a WAL block or manifest copy that failed
  its CRC once (a bit flipped on the bus) for a torn write: it stopped
  the log there, or fell back to the older manifest, and `open`
  returned `Ok` without the writes after it. Recovery now reads a block
  that fails its check again, up to `RECOVERY_READS` (3) reads, before
  it believes it; a torn block fails every read. No cost on the write
  path or on an open after a clean shutdown (ADR-0061,
  `tests/read_glitch_at_open.rs`). Format unchanged.

- **A detached merge quantum on a stale scratch** (its `Db` reopened,
  or another job committed into its slot, both outside the documented
  contract) no longer writes over a live table. `merge_detached` checks
  its job against the manifest it is given and, if an input is gone or
  a live table holds a block of its output, writes nothing, returns
  `NeedsDb` and gives the job up (issue #111, ADR-0066). Format
  unchanged.
- **A shape whose table slot held a flush but not a compaction output**
  (the ESP32-S3 profile from its old minimum of 93 blocks up to 110, or
  any 4 KiB shape with a small memtable) wedged on the first level-0
  job that held a range tombstone: `compact_step` failed
  `TableTooLarge` on every step and `flush` answered `NeedsCompaction`
  forever. `MIN_SLOT_BLOCKS` now also covers compaction's floor, so
  `MIN_DEVICE_BLOCKS` rises for those shapes; a device below the new
  minimum gets `BadConfig` at `open()`, and layouts at or above it are
  unchanged (issue #107, ADR-0068).
- **Two or more nodes' stamped tables no longer wedge a store**
  (issue #102, Snag #103, ADR-0067). Compaction jobs are pure-node, and
  a foreign table overlapping a job's range vetoed it; at the bottom
  level the veto never cleared, so nodes writing interleaved keys left
  one table per alternation and the store answered `RegionFull` for
  good with 14 one-byte values in 16 slots (range tombstones' exclusive
  ends did it for adjacent ranges too). Now only one node's tables must
  be disjoint within a level: a job's targets are its own node's
  tables, and other nodes' tables may overlap them. Reads already rank
  every covering table by version. Format unchanged; a store with
  overlapping nodes' tables reads the same in 0.22, whose compaction
  vetoes those jobs as before.

- **A manifest commit that fails with a device error but lands** (a
  write that reports EIO after reaching the medium, a NOR program that
  fails after its last byte, a device flush that lands part of its
  cache) no longer lets recovery pick a manifest naming a table slot the
  `Db` had reused: acknowledged writes could read back as
  `CorruptBlock` after the next power cut. The `Db` now commits the
  manifest in RAM over that copy before its next write of any kind
  (ADR-0058, `tests/manifest_commit_error.rs`). Format unchanged.

### Changed

- **`ingest_table` gives each table a fresh local id** and returns
  `Ingested { id, attached }` instead of `bool` (Snag #103, ADR-0067).
  Two primaries both number their first table 0, so a replica's second
  ingest was refused with `IngestConflict { id: 0 }`. A retry is now
  recognised by the descriptor's other fields and origin, not its id.
  `Error::IngestConflict` is gone.

- **The TTL purge remedy names every lane's scratch** (Snag #114,
  ADR-0065). Each compaction job applies its own scratch's
  `purge_before`, so a host stepping two lanes must set the cutoff on
  both scratches; set on one, the other lane's jobs move expired values
  down a level and the remedy frees much less. The README gains a
  two-lane form of the remedy, and `compact_step_in`,
  `request_compaction`, `Compaction::purge_before` and
  `Error::RegionFull` say so. Docs and a test only.

### Added

- **Crash tests over compressed blocks** (`tests/crash_compressed.rs`,
  ADR-0060): every block write of a script that compresses every flush
  and compaction output is dropped or torn in turn (onto erased blocks
  and in place), and the reopened store must hold every landed write and
  nothing started after the fault, then keep working. The deterministic
  simulator now runs a third of its seeds with
  `compression_from_level(0)` (issue #96).
- **`Db::MAX_USEFUL_DEVICE_BLOCKS` and `Db::useful_device_blocks(k)`**
  name the device size past which a bigger region holds no more point
  data: a table's one index block bounds it whatever its slot. The
  `RegionFull` remedies in the README and SPEC now say where "a bigger
  region" stops working (issue #109, ADR-0064,
  `tests/region_ceiling.rs`). Format and layout unchanged.
- **Deterministic simulation testing** (`tests/dst.rs`, ADR-0058): a
  seed fixes the store's shape, the medium (block device, volatile write
  cache, or NOR flash through `FlashBlockDevice`), transient errors,
  `Pending` returns, torn power cuts, read flips, the workload and the
  interleaving of writer ops, detached reads and detached merges; every
  read and every reopen is checked against the model, and a failing seed
  replays from `HORTON_DST_SEED`. `cargo test` sweeps a fixed range;
  `cargo xtask dst` and the nightly `dst` workflow soak fresh seeds.
- **Nightly simulation failures file issues** (ADR-0059): the nightly
  `dst` workflow runs `cargo xtask dst --file-issues`, which runs every
  seed past the first failure and turns each failing seed into a GitHub
  issue labelled `dst` (seed, replay command, plan, failure, trace).
  Seeds that fail the same way, numbers aside, share one issue, and an
  open issue for the seed or the same failure gets a comment instead of
  a new one. The run still goes red.

- **A board smoke for a real ESP32-S3** (`xtensa-board/`, ADR-0056):
  the ESP32-S3 profile on 1 MiB of the chip's own SPI flash through
  `esp32s3::SpiFlash`, a functional suite, a record stream that every
  boot verifies against a model, acks that `monitor.py` checks across
  resets and power cuts, and horton's RAM measured on the target. Its
  workload also runs on the host over simulated NOR with torn power
  cuts (`tests/board_workload.rs`). The `xtensa` workflow builds the
  flashable image and runs on pull requests that touch the ESP32-S3
  port. The procedure is `docs/esp32s3-board-runbook.md`.
- **`cargo xtask <job>`** (`xtask/`, ADR-0057): every CI job's steps are
  Rust on the `smop` crate, and the workflows only install toolchains
  and call it, so `cargo xtask ci` runs locally what CI runs, on any OS.
  `xtensa-check.sh` and the ground station's `build.sh` are replaced by
  `cargo xtask xtensa-check` and `cargo xtask wasm-build`.

- **`Compaction` takes its merge-cursor count** as an optional fifth
  const parameter, `CURSORS` (2 to `COMPACTION_KMAX`, default 8;
  `compaction_cursors:` in `db_types!`), and `Compaction::sources()`
  reports the tables the current job reads (ADR-0055). Each cursor is a
  block of RAM. Fewer cursors cap a requested bottom-level consolidation
  at `CURSORS - 1` small tables per job; it must exceed
  `tables_per_level` (a compile-time check in `compact_step`).

### Changed

- **The ESP32-S3 profile holds 5 compaction cursors** and peaks at
  84,168 bytes (`Compaction` −13,752; ADR-0055).

- **The ESP32-S3 profile peaks at 97,920 bytes, down from 102,008**
  (ADR-0054). A flush builds its table's index block in the `Db`'s
  block scratch instead of its own (`flush()` −4,088), and `open()`
  recovers the manifest through that scratch (−4,096). Tables are
  byte-identical. **API (additive):** `TableWriter` takes an optional
  fourth type parameter, the index block's storage (default
  `[u8; BLOCK]`, owned), and `TableWriter::with_index` builds one over
  a lent `&mut [u8; BLOCK]`.

## [0.22.0] - 2026-12-09

**The on-disk format is unchanged** (manifest `hrtman11`, SSTable
`hrtsst05`): v0.22 opens v0.21 and v0.20 images and archives, and they
open v0.22's. A minor release, not 0.21.1, because the compression and
table-writer API changed (below). Three compaction fixes for stores
that livelocked, wedged for good or answered `RegionFull` early (#90,
#91, #93, #98), and an ESP32-S3 profile 12 KiB smaller.

### Changed

- **The ESP32-S3 profile peaks at 102,008 bytes, down from 114,336**
  (12,680 under the 112 KiB budget; ADR-0050). Trial compression stages
  its stream in a block buffer the caller lends instead of one it owns
  (compaction lends its physical-read buffer, a flush the `Db`'s
  decompression buffer), and its hash table keeps 16-bit positions
  (2 KiB, was 4 KiB). The encoder's output is byte-identical for blocks
  up to 64 KiB; past that it may pick a different (still correct) match.
  The archive review reads through the `Db`'s block scratch.
  `Compaction` −6,152 bytes, `flush()` −6,144, `archive_commit()`
  −11,576.
- **API:** `CompressScratch::compress` and `compress_chunked` take the
  output buffer (`&mut [u8; BLOCK]`), and `compressed()` is removed.
  `TableWriter::push`, `seal_data`, `finish` and `sstable::write_table`
  take `Option<&mut Compressor<'_, BLOCK>>`, the hash table and a
  staging buffer together.

### Fixed

- **A full region of released or purgeable versions recovers at small
  blocks** (ADR-0053, issue #98). At the reserve only tight jobs run,
  and a tight job rewrote a table that overlapped nothing below instead
  of moving it. A flushed table, or one written under fewer snapshots,
  can need two outputs, so the job could never retire it. At 512/24/64
  the store answered `RegionFull` after every snapshot was released
  (from about two thirds of the distinct keys the region holds), and
  with no snapshot at 81%. A tight job now moves such a table down with
  one manifest edit, at any level and of any size. With snapshots held
  and released, the writes now recover about as far as the same writes
  with no snapshot, to about 90%.
- **Held snapshots no longer livelock compaction or wedge writes for
  good at small blocks** (ADR-0052, issues #90 and #91). Where a
  table's one index block ends it before its slot does (512-byte
  blocks; 14 data blocks against an 87-block slot at 512/16/64),
  compaction sized jobs against the slot. With snapshots held while
  keys were overwritten, a tight job could rewrite the same full table
  forever (#90), and a regular job could spend both reserve slots and
  leave the region with none free, after which no compaction, flush or
  write ever succeeded, not even after `release_snapshot` and a reopen
  (#91). Estimates now count what one index names, no commit takes the
  last free slot unless the job has not grown the region, and a tight
  job takes no neighbour from below its range.
  `tests/snapshot_pressure.rs` sweeps both issues' workloads. Both bugs date from at least 0.20.
- **Region pressure merges a lone level-0 table** (issue #93,
  ADR-0051). Pressure used to select level 0 only at two tables, so a
  region whose slots above the reserve were the bottom's plus one (for
  example `levels: 2, tables_per_level: 2` at `MIN_DEVICE_BLOCKS`)
  answered `RegionFull` with about 1 KB of live data. Now any level
  above the bottom with a table wants a job under pressure, and
  `RegionFull` means the bottom level holds the region.

## [0.21.0] - 2026-12-06

**The on-disk format is unchanged** (manifest `hrtman11`, SSTable
`hrtsst05`): v0.21 opens v0.20 images and archives, and v0.20 opens
v0.21's. A fix release: four bugs that wedged a store or lost data, each
found by the nightly Snag sessions (#79, #81, #82) or their digest
(#74), and a test that sweeps `db_types!` shapes for the class they
share.

### Added

- **`tests/shape_budgets.rs`** drives nine `db_types!` shapes at
  `MIN_DEVICE_BLOCKS` with entries at their longest (TTL puts, deletes
  and range deletes, held snapshots) and checks every read against a
  model, before and after a reopen. It finds issues #81 and #82 on the
  0.20 code. `SHAPE_SWEEP_SEEDS` runs more seeds.

### Changed

- **The drainer's stall count starts at the claim** (ADR-0049, issue
  #74). Idle sweeps of an empty ring no longer spend the stall budget,
  so a claim gets its full `budget + 1` sweeps before a fence. In v0.20
  a writer that claimed after a run of idle sweeps could be fenced on
  the first sweep, though it was alive.

### Fixed

- **A flush of 32,768 or more range tombstones no longer loses data**
  (ADR-0046, issue #79). An rdel block ends in a `u16` count whose bit
  15 the reader treats as corruption, but the writer packed tombstones
  by bytes alone. With blocks of 512 KiB or more, a flush could commit
  a block of 32,768 to 65,535 tombstones that every later read and
  compaction rejected as `CorruptBlock`, before and after a reopen; at
  65,536 or more the flush failed with `TableTooLarge` on every retry.
  The writer now seals an rdel block at 32,767 entries, and the slot
  and compaction bounds count it. Blocks under about 448 KiB never
  reach the cap and write the same tables as before; the format is
  unchanged.

- **A memtable of long entries no longer wedges its flush** (ADR-0047,
  issue #81). A flush writes one table with one index block, but nothing
  kept a memtable from needing more data blocks than that index names.
  A full memtable of near-maximal entries, the smallest shape (512/16/64,
  every knob at its default; not the README quick-start's 4096/64/256)
  with 64 full-length TTL puts among them, failed its flush with
  `TableTooLarge` on every retry and reopen, and the store stopped
  taking writes. Every write path now returns `TableFull` before an
  entry would take the flush past one index block; flush and retry, as
  for any full memtable. `TableFull` no longer means only that every
  slot is in use. The format is unchanged.

- **Compaction of long-key range tombstones no longer wedges a minimum
  device** (ADR-0048, issue #82). Every output of a job set aside room
  for the merged range tombstones of all its inputs, and at
  `MIN_DEVICE_BLOCKS` that bound for four L0 tables, or for one and its
  L1 targets, did not fit a slot: every `compact_step` failed with
  `TableTooLarge`, `flush` answered `NeedsCompaction`, and the store
  took no more writes. Each output now counts its own share as the
  merge runs and ends before it would overflow, and an L0 job that
  still does not fit merges fewer of the oldest tables. Outputs no
  longer reserve room they do not use, so the same keys can take fewer
  tables. The format is unchanged.

## [0.20.0] - 2026-12-04

**The on-disk format changes** (manifest
`hrtman11`, SSTable `hrtsst05`, WAL records with `SPAN` and `CONT`
flags): v0.19 images, and archives exported by v0.19, are rejected, not
misread. So are images and archives written by a build from before this
release (`hrtman07` to `hrtman10`, `hrtsst03` and `hrtsst04`).

Read throughput is the subject:
[`docs/THROUGHPUT.md`](docs/THROUGHPUT.md) measures horton's host
key-value store against RocksDB on db_bench's workloads, before and
after. Against 0.19, one point read is 5 times cheaper (10 for an
absent key), one thread's scan 9 times and its seek 7 times, and
unsynced writes 2.5 to 3.3 times; synced writes are about unchanged.
With detached reads the host store's point reads, scans and seeks also
run on every reader thread at once, and with bloom filters sized to
their tables a read of an absent key stops at the filter, and takes no
lock on the way: at 1 M keys on four threads, point reads are 33 times
0.19's rate, reads of absent keys 629 times, seeks 51 times and scans
35 times. Compaction's merge runs outside the host store's lock, so
reads go on while it is written to, and two compaction jobs run at a
time: random writes at 1 M keys are at 1.0 to 1.2 times RocksDB's
rate given the same memory, from 0.37. A batch may span WAL blocks
(ADR-0029); with 100 writes a batch and no `fdatasync` the host store
writes 1.7 to 2.6 times as fast as RocksDB given the same memory.

### Added

- **`Diff::with_buffers`** (ADR-0041, issue #61): moves a `Diff` to
  new buffers and copies the entries it holds, to retry with larger
  buffers.
- **`ScanState`, `RevScanState`, `Scan::detached_in` and
  `RevScan::detached_in`** (ADR-0037): a detached scan built in buffers
  and cursors its caller keeps between scans, so that building one
  zeroes nothing. A scan in a kept state yields what a new one yields.
  `db_types!` takes `ScanState` and `RevScanState` alias kinds.
  `Scan::new` and `Scan::detached` are unchanged.
- **`CachePort::checks_ranges`** (ADR-0035): whether `with_checked`
  checks only the ranges it is asked about. A scan then takes from a
  lent block only what it reads, and otherwise takes each block whole
  in one lend. The provided method answers `false`; `BlockCache` (with
  slots) and the host store's cache answer `true`. It is advice: a wrong
  answer costs time, never a byte.
- **`Drainer::writer`, `writer::Writer`, `payload::check` and
  `Drainer::bad_ticket`** (`multiwriter`, ADR-0038, issue #48).
  `Writer::put` refuses a payload that the `Db` cannot hold
  (`payload::check`), before it claims a ticket. `bad_ticket` names
  the ticket that poisoned the drainer.
- **`Drainer::compact_step`, `Drainer::request_compaction`,
  `Drainer::compaction_pending` and `Drainer::resume`** (`multiwriter`,
  ADR-0036). The host compacts, and retries after poison, without
  `into_db`. `resume` clears the poison, so the next sweep writes the
  pending tickets again.
- **`Drainer::db` and `Drainer::release_snapshot`** (`multiwriter`,
  ADR-0042, issue #62). The host reads the acknowledged prefix at a
  snapshot watermark, and frees the slot, without `into_db`. `db` lends
  a shared `&Db`.
- **`SweepOutcome::Fenced { ticket }`** (`multiwriter`, ADR-0043, issue
  #64). `sweep` names the ticket it fences. The host proves the writer
  is dead, then calls `Ring::force_release_slot(ticket)` to free the
  slot. `Idle` now means the sweep did nothing. A host that matches
  `SweepOutcome` without a wildcard must add the arm.
- **`sstable::index_tail`** (ADR-0034): the bytes of trailer an index
  block of `n` entries ends with, `2 + 2⌈n/16⌉`, for sizing a table's
  index.
- **`CachePort::with_checked`** and **`cache::CheckedRead`** (ADR-0031):
  a cache lends a block image unchecked with a `check(from, to)` that
  sums only the chunks a range overlaps. `BlockCache` and the host
  store's cache implement it; the provided method checks the whole
  image first, so other implementations behave as before.
- **`Config::compression_from_level`** (ADR-0030), with
  `Config::with_compression_from_level` and
  `DEFAULT_COMPRESSION_FROM_LEVEL` (2): tables written into shallower
  levels store their data blocks raw. 0 compresses every level, as
  before. Not part of the on-device format: a store reopened under
  another threshold reads every table, and images stay compatible both
  ways. `Config` gains a public field, so code that builds it as a
  struct literal must add it.
- **kvstore: a memtable of 8,192 entries** in the same 1 MiB arena
  (from 4,096, which filled at half the arena). Half the flushes and
  two fifths fewer compaction jobs; batched writes 1.0 to 1.7 times as
  fast, single writes unchanged (docs/THROUGHPUT.md, step 20).
- **Atomic batches across WAL blocks** (ADR-0029). A `WriteBatch`, and
  a `write_group` unit, may span up to `GROUP_BLOCKS_MAX` (16) WAL
  blocks; recovery replays it only when every block of it is intact,
  whatever subset a crash leaves. Two op-byte flags, `SPAN` and `CONT`,
  mark where a group goes on and where it continues. A batch that does
  not fit 16 blocks, or an empty memtable, is `BatchTooLarge`; one the
  WAL region cannot take before its end is `WalFull` before any block is
  written, and the next flush wraps the region. `RecoverState` gains
  `blocks_read`. The kvstore's `Batch` may span blocks too.
- **Group commit across WAL blocks** (ADR-0028). `Db::write_group`
  commits many atomic units (`GroupOp` slices: each a client's batch,
  borrowed) under one device flush, each unit inside one WAL block, at
  most `GROUP_BLOCKS_MAX` blocks; nothing is visible before the flush
  returns. It commits the longest prefix that fits the memtable and the
  WAL and says how many (`GroupCommit`). The kvstore's writer queue
  commits through it: synced writes from 8 threads in batches of 50 take
  half the `fdatasync`s and run 22 to 26% faster.
- **Bloom filters that span blocks** (ADR-0020). `bloom_bytes` may now
  exceed a block. It is the most filter a table can have: the table
  writer builds the filter at that length and, when the table ends,
  folds it down to the fewest blocks that give each entry 10 bits
  (`BLOOM_BITS_PER_KEY`), so a small table still writes one bloom block
  and a large one is no longer starved. `BloomShape` is the size rule;
  `TableWriter::probes_for` picks the probe count for an expected entry
  count; `TableWriter::restart` and `set_block_limit` start a writer
  over in place. A configuration that fits one block behaves exactly as
  before.
- `TableRef::bloom_blocks`, `FinishedTable::bloom_blocks`,
  `TableReader::bloom_blocks` and `bloom_len`.
- **`TableReader::from_ref`** builds a reader from a table's manifest
  record, with no I/O (ADR-0021). `TableRef` gains `bloom_k` and
  `bloom_len`, and `bloom_first()` and `index_block()`;
  `FinishedTable` gains `bloom_k` and `bloom_len`; `TableReader` gains
  `bloom_k()`.
- **Detached point reads** (ADR-0018). `Db::probe_memtable` runs the
  memtable half of a point read and returns a `MemProbe`;
  `TableView::resolve` finishes it over a copy of `Db::manifest`, any
  handle to the device and a caller-owned `ReadScratch`, without the
  `Db`. A host can run the table half of many reads at once on other
  threads while one thread owns the `Db`; an async firmware can wait
  for flash without holding a borrow of the `Db`. The caller must keep
  `flush`, `compact_step`, `ingest_table` and `archive_commit` from
  running while a detached read is in its tables. `db_types!` takes
  `TableView`, `MemProbe` and `ReadScratch` aliases.
- `MemProbe::new`, `Db::probe_memtable_into` and `MemProbe::set_absent`
  (ADR-0023). A host keeps one probe per reader thread and has the
  memtable's part of a read written into it. And a host that can tell
  without the `Db` that the memtable holds nothing for a key (say,
  from a filter of its own over the keys written since the last flush)
  builds that probe itself with `set_absent`, so the read does not
  wait for whoever has the `Db`. The claim is the caller's: a false
  one answers from the tables alone.
- **Detached compaction merges** (ADR-0024).
  `Compaction::merge_detached` runs a job's merge quanta without the
  `Db`, over any handle to the device and a copy of `Db::manifest`;
  `Db::compact_step` selects the job, and seals and commits each
  output the merge fills. `Compaction::wants_merge` says when a
  quantum is next, `Detached` is what one returns, and
  `Compaction::abandon` gives a job up. A host runs the merge outside
  the lock that guards its `Db`. The caller must not run
  `request_compaction`, `ingest_table`, `archive_commit`, `open` or
  another scratch's `compact_step` while a merge is detached. The
  result is the tree `compact_step` alone leaves, block for block;
  firmware's `compact_step` loop is unchanged and the scratch is the
  size it was.
- **Two compaction jobs at a time** (ADR-0025).
  `Db::compact_step_in(lane, scratch)` steps the job of one of two
  lanes (`Lane`, `COMPACTION_LANES`), each with a scratch of its own;
  `Db::lane_target` says what level a lane's job writes to. Two jobs
  run side by side when they share no table and write to different
  levels; tight and requested jobs run alone. For a caller that steps
  both lanes, flush keeps a compaction reserve for each (four slots)
  while the region has seven slots or more above its bottom level,
  and under region pressure level 0 is merged before a deeper table is
  pushed down. `compact_step` is unchanged: one job, one reserve,
  deepest first, and when it selects a job it abandons every lane's.
  The ESP32-S3 profile's `Db` is 40 bytes larger and its
  `compact_step` future 160.
- **Detached scans** (ADR-0019). `Scan::detached` and
  `RevScan::detached` scan without the `Db`, over a copy of part of the
  memtable made by `Db::copy_memtable_range` / `copy_memtable_range_rev`
  (`MemTable::copy_range` / `copy_range_rev`), which return the horizon
  a page must stop at.
- **A block pool for scans** (ADR-0019). `Scan::use_block_pool` and
  `RevScan::use_block_pool` lend a scan caller-owned `ScanBlock`
  buffers, so a table's block stays decoded while the merge is at
  another table. Without a pool a scan reloads a block each time it
  comes back to a table, which was most of a scan's time over
  overlapping tables.

- `BlockCache::get_range_into` (and `CachePort::get_range_into`): copy a
  byte range of a cached block, checking only the chunks of the image
  the range touches. `cache::image_sum` is the RAM checksum behind it;
  `CacheStats::rejected` counts hits whose image had changed in RAM
  (ADR-0016).
- `sstable::BloomProbe` and `BLOOM_BUCKET_BYTES`: the 64-byte bucket of
  a bloom filter that one key's probes fall in, for a reader that holds
  only part of the filter (ADR-0017).
- `examples/kvstore/vs-rocksdb.sh` runs db_bench's workloads on RocksDB
  and on the kvstore and prints the rates side by side.

- `horton::fingerprint`: `Fingerprint` (a count and a mergeable
  multiset hash of key-value pairs), `fingerprint` and
  `fingerprint_buckets` over a positioned `Scan`. Equal visible contents
  give equal fingerprints whatever the write history, flushes or
  compactions; per-range fingerprints merge, for bucketed anti-entropy
  between a device and its replica.
- `horton::diff`: `Diff` merge-joins two positioned ascending sources
  and yields a `Delta` (`OnlyLeft`, `OnlyRight`, `Differs`) for every key
  whose visible value differs, in one pass over four caller-owned
  buffers. `SortedEntries` is the source trait; `Scan` implements it.
  After `fingerprint_buckets` finds the bucket that disagrees, a diff of
  that bucket is the exact repair list.
- **`CachePort::with_range`** and `BlockCache::with_range` lend a
  checked range of a cached image to a closure in place, with no copy
  (ADR-0026). The index search and the inflate of a compressed data
  block run that way. It is a provided method whose default (`None`:
  "I do not lend") keeps the copying path, so existing `CachePort`
  implementations work unchanged. The kvstore's `SharedCache` lends.

### Changed

- **A seek's device read inflates from the chunk it lands in**
  (ADR-0044). A forward seek that reads a compressed block with entry
  points from the device, a cache miss, searches its heads and decodes
  from the chunk it lands in to the block's end, where it inflated the
  whole block before. Nothing is left for a later step to fetch, so no
  device read is added. Every other scan or compaction read from the
  device inflates whole as before (a point read already decoded only
  its key's chunk), and the firmware's 4 KiB blocks, which carry no
  table, do not change. In the host store at 1 M keys a seek over the full key range
  takes 3.5% fewer instructions for a page of one, 2.6% for ten and
  0.5% for a hundred (docs/THROUGHPUT.md, step 28; level in wall
  clock, within the noise), with the same
  device reads, cache hits and misses per seek. No future on the
  ESP32-S3 profile grows. Such a seek's decode checks the entry points
  it reaches and, at the block's end, every head against the restarts;
  the points below its chunk it trusts, as a cached seek does
  (ADR-0040), so a table a writer got wrong, which a device read
  refused before, may now mislead it, as it may a cached one. A cached
  seek's decode that runs to the block's end now checks the heads too.
- **Compressed data blocks carry entry points** (ADR-0040). The writer
  cuts a compressed block's stream at a restart about every 2 KiB,
  forgets its window there, and lists the cuts in the block's zero
  fill (SPEC §4.4): at most 15, 6 bytes each. Only blocks of 8 to
  64 KiB carry them, so the firmware's 4 KiB blocks do not change. A
  cached point read decodes only the chunk that holds its key, and a
  cached forward seek only the chunk it starts in and what it reads
  after. Every whole decode, compaction's among them, checks the table
  against the stream and the block's restarts, and a table that does
  not hold is `CorruptBlock`. The stream is one stream still: older
  builds read new images as before, ignoring the table, and blocks
  older builds wrote carry none. In the host store at 1 M keys a cached
  point read takes 38% fewer instructions (about 50% faster) and a
  cached seek 11% to 17% fewer (7% to 36% faster; docs/THROUGHPUT.md,
  step 27); reverse scans 1.1% more, and
  reads of blocks with no table 0.4% to 0.7% more. A point read over a
  table no longer checks the stream of the cached block past the chunk
  it decodes, as a seek does not (ADR-0039).
- **A seek inflates a compressed block only as far as it reads**
  (ADR-0039). Through a cache that checks ranges, a forward seek checks
  and inflates a compressed data block's stream from its start only as
  far as its head and the entry after, walking from the first entry. The
  scan's buffer keeps the decode, and a step past it goes on with it in
  one more lend, checking only the stream ahead. A bit flipped in the
  cache's RAM is still a miss, and a parse error is believed only from
  the whole block. In the host store at 1 M keys a cached seek takes
  9.5% fewer instructions for a page of one, 1.8% fewer for ten and
  3.1% more for a hundred (docs/THROUGHPUT.md, step 26). Reverse scans
  and point reads are unchanged. `ScanBlock` grows by 8 bytes and the
  scan futures by 24 on the ESP32-S3 profile, whose peak is 114,176
  bytes. A partial seek no longer validates the restart trailer or the
  unread stream of a block that passed its checksums, as a point read
  does not (ADR-0027).
- **The host store keeps a scan state per reader thread** (ADR-0037). A
  page used to build a fresh scan, zeroing some 44 KiB; each thread now
  keeps one forward and one reverse state and builds its pages' scans
  in them. A seek takes 39,400 fewer instructions (−38% at 300 K keys,
  −22% at 1 M), and one-thread seeks at 1 M keys are 8% to 12% faster
  (docs/THROUGHPUT.md, step 25). Each scanning thread keeps about
  86 KiB more.
- **A reverse seek forgets its decoded blocks**, as a forward seek
  does. Nothing it yields changes.
- **`Scan` is a key buffer smaller**: the copy of the start key, which
  nothing read, is gone (40 bytes on the ESP32-S3 profile).
- **A scan copies from a cached data block only what it checks**
  (ADR-0035). It used to sum a block's RAM checksums whole, copy it
  twice, and walk it from its first entry to the seek key.
  - Each scan buffer now keeps a map of the 64 grains it has checked.
    A lend from the cache checks and copies a grain at a time, just
    before the scan acts on it.
  - A buffer that lacks a grain the scan reads takes the rest of the
    block before an answer, or an error, is believed. So a fault in
    RAM is a miss and a device read, never `CorruptBlock`. A clean
    refill cannot vouch for a byte copied unchecked.
  - A forward seek positions by the block's restarts. Every block
    arrives in one copy.
  - In the host store a seek takes 58% to 70% fewer instructions, and
    at 1 M keys runs 80% to 86% faster on the hot range and about 50%
    on the full range. Point reads and forward scans are level, reverse
    scans within 3% (docs/THROUGHPUT.md, step 24).
  - `ScanBlock`, `Scan` and `RevScan` grow by 8 bytes. On the ESP32-S3
    profile scan futures grow by 176 to 312 bytes, and the peak is
    unchanged (`BUDGET.md`).
- **`BLOCK` must fit `key_max + val_max + 31`, not `+ 23`.** The
  largest WAL record is a TTL put, with an 8-byte expiry. A shape at the
  old limit no longer builds.
- **`writer::put` refuses a payload that does not decode**
  (`multiwriter`, ADR-0038). It returns `BadPayload` before it claims a
  ticket. Before, the drainer poisoned itself.
- **`Swept { tickets }` can be less than the tickets drained**
  (`multiwriter`, ADR-0038). The next sweep writes the rest first.
- **`SweepOutcome::Stalled` also means "WAL full"** (`multiwriter`,
  ADR-0036). The remedy is the same: `Drainer::flush`, then sweep
  again. A host that counts stalls as memtable flushes now also counts
  WAL wraps.
- **An index block ends in restart offsets, and its search checks only
  the cached bytes it reads** (ADR-0034). The block now ends in the
  offset of every 16th entry and the entry count; a search
  binary-searches them and scans at most 16 entries, where it parsed
  every entry. A cached index block is lent with a check, as a data
  block is (ADR-0031), for point reads and for both seek directions;
  a search that fails has the whole image checked, so a fault in RAM
  is a miss, never `CorruptBlock`. In the host store at 1 M keys,
  point reads are 32% to 41% faster when cached and 14% to 19% on the
  full key range; cached seeks are 58% to 75% faster
  (docs/THROUGHPUT.md, step 23). The trailer takes `2 + 2⌈n/16⌉`
  bytes of the index, so a table holds slightly fewer data blocks (479
  instead of 481 for the host store's 16-byte keys);
  `TableWriter::index_len` counts it. Stray bytes in an index block's
  padding are no longer found as corruption; they cannot change an
  answer. A `Db` shape whose one-block index cannot hold one key's run
  of versions under the most snapshots now fails to compile
  (`ASSERT_INDEX`), where its compaction could fail with
  `TableTooLarge` on every retry.

- **A point read checks only the cached bytes it reads** (ADR-0031). A
  data-block hit summed the whole image against its RAM checksums
  before the search; now the search checks each range just before it
  acts on it, about 8 of the host store's 64 chunks of a raw block. A
  search that fails on bytes it had not checked has the whole image
  checked, so a fault in RAM is a miss and a device read, never
  `CorruptBlock`; a flip in bytes no lookup reads stays until one does
  or the slot is evicted. In the host store, point reads served from
  the cache are 10% to 15% faster; with most reads going to the device
  the difference is inside the noise (docs/THROUGHPUT.md, step 22).

- **Levels 0 and 1 are written uncompressed by default** (ADR-0030):
  flushes and level-1 compaction outputs skip LZ77. A table's blocks
  are packed by raw size, so their compression saved no blocks and cost
  a trial compression per block written and an inflate per block read.
  In the host store, fills and overwrites are 16% to 43% faster, point reads 5% to 8%
  and seeks about 40%; scans are level (docs/THROUGHPUT.md, step 21).

- **A point read inflates a data block only as far as its key**
  (ADR-0027). The LZ77 decoder can stop and resume; a point lookup
  scans a compressed block's entries as it inflates them and stops at
  the answer, leaving what the scan cannot decide (the end of the
  entries) to the whole-block search. Same answers, about half the
  inflating; `readrandom` on one thread 9% faster. A raw block is
  searched where it lies in the cache.
- **The hot path, measured again** (ADR-0026). No format change: every
  CRC is the same value, and the LZ77 stream format is unchanged (images
  written now decode on older versions and the other way round).
  - CRC-32 runs as three interleaved chains on 64-bit targets, and
    carries its register across runs of zero bytes with one
    multiplication instead of computing through them: 2.6 times faster
    on a 16 KiB block, 3.7 on a block that is half zeros (most
    compressed blocks). A hardware CRC is not possible under
    `#![forbid(unsafe_code)]`.
  - The LZ77 encoder is 1.45 times faster (a match is counted 8 bytes
    at a time, a long match is no longer indexed byte by byte, and runs
    with no match are stepped over faster) and its output about 2%
    smaller. The decoder is 1.4 times faster (short runs copied as one
    16-byte chunk, one-byte runs filled, overlapping matches doubled).
  - A cache hit on a compressed data block is inflated where it lies in
    the cache, and the index is searched there: no 16 KiB copy per hit.
    One block read is still one cache lookup, counted once.
  - A point read no longer zeroes a `VAL_MAX` buffer for every table it
    looks into.
  - The memtable keeps slots in arrival order behind a sorted view of
    4-byte positions: a random insert into a 4,096-entry memtable takes
    0.34 µs, where shifting the 32-byte slots took 0.77. The view costs
    4 bytes an entry (64 bytes on the ESP32-S3 profile; BUDGET.md).
  - kvstore at 1 M keys, four threads, against the build before (mean
    of two pairs): `fillseq` 1.28×, `fillrandom` 1.34×, `overwrite`
    1.41×, `readrandom` 1.63×, `readmissing` 1.41×, `readseq` 1.24×,
    `readreverse` 1.32×, `readwhilewriting` 1.56×, `deleterandom`
    1.28× (`docs/THROUGHPUT.md`, step 16).

- **Block-cache hits no longer re-run CRC-32** (ADR-0016, superseding
  ADR-0014). Only blocks whose CRC matched are cached, and a hit is
  checked against a RAM checksum of the cached image instead: about 6
  times cheaper on a 64-bit host, with no lookup tables. A bit that
  flips in a cached image is still never served; it now costs one
  re-read from the device where it used to return `CorruptBlock` on
  every hit. A block that fails its CRC is never cached, so each read
  of it reaches the device and reports it.
- **The bloom filter is bucketed** (ADR-0017): a key's probes all fall
  in one 64-byte bucket, and a point read fetches that bucket and the
  footer's 45 bytes from the cache instead of two whole blocks. A probe
  of a table that does not hold the key costs well under a microsecond
  once cached.
  False positives rise slightly (0.84% to 0.98% at 10 bits per key).
- **A block cache above 8 slots is hashed**: a block's slot is one of 8
  chosen from its key, so lookups and inserts no longer scan every
  slot. Caches of up to 8 slots (every firmware profile) keep one CLOCK
  hand over all slots, as before.
- An index-block search parses the index once. It used to re-parse it
  from the start for every step of a binary search, about 2,000 entry
  parses for a full 16 KiB index. (Since ADR-0034 it reads one run of
  at most 16 entries.)
- `CachePort` has a new required method, `get_range_into`, and
  `CacheStats` a new field, `rejected`.
- The ESP32-S3 profile's `Db` grows by 264 bytes (the cache's per-chunk
  sums); the RAM budget is unchanged.
- **Reads, scans and compaction no longer read table footers**
  (ADR-0021). The manifest record names every section of a table and
  its filter's shape, so a point read that the filter turns away is
  one read of one bloom bucket, and a seek reads one block fewer per
  table. A damaged footer no longer fails a read; it fails a
  re-attach (`ingest_table`), which is where a footer is still read.
  A record whose filter length disagrees with its bloom blocks is
  `CorruptManifest`. `sstable::footer_index_block` is gone.
- **The table footer records the filter's length** (`bloom_len`), and
  the manifest each table's bloom-block count. A reader takes the
  filter's size from the table, not from its own `BLOOM_BYTES`, and
  refuses a footer whose length and block ids disagree.
  `TableRef::data_blocks` is `block_count - rdel_blocks - bloom_blocks
  - 2`. A table reference is 7 bytes longer on the device and 8 in RAM.
- `BLOOM_BYTES` is no longer limited to `BLOCK - 4`.
- A bloom probe's bit positions in a whole bucket are reduced with a
  mask where they took a 64-bit division each. The positions are the
  same.
- The kvstore's `stats` prints the bloom blocks its tables hold, and
  its `bench` takes `--read-threads N`, so reads can be measured over
  tables that fills on one thread always leave the same.
- A compaction job reuses its table writer in place for each output.
- **The kvstore's block cache is its own, and a hit in it takes no
  lock and writes nothing shared** (`examples/kvstore/cache.rs`,
  ADR-0022). Entries are immutable; each reader thread keeps a view of
  the slots it uses and checks one atomic epoch per slot; the reference
  bit is tested before it is set; counters are per thread. Hits are
  still checked against a RAM checksum (ADR-0016), now kept per 256
  bytes. It replaces the library's `BlockCache` in eight locked
  shards.
- The kvstore's `bench` has `readoutside`: reads of keys past every
  table, which touch no table and no cache, to tell the store's own
  cost per read from the tables'.
- **kvstore point reads do not queue, and most take no lock**
  (`examples/kvstore/gate.rs`, ADR-0023). A read takes the engine lock
  itself for its memtable probe; the request queue carries only
  writes. A read of a key the memtable cannot hold takes no lock at
  all: a filter over the keys written since the last flush, the
  manifest's published sequence number and a pin in the reader
  thread's own slot tell it so, and it goes straight to the tables.
  Flush and each compaction step shut that gate and wait for the pins.
  A key written since the last flush, and every key after a
  `delete_range` or a recovery until the next flush, still asks the
  memtable under the lock. `stats` counts both kinds of read.
- **kvstore compaction merges outside the engine lock**
  (`examples/kvstore/handoff.rs`, ADR-0024). The compaction thread
  has a handle of its own to the file. A step under the engine lock
  selects a job, or seals and commits an output; the scratch is then
  lent to the compaction thread, which merges with no lock and without
  shutting the readers' gate, and gives it back. `stats` counts the
  steps that ran outside the lock.
- **A kvstore write that waits for compaction gives the engine lock
  up.** When level 0 or the table region is full, the group at the
  head of the queue is kept there and its thread lets go of the lock
  until compaction has made room. Reads that need the memtable are no
  longer held for the length of a compaction job.
- **The kvstore runs two compaction jobs at a time** (ADR-0025): a
  compaction thread, a scratch and a file handle for each of horton's
  two lanes. The steps with the database are taken for both lanes by
  whichever thread has the engine lock, and a lane that found no job
  is not asked again until the tables or the other lane's job change.
  `stats` counts the merges that began while another was running, and
  `bench` reports them with each fill.
- The kvstore's `bench` has db_bench's `readwhilewriting`: reader
  threads read random keys while one more thread overwrites.
- The kvstore's `bench` builds `readmissing`'s keys on the stack. The
  allocation per key had become a third of the loop, and a lock that
  four reader threads waited on.
- **kvstore tables carry up to sixteen bloom blocks** (`bloom_bytes` is
  255 KiB), and the store boxes its flush future, which holds the
  writer and so the filter.
- **A forward seek reads the tables that hold its key** (ADR-0019). A
  table that starts after the seek key is read when the scan reaches
  it. A seek followed by a few entries no longer reads a footer, an
  index and a data block of every table in range. An error in a table
  the scan has not reached is now reported by the `next` that gets
  there, not by `seek`; it is still reported before anything of that
  table is yielded.
- `Db::node_id` is public.
- `Db::get` and its variants run the same table phase as a detached
  read; the `get()` future is 152 bytes larger (the ESP32-S3 peak is
  unchanged).
- A memtable counts its range tombstones, so a point read no longer
  walks every slot to learn that none covers the key.
- **kvstore point reads, scans and seeks run in parallel.** The
  memtable's part (a probe, or a page's slice) is taken under the
  engine lock; the caller then reads the tables on its own thread,
  through a read-only handle to the file and a 16 MiB cache shared by
  all readers. Scans
  lend each page 32 block buffers. Flush and compaction wait for
  readers in their table phase to leave. The `Db`'s own cache is off:
  no read goes through the `Db` any more. `bench`'s `readseq` and
  `readreverse` run one scan per client thread.
- **kvstore** runs horton under one lock instead of on a store thread.
  Writes are queued and committed in order by whichever thread holds
  the lock (flat combining, which gives group commit), and waiters
  spin for 100 µs before they park. Dropping the `Store` closes it: surviving handles
  return `Closed`.

### Fixed

- **Docs: three gaps the QA sessions found.** The host store's
  `range()` holds one of the eight snapshot slots until its iterator
  drops, and can give `SnapshotLimit` (issue #76). `scan` with an empty
  `end` bound, and `delete_range` with either bound empty, give
  `EmptyKey` (issue #66). The drainer's stall count runs across idle
  sweeps, so a live writer can be fenced on the first sweep after its
  claim, and `SweepOutcome::Fenced` alone does not prove a writer died
  (issue #74).

- **A `Db` with blocks over 64 KiB no longer wedges on
  `TableTooLarge`** (ADR-0045, issue #67). The table writer filled a
  data block past the last offset a `u16` restart can name, so a
  flush of an ordinary memtable failed on every retry and reopen, and
  the store stopped taking writes. It now seals the block before the
  restart, and ends an index before 64 KiB of entries. Blocks of
  64 KiB or less write the same tables as before; the format is
  unchanged.

- **A `Diff` retry with larger buffers keeps the held entries**
  (ADR-0041, issue #61). A new `Diff` over the same sources lost an
  entry that one side had read before the other side failed. The
  repair then deleted a key that both replicas hold. Use the new
  `Diff::with_buffers` to retry; it copies the held entries.

- **A step after a failed seek yields no stale cursor.** A forward seek
  counted a table's cursor slot before reading the cursor into place,
  so a seek that failed there (a device error on the index block) left
  an earlier seek's cursor counted, and a `next` without a new seek
  could yield its head. The slot is now emptied first (found in the
  review of ADR-0037, where a kept state made it reachable across
  scans).
- **A scan that retries after a failed device read gets the right
  value.** A forward cursor that crossed two blocks in one step (the
  first with nothing visible at the scan's snapshot) was moved to the
  first before the second was read. If that read failed, a retried
  `next` yielded the cursor's key with a value parsed from the wrong
  block. Cursors now move only once their step has found its entry
  (`tests/scan_retry.rs`; found in the review of ADR-0035, which had
  introduced the same flaw into reverse scans before it was fixed).
- **The host store has one opener at a time.** Two processes could open
  one `examples/kvstore` store and write over each other's WAL: a `put`
  gave exit status 0 and its value was lost. `Store::open` now locks
  `<store>.lock` first. A second opener gets `StoreError::Locked`, with
  a message that starts "the store is open already". `Store::destroy`
  deletes a closed store under its lock; `demo`, `bench` and `crash` use
  it (ADR-0032, issue #44).
- **The host store refuses bad input before it writes** (ADR-0033,
  issue #46). An open with too few blocks for the shape does not size
  the file, and gives `StoreError::TooSmall`. Its message names the
  remedy, and the CLI gives the `--size-mb` to use. A CLI usage error
  or inverted range opens no store, and too many arguments is a usage
  error. An inverted
  range (`start > end`) in `delete_range`, `scan` or `range` gives
  `StoreError::InvertedRange`; an empty range is not an error. A huge
  `--size-mb` is an error, not an overflow.
- **A maximal TTL put fits every shape that builds.** `Db::new` took a
  block 8 bytes too small for one. `put_with_ttl` and a batch with
  `put_ttl` then failed with `BatchTooLarge` (found in the review of
  issue #48).
- **A burst of valid writes no longer poisons the `multiwriter`
  drainer** (ADR-0038, issue #48). With `MAX_WRITES` over `CAP`, or ops
  over `ARENA` bytes, `Db::write` gave `BatchTooLarge`, and `resume`
  gave it again. The sweep now tries again with half of the tickets.
- **A bad ticket no longer stops the good tickets before it**
  (`multiwriter`, ADR-0038, issues #48 and #52). The sweep writes them,
  and poisons the drainer only when it gets to the bad ticket.
- **The `multiwriter` drainer stalls on `WalFull`** (ADR-0036, issue
  #47). Each sweep of one write used one WAL block, and the drainer
  poisoned itself when the WAL was full (the 79th write on the README
  quickstart shape). `sweep` now returns `SweepOutcome::Stalled`, as
  for a full memtable, and keeps the tickets. `Drainer::flush` wraps
  the WAL. Do not use `into_db` and a new drainer to recover:
  `into_db` drops the pending tickets, and `durable` then stops at the
  first of them.
- **An image of another format version is rejected even when one of its
  manifest copies is blank.** Such a copy read as damaged, and beside a
  blank one the device read as fresh: the WAL replayed over tables the
  build could not see. An intact copy of another version (`hrtman`, other
  digits, a valid CRC under that version's layout) now rejects the
  image; a copy torn inside its magic still loses to the other copy
  (ADR-0029).
- **A WAL block write that reports an error consumes its sequence
  numbers.** Such a write may still reach the medium; reusing its
  numbers could let a later batch continue a failed batch's span
  (ADR-0029).
- **A crash can no longer bring back a write that recovery dropped.**
  A group of WAL blocks written before one flush (`write_group`, and
  `WalWriter::append_batch`) can be left with a later block on the
  medium and an earlier one not. Recovery stopped at the earlier one,
  but once the next write filled it, a following recovery would read
  on into the later block. Open now zeroes such stranded blocks
  (ADR-0028).
- **A failed write can no longer make the database unopenable.** A
  commit that failed after its block reached the device (a put whose
  flush failed) left a record the memtable did not count; enough writes
  after it, and the next open replayed more than the memtable holds and
  failed with `CorruptWal` every time. Capacity checks now count such
  records until a flush moves past them, and the next write flushes the
  device before adding blocks (ADR-0028).
- New writes after a recovery are numbered above every record left past
  the recovered log, so bytes a torn rewrite leaves behind can never
  replay as a newer write (ADR-0028).
- The kvstore's deadlock guard in its tests allows five minutes in an
  unoptimized build. One test took 52 s of its one-minute limit alone,
  and timed out beside the rest of `cargo test`.

## [0.19.0] - 2026-10-11

### Added

- `Db::request_compaction(level)` compacts every table from `level` down
  to the bottom once, also below the level triggers. Bottom tables are
  rewritten in place, so `purge_before` and range tombstones free space
  there (issue #32, ADR-0015).
- `model_tight_commit_ok`, `model_tight_job` and `TightJob` in
  `horton::model`.
- The kvstore `compact` command uses `request_compaction(0)`.

### Changed

- `compaction_pending()` is also true while a request has work.
- `compact_step` can return `RegionFull` from a tight job that cannot
  free a slot. It changes nothing then.

### Fixed

- A full table region no longer stops all writes. When no job fits its slot
  estimate, a *tight* job runs with one free slot and never grows the
  region. A region full of expired or deleted data now gives its space
  back; before, every write failed with `RegionFull` (issue #32).
- The last output of a compaction job no longer claims a key range past
  its inputs. Its range-tombstone end could be the next table's first
  key, so two tables of one level overlapped.
- The profiling profile is `valgrind` (it was `valgriind`). The README's
  callgrind line uses it, so the benches keep their debug symbols.

## [0.18.0] - 2026-10-09

### Changed

- Release builds use fat LTO, `opt-level = 3` and one codegen unit. The
  `valgrind` profile keeps release code with debug symbols for profiling.
  Profiles do not reach dependents: the library and its on-disk format
  are as in 0.17.0.

## [0.17.0] - 2026-10-09

The first release on crates.io.

Fixes every finding of the v0.16 architecture review
([`docs/ARCHITECTURE_REVIEW.md`](docs/ARCHITECTURE_REVIEW.md)). Each
confirmed defect has a regression test in `tests/review_findings.rs`; CI
fails if one is ever `#[ignore]`d again. The on-disk format changes
(manifest `hrtman05`, SSTable `hrtsst02`): v0.16 images are rejected, not
misread.

### Added

- **Key-value store example** (`examples/kvstore`): horton on a host the
  way LevelDB is used. A file-backed `BlockDevice` (`pread`/`pwrite`,
  `fdatasync`), a store thread that owns the `Db` behind a cloneable
  handle, group commit of concurrent writers into one WAL block, capacity
  errors handled and compaction run in the background, snapshots and
  paging iterators. `demo` tours the API, `put`/`get`/`scan`/… make it a
  command-line store, `bench` runs db_bench's workloads, and `crash` kills
  a multi-threaded writer process mid-write and checks the reopened store
  against every acknowledged write. CI runs all of it on Linux, macOS and
  Windows. The README lists where horton stops at host scale.
- **Ground station example** (`examples/ground_station`): the flight
  recorder's horton compiled to `wasm32-unknown-unknown` as a `no_std`,
  import-free `cdylib`, and a web page that opens a recorder's flash dump
  in the browser. It runs the device's recovery, checks every entry
  against the recorder's key hash, and charts the sensors. CI records a
  flight, reads it (and one killed three times with SIGKILL), and drives
  the page in headless Chromium.
- **Live telemetry** (`examples/ground_station/live`, `web/live.html`):
  the recorder's horton logging a live stream in a browser Web Worker.
  Its flash is an OPFS file behind the sync access handle, and cold
  tables go to IndexedDB through the archive API (stage, a `strict`
  IndexedDB transaction, then `archive_commit`). The simulated device
  resends every frame not yet acknowledged. A Node test cuts the power
  300 times (torn in-place writes, and cuts on either side of an archive
  store) and proves every durable tick whole across flash and archive; a
  Chromium test kills the Worker, then crashes the tab, and proves nothing
  acknowledged was lost. The logger's flash opens in the dump viewer, and
  the native recorder's `restore` reads its archive.
- The flight recorder's formats (`db_types!` shape, layout, key schema,
  archive object) live in `examples/flight_recorder/format.rs`, shared
  with the ground station and the live logger so none can drift apart.

### Fixed

- **F1** Compaction output could outgrow its reservation and overwrite
  a live table. Tables now live one per fixed slot, and every writer is
  capped at its slot (ADR-0009).
- **F2** A deleted key could come back after a WAL wrap and reopen. The
  manifest persists the WAL replay floor and a sequence high-water mark.
- **F3** `open()` failed after ordinary compaction when the free list
  filled. There is no free list any more: the slot map is rebuilt from
  the manifest.
- **F4** Writes before `open()` could destroy acknowledged data. Every
  device-touching call before `open()` returns `Error::NotOpen`.
- **F5** `RevScan` could yield an older memtable version of a key.
- **F6** Writes stopped with about 4% of the table region used.
  Compaction splits outputs, commits each one, moves and consolidates
  tables, and pushes down under pressure; writes now continue until most
  of the region holds live data (ADR-0010).
- **F7** The manifest had to fit one block (`TestDb` stopped at 7 of 28
  tables). Manifest copies span `Manifest::max_blocks` blocks (ADR-0011).
- **F12** A sequence-0 entry wedged `Scan::next`.
- **F13** A data block failing its CRC read as "absent" on point reads,
  surfacing stale values. It is `CorruptBlock` now.
- **F14** A flush during an in-flight compaction could take the job's
  output blocks. Compaction reserves its output slot.
- **F15** Compaction dropped a bottommost tombstone that an older
  re-ingested table still needed.
- **F16** (found while fixing F6) `delete_range` never gave space back:
  compaction kept every version a range tombstone hid, and the tombstone,
  forever. A merge now drops versions hidden from every reader by a range
  tombstone in the job, and a bottommost merge drops the tombstone once
  nothing it hides is left. Merges also clip each input's range
  tombstones to its live lower bound, so a narrowed table's dead
  tombstones are never re-emitted.
- **F18** A torn WAL block could replay part of a `WriteBatch`: the
  batch's first records passed their CRCs. Batch records are now grouped
  (the op byte's `MORE` bit) and recovery replays a group only when its
  closing record is intact (found by the flight recorder's power-cut test).
- **F19** When a torn WAL block still held valid records, writes made
  after the reopen could be lost at the next reopen: recovery stopped at
  the torn block. A torn batch block is now overwritten, and recovery reads
  past a torn block when the next block holds newer records.
- **F17** WAL writes after a reopen could be silently lost (found by the
  lifecycle fuzzer).
- A newer range tombstone could be dropped in favour of an older,
  identical one when merging.
- **F20** `Scan` and `RevScan` panicked when a level below 0 held more
  than `TABLES` tables, which the manifest allows once region pressure
  pushes tables down (found by the live logger). Their cursors are one
  pool now, level-major.
- **F21** On a device that overwrites in place (a file, an SD card, a
  disk), a batch torn over an older batch of the same shape recovered in
  part: the older batch's closing record, left behind the tear, closed
  the torn group (found by the live logger's power-cut test). Recovery
  ends a block at the first record no newer than the one before it.
- **F22** Overlapping range deletes wedged compaction for good (found by
  the kvstore example's crash test). Past four tombstones overlapping at
  a key the merge kept every range tombstone of the job, so a range
  deleted again and again piled them up; and every job reserved room for
  all of them at the `12 + 2 * KEY_MAX`-byte worst case. Once that
  outgrew a slot, every L0 job failed with `TableTooLarge` before it
  began, level 0 stayed full, and no flush could land. The merge now
  tracks only tombstones no newer, wider one dominates (eight at once,
  +632 bytes of `Compaction`), and where it still overflows it keeps only
  the tombstones reaching there. The reservation counts the tombstones'
  real bytes, plus what clipping at the output bounds can add.
- The flight recorder's `restore` failed on archives of more than a few
  dozen tables (`IngestConflict`, then `RegionFull`): it ingested the
  whole history into one database, whose shape has 16 table slots. It
  reads each table back through its own database now, as `verify` does.
- The ground station counted frames split with the archive as torn
  unless they were the oldest on flash; a table boundary can split any
  frame. A prefix or a suffix of a frame's sensors is now a split, and
  anything else is torn.
- The `multiwriter` feature did not build once v0.17 landed: the drainer
  and writer still used `Error::NoSpace` and `Db`'s removed `FREELIST`
  parameter. The `loom` ring model did not compile either.

### Added

- `Config::with_manifest_ring(n)`: rotate manifest commits over `n`
  copies for NOR endurance (ADR-0012).
- `ManifestLayout`, `ManifestEdit`, `Manifest::commit_edit`,
  `stage_remove`, `stage_narrow`, `apply_edit`, `narrow_table`,
  `KeyBound::successor`.
- `db_types!`: declare `Db`/`Scan`/`RevScan`/`Compaction` aliases with
  named parameters.
- `Db::slot_stats`, `Db::check_invariants` (the lifecycle fuzzer checks
  it after every operation).
- `Error::widen`: converts a `WriteBatch` or `MemTable` error
  (`Error<Infallible>`) to any device's error type.
- Errors `WalFull`, `NeedsCompaction`, `RegionFull`, `SnapshotLimit`,
  `ManifestFull`, `TableTooLarge`, `CounterExhausted`, `BadLevel`,
  `BadConfig`, `NotOpen`, `Busy`.
- `tests/lifecycle.rs`: a differential fuzzer over long operation
  sequences with reopen, across three geometries.
- The RAM gate measures every public future (`tests/profile.rs`).
- CI (fmt, clippy pedantic + nursery, rustdoc, debug and release tests,
  miri subset, bench build), a pinned toolchain, license texts, ADRs.
- A way in for newcomers: `db_types!` needs only `block`, `key_max`
  and `val_max`; the tuning parameters are optional and take the
  defaults in `horton::defaults`. `Config::whole_device(n)` lays the
  manifest, WAL and tables out over blocks `0..n`,
  `Db::MIN_DEVICE_BLOCKS` is the smallest `n` a shape fits, and
  `Db::config` shows the layout in use. The README's "Sizing" section
  explains every parameter and region in plain terms, and the quick start
  prints its RAM use and layout.
- CI builds, lints and tests the `multiwriter` and `loom` features.
- `examples/flight_recorder`: a sensor logger on simulated NOR flash that
  exercises the whole API, survives `kill -9` and simulated power cuts
  (`torture N`, run in CI), and streams cold tables to a directory or to
  S3 (`--s3`, signed by `curl --aws-sigv4`), with a `restore` ground
  station that re-ingests the archive.
- `FlashBlockDevice::flash` and `into_flash`: reach the chip behind the
  device.
- `Error` implements `Display` and `core::error::Error`.
- `Db::tables(level)`: the sealed tables of a level, for host-side
  archive and replication loops.
- Replica-side last-writer-wins: `TableRef` records `node_id` and
  `seal_wall`, `Config::with_node_id`, `Db::stamp_table`, and
  `Error::StampConflict`. Reads merge versions across nodes by
  `(seal_wall, node_id)`; the manifest magic is now `hrtman06`.
- The `multiwriter` ring carries range deletes and TTL puts
  (`WriteBatch::range_delete`, `WriteBatch::put_ttl`).
- Package metadata for crates.io (`repository`, `rust-version = "1.88"`,
  keywords, categories), a docs.rs build with `multiwriter`, and CI jobs
  for the MSRV and `cargo publish --dry-run`.

### Changed

- **Breaking:** `Error::NoSpace` is gone; each capacity condition has
  its own variant naming the remedy (ADR-0013).
- Multiwriter errors (feature `multiwriter`): a full ring at claim time
  is `Error::RingFull` (let the drainer sweep, then retry), and a ring
  payload the drainer cannot decode is `Error::BadPayload` (the drainer
  poisons). A batch error during a drainer sweep keeps its own variant.
- **Breaking:** `Config::new`'s second manifest position must leave room
  for a whole copy (`Manifest::max_blocks` blocks); `open()` rejects
  overlapping regions with `BadConfig`.
- **Breaking:** two `get` futures polled concurrently on one `Db`: the
  second returns `Error::Busy` instead of using fallback buffers.
- **Breaking:** a shape whose `memtable_arena` is smaller than
  `key_max + val_max` no longer compiles: a maximal write could never
  fit, not even right after a flush.
- **Breaking:** `Config` has a new public field, `device_blocks` (0 for
  a hand-placed layout); code that builds a `Config` literal must set it.
- **Breaking:** `horton::alloc` is renamed `horton::slots` (it shadowed
  the `alloc` crate). `model` and the low-level table builders
  (`plan_table`, `write_table`, …) are `#[doc(hidden)]`.
- `compaction_pending()` also reports an in-flight job.
- The table region is `LEVELS × TABLES` fixed slots (at most 64).
- Futures shrank: `flush` 29.8 → 17.6 KiB, `get` 9.1 → 1.1 KiB,
  `compact_step` 6.6 → 2.1 KiB, `ingest_table` 6.3 → 0.6 KiB,
  `Scan::next` 4.6 → 0.7 KiB, `RevScan::prev` 4.6 → 1.1 KiB. Manifest
  commits stage a small edit instead of a manifest copy.
- Scans' range-tombstone check skips tables whose `max_seq` cannot beat
  the winning version and stops at the first hit.
- The ESP32-S3 budget is 112 KiB and now covers structs plus peak
  futures (112,256 bytes measured).
- `db.rs` is split into `db/{mod,read,flush,archive,compaction,invariants}.rs`;
  point reads and the archive resurrection review share one read rule,
  the single-op writes share one path, every data-block read goes
  through `sstable::read_data_block`, and both scan directions share one
  range-tombstone lookup.
- `SPEC.md` is now the normative spec only (rewritten for v0.17); its
  milestone log moved to `docs/history/milestones-v0.1-v0.16.md`.
- **Breaking:** `Error` is `#[non_exhaustive]`. A `match` on it needs a
  `_` arm.
- **Breaking:** the `loom` feature is gone. Loom models run with
  `RUSTFLAGS="--cfg horton_loom"` and `--features multiwriter`, so Loom
  is never part of a normal build.
- **Breaking:** the unused `scratch-bump` feature is gone.

## [0.16.0] - 2026-09-23

### Added

- Caller-owned SSTable block cache, `cache::BlockCache<BLOCK, SLOTS>`,
  held inside `Db` with `CACHE` slots. `CACHE = 0` disables it.
- The cache serves point reads, forward scans and reverse scans for
  data, index, bloom, footer and range-tombstone blocks. WAL, manifest
  and compaction-merge reads bypass it.
- CLOCK (second-chance) eviction. Data blocks loaded by a scan insert
  cold, so a scan does not push out the point-read hot set.
- Entries are keyed by (table id, device block id); compaction
  invalidates the entries of the tables it drops.
- `Db::cache_stats` reports hits and misses.

### Changed

- The ESP32-S3 profile uses a 2-slot cache. It totals 92,520 bytes
  (`Db` 25,576 + `Scan` 10,536 + `Compaction` 56,408), within the
  98,304-byte budget.

## [0.15.0]

### Added

- `Db::delete_range(start, end)` writes a range tombstone that shadows
  every key in `[start, end)` with one sequence number.
- `Db::put_with_ttl(key, val, expire_at)`. Reads take a caller-supplied
  `now` and suppress values with `expire_at <= now`; horton owns no
  clock, and the existing read APIs use `now = 0`.
- TTL purge in compaction through `Compaction::purge_before`: an expired
  value becomes a point tombstone at the same sequence number.
- Range tombstones flow through the WAL, memtable, SSTables, point
  reads, both scan directions, flush, archive/ingest and compaction.
- `model_visible`, an executable model of the winner rule with range
  tombstones and TTL.

### Changed

- WAL records gain `Op::RangeDelete = 3` and `Op::PutTtl = 4`. Existing
  record kinds are byte-identical to 0.14.
- SSTables gain a range-tombstone section before the data blocks, and
  the footer and `TableRef` gain `rdel_blocks`. Data entries use op `4`
  for TTL values.
- `archive_commit` refuses a table carrying range tombstones
  (`WouldResurrect`) unless they provably shadow nothing outside it.

## [0.14.0] - 2026-09-23

### Added

- `RevScan`, the descending mirror of `Scan`: `seek_prev(from, lower,
  max_seq)` positions at the last entry `<= from`, and `prev` yields
  entries in descending key order.
- The same merge rules as `Scan`: highest sequence wins, tombstones are
  skipped, snapshot watermarks are respected, and `BufferTooSmall` is
  returned before any cursor advances.
- Version runs that straddle data blocks are followed backward, so the
  newest visible version of a key wins.
- `sstable::index_last_le_block` finds the last block whose first key
  is `<= from`.

## [0.13.0] - 2026-09-23

### Added

- Hand-rolled LZ77 block compression in `src/compress.rs`, with a
  caller-owned `CompressScratch<BLOCK>`. No dependency, no allocation.
- Each sealed data block is trial-compressed and kept compressed only if
  that saves at least 128 bytes (`COMPRESS_MIN_SAVING`).
- Compressed blocks are flagged by bit 15 of the restart-count trailer.
  The raw layout is unchanged, so pre-0.13 tables read unchanged.

### Changed

- `TableWriter::push`/`finish` and `write_table` take
  `Option<&mut CompressScratch<BLOCK>>`; `None` stores raw.
- `Db` gains a one-block `decomp_scratch` buffer for reads.
- The ESP32-S3 RAM budget is raised from 64 KiB to 96 KiB.

## [0.12.0]

### Added

- `Db::ingest_table` re-attaches an archived table. It copies the blocks
  from a caller `BlockDevice` source, relocates their block pointers,
  verifies CRCs, footer and entry count, and grafts the table into L0
  in one atomic manifest commit.
- Ingest is idempotent: `Ok(false)` when the same table is already
  attached, and `Error::IngestConflict` when the id is attached with a
  different shape.
- `ArchivePlan::sealed` gives the placement-free `SealedTable`
  descriptor that ingest takes.
- Combined remote/local reads: a re-attached table is an ordinary L0
  table, so highest-sequence-wins applies across both.

### Changed

- `archive_commit` enforces the tombstone rule itself. It refuses, with
  `Error::WouldResurrect { table }`, any removal that would resurrect a
  deleted key in the live view or a live snapshot. This replaces 0.10's
  documented caller discipline, which missed same-level and shallower
  tables.

## [0.11.0]

### Added

- `WriteBatch<KEY_MAX, VAL_MAX, OPS>`: a caller-owned, fixed-capacity
  batch of puts and deletes.
- `Db::write(batch)` applies a batch atomically with a single WAL block
  write and returns the base sequence number. An empty batch is a no-op.
- `Error::BatchTooLarge` for a batch larger than one WAL block. All
  validation happens up front, so a rejected batch leaves no trace.

### Fixed

- A failed `put` left its WAL record staged and reused its sequence
  number, so the mutation could resurrect through a later commit.
  `put`, `delete` and `write` now roll the stage back when the block
  write fails.

## [0.10.0]

### Added

- Archive API: `Db::level_tables`, `Db::archive_plan` (returns an
  `ArchivePlan`), and `Db::archive_commit`, which drops the table from
  the manifest in one atomic write and then reclaims its blocks.
- `Db::device()` is public so the caller can stream a table's blocks to
  its own remote sink. horton performs no networking.
- `archive_commit` is idempotent: `Ok(false)` when the table is already
  gone.
- Archiving tables that carry tombstones relies on a documented caller
  discipline (delete-bearing workloads archive only from the bottommost
  level). 0.12 replaces it with an enforced check.

### Changed

- Rust edition 2021 to 2024.

## [0.9.0]

### Added

- miri over the test suite. The crate forbids `unsafe`, so this is a
  pure UB check. Two exclusions (the `esp32s3` test binary and one fuzz
  test) are sandbox hangs, not test failures.
- In-tree, dependency-free fuzzers for the WAL, SSTable and manifest
  decoders. Bit flips, truncations and splices must yield clean errors,
  never a panic.
- Crash injection over compaction merges and manifest commits, not only
  flush: recovery must see exactly the pre- or post-commit state.

## [0.8.0]

### Added

- `Db::compaction_pending()` reports whether a compaction job is
  selectable.

### Changed

- Compaction works on every level. It takes the deepest full level; a
  full level deeper than L0 compacts its oldest table plus the
  overlapping tables in the next level.
- `NoSpace` is decided at select time, before any merge I/O, and only
  for a full bottommost level whose tables the merge does not absorb.
  A full L1 now drains into L2.
- `compact_step` returns `Progress::Done` when no job is selected.

### Fixed

- `SpiFlash::erase_sector` restores `CTRL` on every error path. A
  sector-erase timeout used to leave it cleared, destroying the
  boot-configured read mode.

## [0.7.0]

### Added

- ESP32-S3 SPI flash driver `SpiFlash<B: RegBus>` (`src/esp32s3.rs`),
  generic over a register-bus trait so all of its logic is safe code.
  The volatile MMIO adapter lives in the board crate.
- Sector erase, page program and user-mode `0x03` reads follow ESP-IDF
  v5.2's LL-layer register sequences.
- Write-enable is checked after every WREN (`Error::WriteEnableFailed`)
  and every busy poll is bounded (`Error::Timeout`).
- Host tests against a mock NOR chip, including a full `Db` on
  `FlashBlockDevice<SpiFlash<MockBus>>`. The driver is not yet verified
  on silicon: QEMU does not emulate the SPI user-command path.

## [0.6.0]

### Added

- Build gate for `xtensa-esp32s3-none-elf` with the ESP Rust fork
  (`xtensa-check.sh`).
- Bare-metal ESP32-S3 smoke binary (`xtensa-smoke/`) that boots under
  QEMU and drives a `Db` through put, get, delete, flush, compact, scan
  and snapshot.
- `Flash` trait and `FlashBlockDevice<F>`, an erase-aware `BlockDevice`
  wrapper: each whole-block write is erase-sector then program.
- `ESP32S3` const profile with compile-time size assertions, and
  `BUDGET.md`.

## [0.5.0]

### Added

- `Scan`, a merge iterator that borrows `&Db`, with `seek(start, end,
  max_seq)` and `next`. Prefix scans use an exclusive end bound.
- Snapshot reads: `snapshot()` (up to 8 live), `release_snapshot()`,
  `get_at()`, and `TableReader::get_at`/`lookup_at`.
- Executable models `model_winner`, `model_visible` and
  `model_keep_set` in `src/model.rs`, with property and differential
  tests.

### Changed

- The memtable and SSTables keep full version chains. Compaction keeps
  each key's keep-set and drops a bottommost newest tombstone only when
  it predates every live snapshot.

## [0.4.1]

### Added

- Compaction returns its input tables' block runs to the free list
  strictly after the manifest commit. This is best-effort; leftovers
  are swept by the next open.

### Changed

- On-disk format policy before 1.0: no compatibility across minor
  versions. A foreign manifest magic is `CorruptManifest`.
- Manifest magic `hrtman01` becomes `hrtman02` for the length-prefixed
  key-bound encoding.

## [0.4.0] - 2026-09-14

### Added

- `Db::compact_step(&mut Compaction)` returning `Progress::{More,
  Done}`, with caller-owned typed scratch. L0 to L1 only.
- Linear-scan k-way merge over up to 8 inputs; highest sequence wins.
- One output block per call; the final call commits the manifest
  atomically. A crash leaves exactly the pre- or post-compaction state.
- Tombstones are dropped only when no level numbered 2 or higher
  overlaps the output span.
- Slicing-by-8 CRC, a reused `get` scratch buffer, word-chunked zero
  scans, and callgrind bench harnesses.

### Fixed

- Manifest key bounds were written as full 256-byte arrays (544 bytes
  per table), overflowing a 4 KiB manifest block at 8 tables. They are
  now length-prefixed.

## [0.3.0] - 2026-09-13

### Added

- Full read path in `get()`: memtable, then L0 newest-first, then deeper
  levels, with key-range, bloom and sequence pruning. The highest
  sequence wins across levels, and a newer tombstone hides older values.
- `FreeList` with first-fit run allocation: free list first, claimed
  only after the manifest commit.
- The open-time sweep reclaims orphaned table blocks.
- The WAL wraps atomically with the flush that fills it; recovery skips
  stale pre-wrap blocks with a sequence floor.

## [0.2.0] - 2026-09-13

### Added

- SSTable writer and reader: immutable sorted runs of fixed-size blocks
  (format in SPEC §4.4).
- `Db::flush()` streams the memtable into an L0 SSTable.
- Double-buffered manifest and its atomic commit protocol.
- Bump-pointer block allocation.
- `get()` reads L0 tables newest-first.

## [0.1.0]

### Added

- MemTable: sorted slots over a bump arena.
- WAL: append-only, CRC-framed records written as whole blocks.
- Recovery replays the WAL up to the first corrupt or truncated record,
  the torn tail.
- The poll-based `BlockDevice` trait, with an in-memory device in
  tests.
- Crash injection over 3-op scripts.
