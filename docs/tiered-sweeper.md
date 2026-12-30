# Tiered storage sweeper + table-shipping replication

**Status:** design spec (2026-10-01). Blessed as a direction by Mark;
details open where marked.

**Implementation status:**
- 2026-10-01: PG ColdSink done — native `PgTableSink` in `horton-pg-sink`,
  `horton-sweeper` crate published (pluggable sink trait).
- 2026-10-02: replica-side LWW merging done in horton core (this doc §7,
  "Implemented"). Manifest magic `hrtman05` → `hrtman06` (old DBs will
  not open — accepted pre-1.0 policy).

## 1. Goal

Run horton on small fixed cloud volumes (1 GiB Fly/Hetzner) with two
properties volumes alone can't give:

1. **Tiered storage** — hot data on the volume, cold data in cheap storage,
   via two archive sweeps: by *age* (steady state) and by *pressure*
   (safety valve).
2. **Replication** — spin up another Fly machine / EC2 instance and get an
   eventually-consistent copy, without a second database system.

## 2. Layering: policy lives outside horton

Everything in this spec is a **host-side policy loop** — a new crate next
to `horton-pg-sink`, not code inside horton. Rationale:

- Horton's core is `no_alloc`, clock-free, and deliberately does **not**
  track read access (write-on-read would burn flash endurance — see
  `docs/adr/0012-nor-flash-endurance.md`). Policy needs clocks, heuristics,
  and network I/O; none of that belongs in the core.
- The mechanism the policy needs **already exists** in horton:
  - `Db::archive_plan(level, table_id)` → immutable sealed table bytes,
    streamed out through `Db::device()`.
  - `Db::archive_commit(level, table_id)` → one atomic manifest write
    drops the table and reclaims its slot. Refuses with
    `Error::WouldResurrect` when the table's tombstones still shadow live
    data, or its expiring values sit over older values that outlive them
    (so: prefer insert-only tables, or compact first; ADR-0079).
  - `Db::ingest_table(&SealedTable, remote: &R, src_base)` → crash-safe
    re-attach of a sealed table from *any* `BlockDevice` — including a
    network-backed one. The copy gets a fresh table id of the receiving
    database's own (`Ingested::id`), so tables from several primaries,
    which all number from 0, never collide (decided 2026-12-14, Mark;
    ADR-0067). A descriptor matching a live table in every field but
    the id is a retry and attaches nothing; once compaction has merged
    the copy away, a retry attaches again (§7, "Delivery order"). Needs
    L0 room (`NeedsCompaction` when full).
- `horton-pg-sink` is the reference cold path to Postgres (watermarked
  drain); the sweeper reuses its upload-then-commit discipline.
- **Sink contract (decided 2026-10-01, Mark): the cold target is
  configurable.** `horton-sweeper` defines the sink as a trait —
  `seal(descriptor)`, stream blocks, `commit() -> Receipt`, plus read-back
  for the cold path and replica bootstrap. Postgres and object storage are
  first-party impls; a secret third sink implements the trait. We are
  keepers of the contract and the shape (the `SealedTable` descriptor,
  the upload-then-verify-then-commit discipline), agnostic to where the
  bytes land.
- **New crate `horton-sweeper`** (decided 2026-10-01, Mark): for exactly
  that reason — the contract lives in the crate, sinks plug into it. Not
  grown inside `horton-pg-sink` (that crate is the Postgres sink impl, and
  stays one).

## 3. Gap: table inventory API

The sweeper must enumerate tables — level, id, key bounds, min/max seq,
entry count, block count — to choose victims. `Manifest::tables()` is
public but unreachable through `Db`; there is no public inventory
accessor today. **Required small addition** (in horton, behind no new
feature): e.g. `Db::tables(level: usize) -> Option<&[TableRef<KEY_MAX>]>`.
`TableRef` is already public (it rides in `ArchivePlan`). Everything else
the sweeper needs is public.

## 4. Sweep 1 — by age (steady state)

- The sweeper keeps a **seq→wall-clock index**: it observes every seal
  (level, table id, max_seq) and stamps it. Tiny, host-side, persisted
  however the host likes (sqlite, a file, Postgres). The stamp lands in
  horton via `Db::stamp_table(id, node_id, seal_wall)` (2026-10-02) —
  the same observation feeds both the age sweep and the replica LWW
  merge, so the seal log is observed once and used twice.
- Policy: tables with `max_seq` older than `age_threshold` (per key-prefix
  if wanted) are archived: `archive_plan` → upload bytes to cold storage →
  verify → `archive_commit`.
- Cadence is periodic and predictable — this is the steady state for
  time-series/telemetry workloads (the `flight-recorder` sizing preset).
- If keys are rewritten, archive the deepest level first, and the
  lowest `max_seq` first within a level: a key whose newer version is
  archived before its older one reads as the older one again. `max_seq`
  alone does not order a key's versions across levels (ADR-0079).
- Insert-only workloads never trip the tombstone rule; with deletes, or
  TTLs on rewritten keys, the sweeper compacts the candidate table down first (or skips it for the
  pressure sweep's colder candidates).

## 5. Sweep 2 — by pressure (safety valve)

- Trigger: free slots below `min_free_slots`, or table bytes above a
  high-water mark. This is the valve for when the age sweep falls behind
  or a burst fills the volume.
- **Victim selection without access tracking in the DB.** Horton's reads
  stay side-effect-free; coldness is inferred:
  1. Primary signal: **key-range / seq recency** — low `max_seq` and key
     ranges far from the write head are cold. For time-series this is
     exact (newest tables are hottest, by construction).
  2. Optional **host hot-range hints**: the application samples its own
     hot keys (1-in-N, in the cache layer — §6) and the sweeper spares
     tables whose key bounds intersect. The DB never sees this.
  3. Tombstone-rule-aware: skip (or compact-first) tables whose commit
     would hit `WouldResurrect`.
  4. Never target L0's head or an in-flight compaction's inputs
     (`archive_commit` aborts the in-flight job; the policy shouldn't
     cause that routinely).
- Victims go through the same upload-then-commit path as the age sweep.

## 6. Host-side access tracking (write-behind cache note)

Mark's wrinkle, recorded: read tracking **must not** live in horton
(flash wear), but it works fine **above** horton — in a write-behind
cache on a cloud volume, where the backing store is network block and
there is no wear budget to protect. That layer owns the LRU/LFU, feeds
hot-range hints to the pressure sweep (§5.2), and horton stays dumb.
On raw flash the cache still works; it just doesn't persist its heat
map across restarts (or persists it lazily — host's choice).

## 7. Replication: sealed tables are the unit

The key insight: **a sealed SSTable is immutable**, so it is the natural
replication unit. No WAL shipping, no row-level oplog, no conflict
resolution on the write path.

- The primary exposes sealed tables (inventory from §3 + byte stream,
  same shape as the archive path). The replica fetches
  `(SealedTable, bytes)` and calls `ingest_table`. A crashed mid-copy
  transfer retries cleanly, and at-least-once delivery is safe **in
  order** (next point).
- **Delivery order (ADR-0077, issue #137).** Deliver one primary's
  flushed tables in flush order, each after the one before it was
  acknowledged, and none of its compaction outputs: a job that began
  before a delete was flushed seals the deleted version into a later
  table. An empty replica may start from the primary's live tables,
  deepest level first and level 0 last, oldest first; do that too when
  the primary compacted a flushed table before it was shipped.
  To redeliver a table after a later one was ingested, replay every
  later one too, in order. The reason: compaction on the replica drops a
  tombstone together with the versions it hid, so an older table attached
  afterwards brings the deleted key back, with no error, until the table
  holding the delete lands again. Do not ship one primary's tables
  concurrently. Streams of different primaries are independent.
- The `remote: &R: BlockDevice` parameter means the replica can read the
  primary's table bytes through a network-backed device impl, or through
  the cold store (S3) — the primary doesn't even need to stay up for a
  new replica to bootstrap from cold storage.
- What does **not** replicate: the memtable and WAL tail. A replica lags
  the primary by up to one flush, by design.
- **Topology: primaries are multi-writer-capable** (revised 2026-10-01 —
  Mark vetoed single-writer-per-shard as a concession). Conflict analysis:
  append-mostly workloads (timestamps, UUIDs — horton's home turf) are
  **conflict-free by construction**: keys are unique per writer, so
  table-shipping replication needs no resolution at all. True key
  collisions across primaries resolve by deterministic LWW on
  (source wall-clock at seal, node_id), applied identically by every
  replica → deterministic convergence. This is *not* linearizability and
  is documented as such. v1: ship and test the conflict-free path first;
  the collision path gets its own convergence test (two primaries, same
  key, all replicas converge identically).
- Consistency: **eventual**, stated plainly. A replica converges as
  tables seal; reads may be stale by the memtable tail. Documented, not
  hidden.
- Open verification: `ingest_table` preserves the source table's
  seqnums — the replica's `next_seq` must stay ≥ max ingested seq across
  ingest + local writes. Verify with a dedicated test before calling
  replication done.

### Implemented 2026-10-02: replica-side LWW merging (horton core)

The collision path is no longer host-side: every replica resolves it
identically inside the read path.

- **Per-table origin.** `TableRef` (and the `SealedTable` ingest
  descriptor) carries `node_id: u32` + `seal_wall: u64` (seconds). Flush
  writes `(own_node, 0)`; `ingest_table` records the descriptor's origin
  into the manifest. `TableRef::EMPTY` is `(0, 0)` = unstamped/legacy.
  Origin is a manifest attribute — the SSTable format is untouched — and
  the manifest magic bumped `hrtman05` → `hrtman06`.
- **`Db::stamp_table(id, node_id, seal_wall)`.** Host-driven post-hoc
  manifest edit (horton stays clock-free); this is what the sweeper's
  seal log calls. Idempotent on identical re-stamp; `Error::StampConflict`
  on conflicting re-stamp (table ids are never reused, so conflict =
  caller bug). A stamp may fill in a missing piece once — the wall on an
  own-node `(node, 0)` flush output, or the whole origin on a legacy
  `(0, 0)` table — but a set `node_id` never changes hands and a stamp
  never replaces a set wall. Stamp promptly: unstamped sorts as wall 0,
  below every stamped table, and a table compaction has taken whole can
  no longer be stamped (`Ok(false)`). A wall that lands while a job is
  still reading the table holds for all its versions, those already in a
  committed output included (revised 2026-12-28, ADR-0076, issue #135:
  the job used to keep the wall it read at select).
- **Version-based read merge** (`src/version.rs`, pure and unit-tested).
  Version = `(node_id, seal_wall, seq)`; same node → higher seq wins
  (bit-identical to the legacy rule); different nodes → higher
  `(seal_wall, node_id)` wins. `Db` config gains `node_id` (default 0 =
  legacy single-node); the memtable seeds `(own_node, u64::MAX, seq)`, so
  read-your-writes is exact. Zero behavior change when nothing is
  stamped: all `(0, 0)` → every comparison is same-node.
  Revised 2026-12-29 (ADR-0094, issue #171): the two comparisons are not
  transitive together, so a read finds each node's newest version first
  and compares only those across nodes. Before, `get` and a scan could
  disagree on a key two nodes wrote.
- **Pure-node compaction jobs.** Job selection partitions inputs by exact
  `node_id` (L0 tries node groups oldest-first). Outputs inherit
  `(job_node, max input/target seal_wall)` — grouping-independent.
  ~~A foreign target table overlapping the job's range vetoes the job~~:
  revised 2026-12-14 (ADR-0067, issue #102). The veto never cleared at
  the bottom level, so two nodes writing interleaved keys (timestamps,
  UUIDs: the conflict-free home turf) left one table per alternation
  and wedged the store with `RegionFull` at 14 keys. Now a level keeps
  only one node's tables disjoint; a job's targets are its node's
  tables, and other nodes' tables may overlap them. Reads already rank
  every covering table by version, not level.
  Revised 2026-12-30 (ADR-0092, issue #127): each node kept a slot for
  good, so a store ran out of them at a number of nodes. Under region
  pressure, small bottom tables of several nodes now merge into **mixed
  tables**, where each entry ends in its own `(node, wall)`. Only stamped
  tables take part. `node_id` `u32::MAX` marks a mixed table and is no
  node's id.
- **Version-aware tombstone-drop rule.** The legacy min_seq-only rule is
  unsound once winners are version-based (tombstone at seq 100 from node
  A sealed at wall 100 vs overlapping node-B table sealed at wall 50 with
  `min_seq = 9000`: dropping the tombstone resurrects B's versions). New
  rule: drop only if the tombstone hides nothing in any overlapping
  outside table — same node → the legacy seq check; foreign node → drop
  iff `(tombstone_wall, tombstone_node) < (table_wall, table_node)`, or
  the table holds no key the tombstone covers. Until 2026-12-28 the
  second half was missing: one quiet node's table inside the range kept
  every tombstone for good (ADR-0070, issue #125). A tombstone whose
  wall a stamp could still raise counts as above every foreign table
  (ADR-0076), so stamp every flush: without a wall, a tombstone stays as
  long as any foreign table holds a key it covers.
- **Snapshots unchanged**: scalar `max_seq` watermarks stay a
  single-node concept; version-vector snapshots are explicitly out of
  scope.
- **Tests** (`tests/lww_merge.rs`, 13): two-node read determinism
  (both wall orders, node_id tiebreak, unstamped-below-stamped,
  foreign tombstone shadowing), the derived unsound-drop scenario (must
  NOT drop — verified to fail under the legacy rule by mutation) plus a
  positive control (drops when the foreign wall is older), stamp
  idempotency/conflict/missing, ingest origin preservation,
  `with_node_id` flush origin. The existing suite passes unmodified
  (legacy-compat).
- **Known limitation** (documented honestly): table-level origin is a
  proxy — two replicas with different compaction histories can transiently
  diverge on true key collisions (conflation gap); they converge once
  both compact the colliding range. Rare × rare. It shows within one
  store too (Snag #103): a merge gives its output the job's greatest
  wall, so a node's older version can come to outrank another node's
  newer one with no write in between. Node 9 puts `k` at wall 1040,
  node 3 range-deletes over `k` at wall 1014, and the put wins; once
  node 3's tombstone merges with a node-3 table sealed at 1060, the
  tombstone carries 1060 and `get(k)` reads `None`. Keys that no two
  nodes write (the conflict-free path) are never affected. The exact
  fix is a per-entry origin in every table; not taken (ADR-0067). Mixed
  tables have one (ADR-0092), so a version keeps the wall it had when it
  was mixed, but tables of one node still share theirs.
- **Known limitation: a merged delete and another node's late table**
  (ADR-0077). Node 2 deletes `k` at wall 200, and a replica merges the
  tombstone away. Node 3's older table with `k` at wall 50 then lands for
  the first time, and `get(k)` reads node 3's value; a replica that still
  held the tombstone reads `None`. Unlike the conflation gap, this does
  not heal by compacting. It also needs a key that two nodes write.

## 8. Tiered reads

- Hot path: local `Db::get` / scans, unchanged.
- Cold path: the cold store (Postgres via pg-sink, or object storage)
  answers for archived key ranges. The sweeper's inventory (§3) tells the
  router which ranges are cold.
- Heat re-attach: if a cold range gets hot, `ingest_table` grafts it back
  (needs L0 room — the sweeper compacts or ages something else out first).
  No data movement the DB didn't already know how to do. Local deletes
  made since the archival may be merged away and do not hide the
  re-attached versions: the host deletes those keys again (ADR-0077).

## 9. The seq→wall-clock index: tradeoff analysis

The age sweep needs `max_seq → wall-clock` per sealed table. Key facts
that shape the tradeoff:

- Write volume is tiny: one entry per table seal (flushes/compactions —
  a few per minute at most). Read pattern is trivial: periodic full scan,
  filter by time. Nothing here needs a query planner.
- **The index is a hint, not source of truth.** If it's empty, stale, or
  wrong, the pressure sweep (§5) still bounds capacity; the only effect
  is archival timing shifting by the staleness window. This decision
  cannot cause data loss.
- Observation race: the sweeper polls inventory (§3), so a table can seal
  *and* be compacted away between polls — its data survives in the merged
  table, which gets stamped on the next poll. Age attribution drifts by
  at most the poll interval. At day-scale thresholds, noise.

Options:

1. **In-memory + periodic snapshot** (JSON/bincode every N minutes, plus
   on clean shutdown). Simplest possible, zero deps. Crash loses ≤ N
   minutes of stamps → affected tables look younger → archived slightly
   late. For day-scale thresholds the error is noise. Best when you don't
   care about precision.
2. **Append-only log** (one line per seal: `seq, timestamp`; replay on
   boot; rotate occasionally). Crash-safe, ~50 lines, no deps. fsync
   policy is yours (per-seal for the paranoid, periodic for the sane —
   staleness only shifts timing). Best durability-per-complexity.
3. **sqlite.** Full durability and SQL — but the heaviest dependency in
   the list (C library or bundled build) for a workload that is one
   append and one scan. Only wins if the sweeper later grows genuinely
   relational needs (audit log, multi-tenant bookkeeping). Today it has
   none.
4. **Reuse the cold store (Postgres).** Zero new infra *if* PG is the
   sink — but couples the sweeper to PG when the sink is S3 or the secret
   third one, and adds a network round-trip per seal. Fine as an option,
   bad as the default.

**Decided 2026-10-01 (Mark): append-only log.** One line per seal,
replay on boot, rotate occasionally. In-memory+snapshot stays documented
as the coarse-threshold "don't care" mode. sqlite only if the sweeper's
state ever outgrows a log.

## 10. Open questions (Mark's calls)

1. Single-writer primary per shard — ~~blessed as the model~~ **revised
   2026-10-01**: multi-writer primaries allowed (Mark vetoed the
   concession); append-mostly workloads are conflict-free by
   construction; true key collisions resolve by deterministic LWW on
   (seal wall-clock, node_id) — convergent, not linearizable.
2. ~~Reference cold target~~ **Decided 2026-10-01:** pluggable sink trait;
   PG + object storage first-party; third sinks to the contract.
3. ~~New crate or grow pg-sink~~ **Decided 2026-10-01:** new
   `horton-sweeper` crate holds the contract.
4. ~~Seq→time index backing~~ **Decided 2026-10-01 (Mark):**
   append-only log.
5. ~~Replica-side LWW merging~~ **Implemented 2026-10-02** — per-table
   origin + `Db::stamp_table` + version-based read merge + pure-node
   compaction jobs with foreign-target veto + version-aware
   tombstone-drop rule (see §7). Manifest magic `hrtman05` → `hrtman06`.
6. ~~PG ColdSink~~ **Implemented 2026-10-01** — native `PgTableSink` in
   `horton-pg-sink`; `horton-sweeper` published with the pluggable sink
   trait.
