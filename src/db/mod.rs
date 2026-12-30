//! The database: WAL + memtable + `SSTables` in fixed table slots.
//!
//! Write path is WAL-first: every mutation is appended to the WAL and
//! committed before it lands in the memtable, so a crash can only lose the
//! un-acknowledged tail. [`Db::flush`] drains the memtable into an immutable
//! `SSTable` in a free table slot and commits the manifest; the manifest
//! commit is the single atomic visibility point — a crash before it leaves
//! the old manifest plus a replayable WAL, a crash after it leaves the new
//! state. Reads are served from the memtable first, then level 0 (newest
//! table first), then deeper levels in order; every table is key-range
//! pruned and bloom-gated, and the hit with the highest sequence number
//! wins.
//!
//! This module holds the handle, `open()`, and the write path; the rest of
//! [`Db`]'s methods live by concern in `read`, `flush`, `compaction`,
//! `archive` (archive and ingest), and `invariants`.

use core::cell::RefCell;

use crate::batch::WriteBatch;
use crate::cache::{BlockCache, CachePort, CacheStats};
use crate::compact::COMPACTION_KMAX;
use crate::device::BlockDevice;
use crate::error::Error;
use crate::manifest::{MIXED_NODE, Manifest, ManifestEdit, ManifestLayout, TableRef};
use crate::memtable::MemTable;
use crate::slots::{MAX_SLOTS, SlotMap};
use crate::sstable;
use crate::wal::{Op, RecoverState, WAL_RECORD_OVERHEAD, WalWriter};
use recover::LogLoad;

mod archive;
mod compaction;
mod flush;
mod group;
mod invariants;
mod read;
mod recover;

pub use archive::{ArchivePlan, Ingested, SealedTable};
pub use group::{GROUP_BLOCKS_MAX, GroupCommit, GroupOp};
pub use read::{MemProbe, ReadScratch, TableView};

/// Where the database lives on the device, in block ids.
///
/// horton splits its part of the device into three regions that must not
/// overlap:
///
/// - **Manifest:** the root record of what is stored where, kept in two
///   copies (or a ring of copies) so a crash mid-update always leaves one
///   whole. Each copy spans
///   [`Manifest::max_blocks`](crate::Manifest::max_blocks) blocks, one for
///   small shapes.
/// - **WAL** (write-ahead log): every write lands here before the call
///   returns, so it survives a crash. [`Db::flush`] moves the writes into
///   a table and lets the WAL start over. Each write (or [`WriteBatch`])
///   uses one block until the next flush; when the WAL runs out, writes
///   fail with [`Error::WalFull`].
/// - **Tables:** the sorted, read-only files that flushes and compaction
///   write. The region is split into `levels × tables_per_level` equal
///   slots, one table each, and a slot must hold a full memtable's table.
///
/// Most programs use [`Config::whole_device`], which places all three for
/// a device of a given size. [`Config::new`] places them by hand, for
/// example to leave room on the device for other data. [`Db::open`]
/// refuses overlapping or too-small regions with [`Error::BadConfig`], and
/// [`Db::config`] shows the layout in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// First block id of the WAL region.
    pub wal_start: u64,
    /// One past the last block id of the WAL region.
    pub wal_end: u64,
    /// First block id of the `SSTable` region.
    pub tbl_start: u64,
    /// One past the last block id of the `SSTable` region.
    pub tbl_end: u64,
    /// First block of the first manifest copy.
    pub manifest_a: u64,
    /// First block of the second manifest copy (unused by a ring).
    pub manifest_b: u64,
    /// Manifest copies in a ring from `manifest_a`; 0 for the default pair.
    pub manifest_ring: u32,
    /// Device size in blocks for a [`whole_device`](Config::whole_device)
    /// layout; 0 when the regions are placed by hand.
    pub device_blocks: u64,
    /// This node's identity for replica-side LWW merging (`0` = legacy
    /// single-node: every table sorts by sequence number exactly as
    /// before). A node that replicates — ships its sealed tables to other
    /// nodes, or ingests theirs — sets a nonzero id (see
    /// [`Db::stamp_table`]); the memtable's versions then carry it, and
    /// cross-node conflicts resolve deterministically on
    /// (`seal_wall`, `node_id`). Not part of the on-device layout: it is
    /// the *handle's* identity, so reopening under a different id is a
    /// caller bug, not a format concern. [`MIXED_NODE`](crate::MIXED_NODE)
    /// is not a node's id: [`Db::open`] returns [`Error::BadConfig`].
    pub node_id: u32,
    /// The shallowest level a table is written into with its data blocks
    /// compressed (LZ77, ADR-0008): flushes (level 0) and compaction
    /// outputs into shallower levels store their blocks raw. 2 by
    /// default, so levels 0 and 1, the ones rewritten soonest, are
    /// written raw (ADR-0030); 0 compresses every table, and `LEVELS` or
    /// more none. It applies when a table is written: a table compaction
    /// moves down whole keeps its blocks as they are, and so does an
    /// ingested one.
    ///
    /// A table's blocks are a fixed size and its entries are packed by
    /// their raw size, so compressing a table saves none of its blocks:
    /// it costs a trial compression for every block written and an
    /// inflate for every block read. Not part of the on-device layout:
    /// every block says whether it is compressed, so reopening under
    /// another threshold reads everything and changes only what is
    /// written next.
    pub compression_from_level: u8,
}

impl Config {
    /// Uses blocks `0..device_blocks` for the database and lets it choose
    /// the layout.
    ///
    /// [`Db::new`] resolves the layout from the database's shape: the
    /// manifest copies come first, then the WAL (about an eighth of the
    /// remaining blocks, at least two), then the table region, which runs
    /// to the end of the device in whole slots. Blocks left over from
    /// rounding the slots go to the WAL. [`Db::config`] shows the result.
    ///
    /// The layout depends only on `device_blocks` and the manifest's size
    /// (`block`, `key_max`, `levels`, `tables_per_level`, and the number
    /// of copies from [`with_manifest_ring`](Config::with_manifest_ring)),
    /// so reopening with the same values always finds the data where it
    /// was, and reopening with others is [`Error::LayoutChanged`].
    /// Changing the memtable size does not move anything.
    ///
    /// `device_blocks` is the device's size divided by its block size: for
    /// a 1 MiB flash partition of 4096-byte sectors, 256. It must be at
    /// least [`Db::MIN_DEVICE_BLOCKS`] for the shape, or [`Db::open`]
    /// returns [`Error::BadConfig`].
    #[must_use]
    pub const fn whole_device(device_blocks: u64) -> Self {
        Self {
            wal_start: 0,
            wal_end: 0,
            tbl_start: 0,
            tbl_end: 0,
            manifest_a: 0,
            manifest_b: 0,
            manifest_ring: 0,
            device_blocks,
            node_id: 0,
            compression_from_level: DEFAULT_COMPRESSION_FROM_LEVEL,
        }
    }

    /// Places the regions by hand: the WAL at `wal_start..wal_end`, the
    /// tables at `tbl_start..tbl_end`, and the two manifest copies at
    /// `manifest_a` and `manifest_b` (each
    /// [`Manifest::max_blocks`](crate::Manifest::max_blocks) blocks long).
    /// Ranges include the start and exclude the end. Prefer
    /// [`whole_device`](Config::whole_device) unless the database shares
    /// the device with other data.
    #[must_use]
    pub const fn new(
        wal_start: u64,
        wal_end: u64,
        tbl_start: u64,
        tbl_end: u64,
        manifest_a: u64,
        manifest_b: u64,
    ) -> Self {
        Self {
            wal_start,
            wal_end,
            tbl_start,
            tbl_end,
            manifest_a,
            manifest_b,
            manifest_ring: 0,
            device_blocks: 0,
            node_id: 0,
            compression_from_level: DEFAULT_COMPRESSION_FROM_LEVEL,
        }
    }

    /// Keeps `copies` manifest copies back to back from `manifest_a`
    /// instead of the pair at `manifest_a` and `manifest_b`. Commits
    /// rotate through the copies, so each copy's blocks are erased once
    /// per `copies` commits: on NOR flash, where the manifest is the most
    /// frequently erased region, this multiplies its life. Fewer than two
    /// copies are treated as two.
    #[must_use]
    pub const fn with_manifest_ring(mut self, copies: u32) -> Self {
        self.manifest_ring = if copies < 2 { 2 } else { copies };
        self
    }

    /// Sets this handle's node identity for replica-side LWW merging (see
    /// the [`node_id`](Self#structfield.node_id) field). `0` (the default)
    /// is legacy single-node: every table sorts by sequence number exactly
    /// as before.
    #[must_use]
    pub const fn with_node_id(mut self, node_id: u32) -> Self {
        self.node_id = node_id;
        self
    }

    /// Compresses the data blocks of tables written into `level` and
    /// deeper levels only (see the
    /// [`compression_from_level`](Self#structfield.compression_from_level)
    /// field): 0 compresses every table, and `LEVELS` (the level count)
    /// or more none. The default is 2.
    #[must_use]
    pub const fn with_compression_from_level(mut self, level: u8) -> Self {
        self.compression_from_level = level;
        self
    }

    /// Whether tables written into `level` compress their data blocks.
    pub(crate) const fn compresses(&self, level: usize) -> bool {
        level >= self.compression_from_level as usize
    }
}

/// [`Config::compression_from_level`] unless set: levels 0 and 1 raw.
pub const DEFAULT_COMPRESSION_FROM_LEVEL: u8 = 2;

/// Table-region occupancy, from [`Db::slot_stats`].
///
/// The table region is `slots` fixed slots of `slot_blocks` blocks, one
/// table per slot (see [`SlotMap`]). `used + reserved + free == slots`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotStats {
    /// Total table slots (`LEVELS * TABLES`).
    pub slots: u32,
    /// Blocks per slot: the largest table the region holds.
    pub slot_blocks: u64,
    /// Slots holding a live table.
    pub used: u32,
    /// Slots reserved by the in-flight compaction job.
    pub reserved: u32,
    /// Slots available to the next flush, ingest, or compaction output.
    pub free: u32,
}

/// Summary of a [`Db::open`] call.
#[derive(Debug, Clone, Copy)]
pub struct OpenReport {
    /// WAL records recovered: replayed into the memtable, or written to a
    /// level-0 table when they outgrow it (see [`Db::open`]).
    pub recovered_records: u64,
    /// Highest sequence number found; the next mutation uses `max_seq + 1`.
    pub max_seq: u64,
    /// `SSTables` referenced by level 0 of the recovered manifest.
    pub l0_tables: usize,
}

/// How many compaction jobs a [`Db`] can have in flight at once: one per
/// [`Lane`].
pub const COMPACTION_LANES: usize = 2;

/// Which of a [`Db`]'s compaction jobs a
/// [`compact_step_in`](Db::compact_step_in) call drives. Each lane has
/// its own [`Compaction`](crate::Compaction) scratch and at most one job (ADR-0025).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    /// The lane [`compact_step`](Db::compact_step) uses.
    First,
    /// A second job, alongside the first.
    Second,
}

impl Lane {
    /// Every lane.
    pub const ALL: [Self; COMPACTION_LANES] = [Self::First, Self::Second];

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::First => 0,
            Self::Second => 1,
        }
    }
}

/// A compaction job in flight, as the `Db` knows it: enough to keep two
/// jobs off each other's tables and to give back what one holds when it
/// is abandoned. The job's working state is in its scratch.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Job {
    /// The job's generation; its scratch carries the same, unless the
    /// job was disowned (see `Db::disown_jobs`).
    pub(crate) generation: u32,
    /// True while the job holds its inputs and, between outputs, a slot.
    pub(crate) active: bool,
    /// The job runs alone: it is tight or serves a request, and its
    /// slot arithmetic assumes no other job takes or frees a slot.
    pub(crate) alone: bool,
    /// The level the job writes its outputs to.
    pub(crate) target: u8,
    /// The slot reserved for the output being written
    /// ([`Job::NO_SLOT`]: none).
    pub(crate) reserved: u8,
    /// Free slots the job was admitted for.
    pub(crate) need: u8,
    /// Slots of the job's live input tables, one bit per slot. No other
    /// job may take one of them, and archiving one aborts the job (its
    /// merge still reads the table).
    pub(crate) inputs: u64,
    /// Slots of the other nodes' tables the job's merge looks in before it
    /// drops a tombstone (ADR-0070). Like an input, none may be retired
    /// while the job runs; unlike one, two jobs may share it.
    pub(crate) foreign: u64,
}

impl Job {
    pub(crate) const NO_SLOT: u8 = u8::MAX;

    pub(crate) const IDLE: Self = Self {
        generation: 0,
        active: false,
        alone: false,
        target: 0,
        reserved: Self::NO_SLOT,
        need: 0,
        inputs: 0,
        foreign: 0,
    };
}

/// Maximum live snapshots. Snapshot slots are plain `u64`s in the `Db`;
/// the bound keeps that state tiny and the exhaustion error explicit.
pub(crate) const MAX_SNAPSHOTS: usize = 8;

/// The database handle. Owns the WAL writer (and through it, the device),
/// the memtable, the manifest, and the table-region slot allocator.
///
/// # Dropped calls
///
/// Any of the futures may be dropped at a device wait: a timeout, or the
/// losing arm of a `select`. The call then leaves what one that failed
/// with [`Error::Device`] at that wait leaves, and the next call cleans up
/// (ADR-0088). A dropped write is not visible; until the next successful
/// [`flush`](Db::flush) it counts against the memtable, and a reopen may
/// bring it back, whole or not at all.
///
/// # Type parameters
///
/// Prefer [`db_types!`](crate::db_types), which takes these by name.
///
/// | Parameter | Meaning | Checked at compile time |
/// |---|---|---|
/// | `D` | the [`BlockDevice`] | `D::BLOCK == BLOCK` |
/// | `BLOCK` | device block size in bytes | fits the largest WAL record (a TTL put, `31 + KEY_MAX + VAL_MAX`), range tombstone, and bloom filter; exceeds the 28-byte manifest block frame |
/// | `KEY_MAX` | longest key | `1..=65535` |
/// | `VAL_MAX` | longest value | `..=65535` |
/// | `CAP` | memtable entry slots | |
/// | `ARENA` | memtable key/value bytes | at least `KEY_MAX + VAL_MAX` |
/// | `LEVELS` | LSM levels. `1` disables compaction: level 0 fills, then flush reports [`Error::RegionFull`] | `LEVELS * TABLES` within `1..=64` |
/// | `TABLES` | tables per level (L0's limit; deeper levels share the pool) | below [`COMPACTION_KMAX`] |
/// | `BLOOM_BYTES` | most bloom filter bytes per table; over `BLOCK-4` it spans blocks | `>= 1` |
/// | `CACHE` | block-cache slots; `0` disables the cache | |
///
/// The region layout in [`Config`] is checked by [`open`](Db::open)
/// ([`Error::BadConfig`]).
///
/// A shape that breaks a compile-time rule does not build. For example,
/// an arena smaller than one largest entry could never accept a maximal
/// write:
///
/// ```compile_fail
/// # struct Dev;
/// # impl horton::BlockDevice for Dev {
/// #     type Error = ();
/// #     const BLOCK: usize = 4096;
/// #     fn poll_read_block(&self, _: &mut core::task::Context<'_>, _: u64, _: &mut [u8])
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// #     fn poll_write_block(&mut self, _: &mut core::task::Context<'_>, _: u64, _: &[u8])
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// #     fn poll_flush(&mut self, _: &mut core::task::Context<'_>)
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// # }
/// horton::db_types! {
///     block: 4096,
///     key_max: 64,
///     val_max: 1024,
///     memtable_entries: 4,
///     memtable_arena: 512; // smaller than 64 + 1024
///     type Db = TooSmallArena;
/// }
/// let _db = TooSmallArena::new(Dev, horton::Config::whole_device(512));
/// ```
///
/// A block must hold the largest WAL record: a TTL put, 31 bytes plus
/// the key and value. Here 31 + 8 + 481 = 520 bytes do not fit 512:
///
/// ```compile_fail
/// # struct Dev;
/// # impl horton::BlockDevice for Dev {
/// #     type Error = ();
/// #     const BLOCK: usize = 512;
/// #     fn poll_read_block(&self, _: &mut core::task::Context<'_>, _: u64, _: &mut [u8])
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// #     fn poll_write_block(&mut self, _: &mut core::task::Context<'_>, _: u64, _: &[u8])
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// #     fn poll_flush(&mut self, _: &mut core::task::Context<'_>)
/// #         -> core::task::Poll<Result<(), ()>> { core::task::Poll::Ready(Ok(())) }
/// # }
/// horton::db_types! {
///     block: 512,
///     key_max: 8,
///     val_max: 481; // 23 + 8 + 481 = 512: a plain put fits, a TTL put does not
///     type Db = NoRoomForTtl;
/// }
/// let _db = NoRoomForTtl::new(Dev, horton::Config::whole_device(64));
/// ```
pub struct Db<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const CAP: usize,
    const ARENA: usize,
    const LEVELS: usize,
    const TABLES: usize,
    const BLOOM_BYTES: usize,
    // Block-cache slots (cache::BlockCache). 0 disables the cache.
    const CACHE: usize,
> {
    wal: WalWriter<D, BLOCK>,
    table: MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    manifest: Manifest<LEVELS, TABLES, KEY_MAX>,
    /// The table region as `LEVELS * TABLES` fixed slots, one table each
    /// (see [`SlotMap`]). Rebuilt from the manifest by `open()`.
    slots: SlotMap,
    /// Counts compaction jobs: each job takes the next value as its
    /// generation, stamped into its [`Compaction`] scratch and its lane
    /// at select time. A scratch whose stamp is not its lane's (another
    /// scratch started a job there, or the job was aborted) is stale and
    /// is reset before it can touch the device.
    job_gen: u32,
    /// The compaction jobs in flight, one per [`Lane`].
    jobs: [Job; COMPACTION_LANES],
    /// The lanes the caller steps, one bit each: `compact_step` leaves
    /// only the first, `compact_step_in` adds its own. Flush keeps the
    /// compaction reserve once for each (see `compaction_reserve`).
    lanes_driven: u8,
    /// The level that an open [`request_compaction`](Db::request_compaction)
    /// is at, or `None` when no request is open. In memory only.
    manual_level: Option<u8>,
    /// Tables at `manual_level` with an id below this mark are due: the
    /// request compacts each of them once.
    manual_mark: u32,
    /// The next table id when the request opened. At the bottom level the
    /// mark is this: the tables the request's own jobs wrote there are
    /// done already.
    manual_start: u32,
    /// Slots of due tables that the request skips: their job gave up, or
    /// no job could take them with a slot free. One bit per slot.
    manual_skip: u64,
    cfg: Config,
    next_seq: u64,
    /// WAL records a failed commit may have left on the device that the
    /// memtable does not hold (ADR-0028). They replay at the next open,
    /// so capacity checks count them, and the next write flushes the
    /// device before adding blocks of its own.
    unapplied: Unapplied,
    /// A manifest commit failed with a device error, or its future was
    /// dropped at a device wait (ADR-0088), so the copy it was
    /// writing may hold that commit, landed in full, newer than the
    /// manifest in RAM (ADR-0058). It names a table slot RAM calls free,
    /// or a WAL head RAM has not moved to. Until a commit lands, the
    /// next write of any kind first commits the manifest in RAM over it
    /// ([`settle_manifest`](Db::settle_manifest)).
    manifest_unsure: bool,
    /// WAL blocks the last commit refused with `WalFull` needed: the next
    /// flush wraps the region when fewer are left (a batch may span
    /// blocks, ADR-0029). 1 otherwise: wrap when none is left.
    wal_wanted: u64,
    /// Live snapshot watermarks (sequence numbers). A snapshot pins reads
    /// to mutations with `seq <= watermark`; while any snapshot is live,
    /// compaction must not drop a tombstone at or above the oldest
    /// watermark. Bounded: [`MAX_SNAPSHOTS`] live snapshots, then
    /// [`Error::SnapshotLimit`]. Snapshots are in-memory only — they do not
    /// survive `open()`.
    snapshots: [u64; MAX_SNAPSHOTS],
    n_snapshots: usize,
    /// True once [`Db::open`] has recovered the database. Every operation
    /// that reads or writes the device checks it and returns
    /// [`Error::NotOpen`] otherwise: before recovery the WAL append
    /// position is `wal_start`, so a write would clobber live WAL blocks.
    opened: bool,
    /// `open()` stopped with [`Error::NeedsCompaction`]: the log holds
    /// more than the memtable, and needs a table slot that only
    /// compaction can free (ADR-0085). The handle is closed, but the
    /// manifest and the slots are recovered, so `compact_step` runs.
    awaits_room: bool,
    /// Block-read buffer for point reads, and the block scratch of every
    /// `&mut self` operation (manifest commits, ingest's copy): their
    /// futures hold no block buffer of their own (F8).
    ///
    /// The buffer sits in a `RefCell` so `get` can use it through
    /// `&self`. Two `get` calls polled concurrently on one handle cannot
    /// both have it: the second returns [`Error::Busy`] rather than carry
    /// a fallback buffer in every `get` future. `&mut self` operations
    /// reach it with `get_mut`, which no read can contend with.
    get_scratch: RefCell<[u8; BLOCK]>,
    /// Decompression buffer for point reads: a data block flagged
    /// compressed inflates into here as far as the lookup needs (see
    /// [`sstable::TableReader::lookup_at`](crate::sstable::TableReader::lookup_at)).
    /// Same borrow discipline as `get_scratch`.
    decomp_scratch: RefCell<[u8; BLOCK]>,
    /// `SSTable` block cache (`CACHE` slots of `BLOCK` bytes plus one tag
    /// per slot). Served on the read path — point reads, forward and
    /// reverse scans — keyed by `(table_id, device_block_id)`. Same
    /// `RefCell` discipline as `get_scratch`: contention degrades to a
    /// silent bypass, never a panic. Count `CACHE * (BLOCK + tag)` bytes
    /// of permanent RAM against SPEC.md's RAM budget.
    cache: RefCell<BlockCache<BLOCK, CACHE>>,
}

/// WAL records a failed commit left behind (ADR-0028). A commit whose
/// future was dropped at a device wait counts as failed (ADR-0088).
///
/// A commit that fails after a block of it reached the device (a later
/// block write failed, or the flush did) is reported as failed, and its
/// records are not applied to the memtable; but the device may keep
/// them, and the next open replays every record past `wal_head`. Two
/// things keep that safe:
///
/// - **Capacity.** Recovery must fit those records in the memtable next
///   to the ones it does hold, or open must first write them to a table
///   (ADR-0085), which can need compaction. So every
///   capacity check counts `slots` and `arena` as already taken, and a
///   writer is told `TableFull` / `ArenaFull` in time; the flush that
///   follows moves `wal_head` past the records and clears the count
///   (even a flush of an empty memtable). The count is the whole failed
///   commit's, an upper bound of what landed: exact enough for an error
///   path, and it costs at most an early flush.
/// - **Order.** A crash can strand a later block of an unflushed run
///   without an earlier one, and open's scrub looks only
///   [`GROUP_BLOCKS_MAX`] blocks ahead. So the next write first flushes
///   the device (`unsynced`): an unflushed run is never longer than one
///   commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Unapplied {
    /// Memtable slots the records would take on replay.
    slots: usize,
    /// Memtable arena bytes the records would take on replay.
    arena: usize,
    /// The device has not been flushed since they were written.
    unsynced: bool,
}

impl Unapplied {
    const NONE: Self = Self {
        slots: 0,
        arena: 0,
        unsynced: false,
    };
}

/// What a commit charged up front ([`Db::begin_commit`]), to give back once
/// its fate is known.
#[derive(Debug, Clone, Copy)]
struct CommitMark {
    /// The WAL append position before the commit.
    next_block: u64,
    /// The sequence counter before the commit.
    next_seq: u64,
    /// The records failed commits had left behind before this one.
    unapplied: Unapplied,
}

/// One single-op write, for [`Db::commit_mutation`].
#[derive(Debug, Clone, Copy)]
enum Mutation<'a> {
    Put {
        key: &'a [u8],
        val: &'a [u8],
    },
    PutTtl {
        key: &'a [u8],
        val: &'a [u8],
        expire_at: u64,
    },
    Delete {
        key: &'a [u8],
    },
    RangeDelete {
        start: &'a [u8],
        end: &'a [u8],
    },
}

impl<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const CAP: usize,
    const ARENA: usize,
    const LEVELS: usize,
    const TABLES: usize,
    const BLOOM_BYTES: usize,
    const CACHE: usize,
> Db<D, BLOCK, KEY_MAX, VAL_MAX, CAP, ARENA, LEVELS, TABLES, BLOOM_BYTES, CACHE>
{
    const ASSERT_BLOCK: () = assert!(BLOCK == D::BLOCK, "BLOCK must equal D::BLOCK");
    const ASSERT_KEY: () = assert!(
        KEY_MAX >= 1 && KEY_MAX <= 0xFFFF,
        "KEY_MAX must be within 1..=0xFFFF"
    );
    const ASSERT_VAL: () = assert!(VAL_MAX <= 0xFFFF, "VAL_MAX must fit in u16");
    const ASSERT_ARENA: () = assert!(
        ARENA >= KEY_MAX + VAL_MAX,
        "ARENA must hold one largest entry (KEY_MAX + VAL_MAX bytes), or a maximal \
         write fails with ArenaFull even into an empty memtable"
    );
    // The largest WAL record is a TTL put: the record overhead, an
    // 8-byte expiry, the key and the value.
    const ASSERT_REC: () = assert!(
        BLOCK >= WAL_RECORD_OVERHEAD + 8 + KEY_MAX + VAL_MAX,
        "BLOCK must fit the largest WAL record (a TTL put: 31 + KEY_MAX + VAL_MAX bytes)"
    );
    const ASSERT_BLOOM: () = assert!(
        BLOOM_BYTES >= 1 && (BLOOM_BYTES + 4 <= BLOCK || BLOCK >= 68),
        "BLOOM_BYTES must be at least 1, and a block must hold a filter under 64 bytes \
         whole or at least one 64-byte bucket of a longer one"
    );
    const ASSERT_SLOTS: () = assert!(
        LEVELS >= 1 && TABLES >= 1 && LEVELS * TABLES <= MAX_SLOTS,
        "LEVELS * TABLES (one table slot per manifest entry) must be within 1..=64"
    );
    const ASSERT_JOB: () = assert!(
        TABLES < COMPACTION_KMAX,
        "TABLES must be below COMPACTION_KMAX: an L0 job reads every L0 table \
         through its own cursor, plus one cursor for the level below"
    );
    const ASSERT_RDEL: () = assert!(
        12 + 2 * KEY_MAX + 6 <= BLOCK,
        "BLOCK must fit one maximal range tombstone (12 + 2 * KEY_MAX bytes) plus its trailer"
    );
    const ASSERT_INDEX: () = assert!(
        sstable::index_holds::<BLOCK>(
            crate::compact::Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::key_run_blocks(
                MAX_SNAPSHOTS
            ),
            KEY_MAX
        ),
        "A table's one index block (an entry of 18 + KEY_MAX bytes per data block, \
         plus its trailer) must hold one key's run of versions under MAX_SNAPSHOTS \
         snapshots: compaction never splits a key, so a longer run could never fit"
    );
    // `&&` short-circuits in const evaluation: `max_blocks` (which divides
    // by the body bytes per block) is only evaluated when a block has any.
    const ASSERT_MANIFEST: () = assert!(
        BLOCK > crate::manifest::BLOCK_FRAME
            && Manifest::<LEVELS, TABLES, KEY_MAX>::max_blocks::<BLOCK>() <= 0xFFFF,
        "BLOCK must exceed the 28-byte manifest block frame, and one manifest copy \
         (Manifest::max_blocks) must span at most 65535 blocks"
    );

    /// Table slots: one per manifest table ref.
    const SLOTS: usize = LEVELS * TABLES;

    /// Smallest usable slot. A full memtable's table must fit one, or the
    /// write path could wedge on a flush that never fits; and so must
    /// compaction's floor ([`Self::COMPACT_FLOOR_BLOCKS`]), or the flush
    /// would fit and the job that `NeedsCompaction` asks for never could
    /// (issue #107, ADR-0068).
    const MIN_SLOT_BLOCKS: u64 = {
        let flush = sstable::max_flush_blocks::<BLOCK>(CAP, ARENA, KEY_MAX, VAL_MAX, BLOOM_BYTES);
        if flush > Self::COMPACT_FLOOR_BLOCKS {
            flush
        } else {
            Self::COMPACT_FLOOR_BLOCKS
        }
    };

    /// The fewest blocks a compaction output can be planned in: its bloom
    /// at full length (an output's entry count is not known until it
    /// ends), index and footer, one key's worst case with no snapshot held
    /// (`key_run_blocks(0)`), and one block of range tombstones reaching
    /// into it. `compact_start` refuses a slot below this with
    /// `TableTooLarge`, so a smaller slot wedges the first job that holds a
    /// range tombstone (ADR-0068).
    const COMPACT_FLOOR_BLOCKS: u64 = sstable::BloomShape::full(BLOOM_BYTES, BLOCK).blocks as u64
        + 2
        + crate::compact::Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::key_run_blocks(0)
        + 1;

    /// The smallest device, in blocks, that [`Config::whole_device`]
    /// accepts for this shape with the default manifest pair. A manifest
    /// ring of `n` copies needs `n - 2` more
    /// [`Manifest::max_blocks`](crate::Manifest::max_blocks) blocks.
    ///
    /// Most of it is table space: `levels × tables_per_level` slots, each
    /// large enough for a full memtable's table and for one compaction
    /// output holding a range tombstone. A smaller memtable
    /// (`memtable_arena`), larger blocks or fewer tables lower it.
    pub const MIN_DEVICE_BLOCKS: u64 = Self::device_blocks_for_slot(Self::MIN_SLOT_BLOCKS);

    /// The largest device, in blocks, whose [`Config::whole_device`]
    /// layout still gives a table of point data more room, for any key:
    /// [`useful_device_blocks`](Db::useful_device_blocks) at one-byte
    /// keys. With the default manifest pair; a ring of `n` copies adds
    /// `n - 2` [`Manifest::max_blocks`](crate::Manifest::max_blocks)
    /// blocks.
    ///
    /// A table has one index block, which names each data block by its
    /// first key, so the block size and the key length bound a table
    /// whatever its slot. Past this size the slots grow, but no table of
    /// puts and deletes fills more of one; only a table's range-tombstone
    /// section and the WAL use the rest. A store that returns
    /// [`Error::RegionFull`] here needs fewer live keys (delete, expire,
    /// archive), more tables (`tables_per_level`, `levels`), or larger
    /// blocks, not a bigger device (issue #109, ADR-0064).
    pub const MAX_USEFUL_DEVICE_BLOCKS: u64 = Self::useful_device_blocks(1);

    /// The largest device, in blocks, whose [`Config::whole_device`]
    /// layout still gives a table of point data more room when every key
    /// is at least `min_key_len` bytes long. Past it, a bigger device
    /// does not delay [`Error::RegionFull`] for such keys; see
    /// [`MAX_USEFUL_DEVICE_BLOCKS`](Db::MAX_USEFUL_DEVICE_BLOCKS).
    ///
    /// Never below [`MIN_DEVICE_BLOCKS`](Db::MIN_DEVICE_BLOCKS): when a
    /// full memtable's table already needs a larger slot than the index
    /// can fill, the two are equal. Longer keys give a smaller ceiling,
    /// because each index entry is `18 + key` bytes.
    #[must_use]
    pub const fn useful_device_blocks(min_key_len: usize) -> u64 {
        Self::device_blocks_for_slot(Self::useful_slot_blocks(min_key_len))
    }

    /// The slot past which no table of point data with keys of at least
    /// `min_key_len` bytes grows: its index's most data blocks, the
    /// split margin a compaction output keeps beside them, a full bloom
    /// filter, the index and the footer (what `compact_begin` budgets);
    /// at least a full memtable's flush.
    const fn useful_slot_blocks(min_key_len: usize) -> u64 {
        let key = if min_key_len == 0 {
            1
        } else if min_key_len > KEY_MAX {
            KEY_MAX
        } else {
            min_key_len
        };
        // A compaction output ends before its index outgrows the room
        // (`Compaction::should_split`), and a flush is admitted only while
        // its blocks fit one index (ADR-0047): with no margin reserved,
        // this is the most data blocks any table names.
        let data = sstable::index_output_floor::<BLOCK>(key, KEY_MAX, 0);
        let margin =
            crate::compact::Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::key_run_blocks(
                MAX_SNAPSHOTS,
            );
        let bloom = sstable::BloomShape::full(BLOOM_BYTES, BLOCK).blocks as u64;
        let slot = data
            .saturating_add(margin)
            .saturating_add(bloom)
            .saturating_add(2);
        if slot > Self::MIN_SLOT_BLOCKS {
            slot
        } else {
            Self::MIN_SLOT_BLOCKS
        }
    }

    /// The smallest device whose [`Config::whole_device`] layout, with
    /// the default manifest pair, gives every table slot `slot` blocks.
    const fn device_blocks_for_slot(slot: u64) -> u64 {
        let need = (Self::SLOTS as u64).saturating_mul(slot);
        // `space - wal_share(space)` never decreases as `space` grows, and
        // reaches `need` by `2 * need + 2`: the least such `space`, by
        // bisection.
        let (mut lo, mut hi) = (need, need.saturating_mul(2).saturating_add(2));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if mid.saturating_sub(Self::wal_share(mid)) < need {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (2 * Manifest::<LEVELS, TABLES, KEY_MAX>::max_blocks::<BLOCK>()).saturating_add(lo)
    }

    /// WAL blocks a [`Config::whole_device`] layout sets aside out of the
    /// `space` left after the manifest: an eighth, and at least two.
    const fn wal_share(space: u64) -> u64 {
        if space / 8 > 2 { space / 8 } else { 2 }
    }

    /// Resolves a [`Config::whole_device`] layout for this shape; a
    /// hand-placed [`Config`] is returned unchanged. A device too small
    /// for the shape resolves to regions that [`Db::open`] refuses.
    const fn resolve_layout(c: Config) -> Config {
        if c.device_blocks == 0 {
            return c;
        }
        let total = c.device_blocks;
        let stride = Manifest::<LEVELS, TABLES, KEY_MAX>::max_blocks::<BLOCK>();
        let copies = if c.manifest_ring == 0 {
            2
        } else {
            c.manifest_ring as u64
        };
        let manifest_end = stride.saturating_mul(copies);
        let space = total.saturating_sub(manifest_end);
        let slot = space.saturating_sub(Self::wal_share(space)) / Self::SLOTS as u64;
        let tbl_start = total - slot * Self::SLOTS as u64;
        Config {
            wal_start: manifest_end,
            wal_end: tbl_start,
            tbl_start,
            tbl_end: total,
            manifest_a: 0,
            manifest_b: if c.manifest_ring == 0 { stride } else { 0 },
            manifest_ring: c.manifest_ring,
            device_blocks: total,
            node_id: c.node_id,
            compression_from_level: c.compression_from_level,
        }
    }

    /// Creates a closed database handle over `device`. A
    /// [`Config::whole_device`] layout is resolved here; see
    /// [`config`](Db::config).
    #[must_use]
    pub const fn new(device: D, config: Config) -> Self {
        // Associated consts are lazy: referencing them here forces the
        // parameter checks to be evaluated for every instantiation.
        let () = Self::ASSERT_BLOCK;
        let () = Self::ASSERT_KEY;
        let () = Self::ASSERT_VAL;
        let () = Self::ASSERT_ARENA;
        let () = Self::ASSERT_REC;
        let () = Self::ASSERT_BLOOM;
        let () = Self::ASSERT_SLOTS;
        let () = Self::ASSERT_JOB;
        let () = Self::ASSERT_RDEL;
        let () = Self::ASSERT_MANIFEST;
        let () = Self::ASSERT_INDEX;
        let config = Self::resolve_layout(config);
        Self {
            wal: WalWriter::new(device, config.wal_start, config.wal_end),
            table: MemTable::new(),
            manifest: Manifest::new(),
            slots: SlotMap::new(),
            job_gen: 0,
            jobs: [Job::IDLE; COMPACTION_LANES],
            lanes_driven: 1,
            manual_level: None,
            manual_mark: 0,
            manual_start: 0,
            manual_skip: 0,
            cfg: config,
            next_seq: 0,
            unapplied: Unapplied::NONE,
            manifest_unsure: false,
            wal_wanted: 1,
            snapshots: [0u64; MAX_SNAPSHOTS],
            n_snapshots: 0,
            opened: false,
            awaits_room: false,
            get_scratch: RefCell::new([0u8; BLOCK]),
            decomp_scratch: RefCell::new([0u8; BLOCK]),
            cache: RefCell::new(BlockCache::new()),
        }
    }

    /// Whether [`open`](Db::open) has completed successfully on this handle.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        self.opened
    }

    /// `Err(NotOpen)` unless [`open`](Db::open) has succeeded.
    pub(crate) const fn ensure_open(&self) -> Result<(), Error<D::Error>> {
        if self.opened {
            Ok(())
        } else {
            Err(Error::NotOpen)
        }
    }

    /// Picks the slot for a flushed or ingested table of `blocks` blocks.
    /// Nothing is reserved: the caller holds `&mut self` from here to its
    /// manifest commit and then [`claim`](SlotMap::claim)s the slot, so no
    /// other operation can take it in between, and a future dropped
    /// mid-write leaks nothing. Compaction keeps [`COMPACTION_RESERVE`]
    /// slots of headroom — free, or already reserved by the running job —
    /// that flush and ingest never take; and as much again for a second
    /// lane, in a region with room for one (see `jobs_reserved`).
    ///
    /// # Errors
    ///
    /// [`Error::TableTooLarge`] when the table is larger than a slot;
    /// [`Error::NeedsCompaction`] when no slot is free beyond the reserve
    /// but compaction has work that frees slots (a pending or in-flight
    /// job); [`Error::RegionFull`] when it has none.
    ///
    /// [`COMPACTION_RESERVE`]: Self::COMPACTION_RESERVE
    fn free_slot_for(&self, blocks: u64) -> Result<u32, Error<D::Error>> {
        if blocks > self.slots.slot_blocks() {
            return Err(Error::TableTooLarge);
        }
        let headroom = self.slots.free_slots() + self.slots.reserved_slots();
        let slot = if headroom > self.compaction_reserve() {
            self.slots.find_free()
        } else {
            None
        };
        slot.ok_or_else(|| self.no_room())
    }

    /// The error for "no room for another table": [`Error::NeedsCompaction`]
    /// while compaction has work that frees room, else
    /// [`Error::RegionFull`]. Callers that retry after compacting therefore
    /// never spin: `NeedsCompaction` implies
    /// [`compaction_pending`](Self::compaction_pending).
    fn no_room(&self) -> Error<D::Error> {
        if self.compaction_pending() {
            Error::NeedsCompaction
        } else {
            Error::RegionFull
        }
    }

    /// Abandons the in-flight compaction job, if any: its reserved output
    /// slot returns to the free set and its scratch goes stale (reset on
    /// its next `compact_step`). What the job already committed stays — a
    /// consistent tree whose inputs were retired or narrowed past each
    /// committed output — and a later select merges on from there.
    const fn abort_job(&mut self) {
        let mut lane = 0;
        while lane < COMPACTION_LANES {
            self.abort_lane(lane);
            lane += 1;
        }
    }

    /// Abandons the job in `lane`, if any: its reserved output slot
    /// returns to the free set and its scratch goes stale. The other
    /// lane's job is untouched.
    const fn abort_lane(&mut self, lane: usize) {
        let job = &mut self.jobs[lane];
        if job.active {
            if job.reserved != Job::NO_SLOT {
                self.slots.release(job.reserved as u32);
            }
            *job = Job::IDLE;
        }
    }

    /// Abandons every job in flight, as [`abort_job`](Self::abort_job)
    /// does, but leaves each job's hold on its slots until its lane's next
    /// step. For the calls a host may make while a scratch is lent to
    /// [`merge_detached`](crate::Compaction::merge_detached): that merge
    /// goes on reading the job's inputs and writing its output slot, and
    /// the `Db` cannot tell it to stop, so neither may be given to another
    /// table (issue #133, ADR-0069).
    ///
    /// The job takes a new generation, which no scratch carries: the
    /// lane's next step finds its scratch stale, resets it, ends the job
    /// and selects afresh, so the job can commit nothing more.
    fn disown_jobs(&mut self) {
        for job in self.jobs.iter_mut().filter(|j| j.active) {
            self.job_gen = self.job_gen.wrapping_add(1);
            job.generation = self.job_gen;
        }
    }

    /// Whether any lane has a job in flight.
    const fn job_active(&self) -> bool {
        let mut lane = 0;
        while lane < COMPACTION_LANES {
            if self.jobs[lane].active {
                return true;
            }
            lane += 1;
        }
        false
    }

    /// Slots of every table an in-flight job reads, one bit per slot.
    const fn job_inputs(&self) -> u64 {
        let mut inputs = 0;
        let mut lane = 0;
        while lane < COMPACTION_LANES {
            if self.jobs[lane].active {
                inputs |= self.jobs[lane].inputs | self.jobs[lane].foreign;
            }
            lane += 1;
        }
        inputs
    }

    /// Slots of headroom compaction keeps for itself — free, or already
    /// reserved by the running job — which flush and ingest never take:
    /// the output slot a job writes into, plus one slot of room for the
    /// sources' data, which drains into outputs before the sources retire.
    /// Jobs are admitted against the actual free slots (see
    /// `compact_select`), shrinking an L0 job to its oldest tables when
    /// slots are short. A single-level tree never compacts.
    const COMPACTION_RESERVE: u32 = if LEVELS >= 2 { 2 } else { 0 };

    /// The headroom compaction keeps right now: the reserve, once for
    /// each job it should have room for (`jobs_reserved`). Compaction is
    /// under pressure at this mark (`under_pressure`), and flush stops
    /// at it (`free_slot_for`).
    fn compaction_reserve(&self) -> u32 {
        Self::COMPACTION_RESERVE * self.jobs_reserved()
    }

    /// How many jobs the reserve is kept for.
    ///
    /// A caller that steps one job at a time (`compact_step`) has one
    /// job's reserve, as ever. A caller that steps both lanes
    /// ([`compact_step_in`](Db::compact_step_in)) has a reserve for
    /// each: a second job is admitted only into what the first leaves,
    /// and if flush filled the region down to one job's reserve the
    /// second lane would find a job to take only while the region had
    /// slots to spare, which is when it matters least.
    ///
    /// That holds while the region has room for a second job to be of
    /// use: above its bottom level, both reserves, two tables in level
    /// 0 (a batch worth a job of its own) and one slot more for what
    /// that job leaves. In a region fuller than that the
    /// second reserve would be most of what flush has to batch in, and
    /// the reserve is kept for one job more than is in flight: one
    /// job's worth while compaction is idle, so flush can fill level 0,
    /// and a second lane's once a job is running.
    ///
    /// A second lane costs no capacity. A region flush cannot write to
    /// and compaction has no work in (the caller's
    /// [`Error::RegionFull`]) has no table above the bottom: pressure
    /// pushes down any one (issue #93). With the reserve unspent that
    /// is four slots above the bottom at most, a region without room
    /// for the second reserve, and with no job in flight the reserve is
    /// one job's.
    fn jobs_reserved(&self) -> u32 {
        let lanes = self.lanes_driven.count_ones();
        if lanes < 2 {
            return 1;
        }
        // At most 64 slots.
        let bottom = self.manifest.level(LEVELS - 1).map_or(0, <[_]>::len);
        let bottom = u32::try_from(bottom).unwrap_or(u32::MAX);
        let above = self.slots.slots().saturating_sub(bottom);
        if above >= 2 * Self::COMPACTION_RESERVE + 3 {
            return lanes;
        }
        let mut jobs = 0u32;
        let mut lane = 0;
        while lane < COMPACTION_LANES {
            if self.jobs[lane].active {
                jobs += 1;
            }
            lane += 1;
        }
        if jobs + 1 < lanes { jobs + 1 } else { lanes }
    }

    /// Commits the manifest as `edit` leaves it, through
    /// [`Manifest::commit_edit`]. A device error leaves the manifest in
    /// RAM as it was, but the copy being written may hold the commit
    /// anyway (a write that reports an error may still reach the medium,
    /// ADR-0029), so the next write settles it first
    /// ([`settle_manifest`](Db::settle_manifest)).
    pub(crate) async fn commit_manifest(
        &mut self,
        edit: &ManifestEdit<KEY_MAX>,
    ) -> Result<(), Error<D::Error>> {
        let layout = self.manifest_layout();
        // Unsure from the first wait on: the caller may drop this future
        // at any of them, and nothing below runs then (ADR-0088).
        let before = core::mem::replace(&mut self.manifest_unsure, true);
        let r = self
            .manifest
            .commit_edit(
                edit,
                self.wal.device_mut(),
                self.get_scratch.get_mut(),
                layout,
            )
            .await;
        match r {
            Ok(()) => self.manifest_unsure = false,
            Err(Error::Device(_)) => {}
            // Refused before any I/O.
            Err(_) => self.manifest_unsure = before,
        }
        r
    }

    /// After a manifest commit failed with a device error, commits the
    /// manifest in RAM, unchanged, to the copy that commit was writing
    /// ([`Manifest::recommit_after_failure`]), so recovery can no longer
    /// pick a manifest that names a slot this `Db` is about to write
    /// (ADR-0058). Every call that writes to the device runs it first.
    /// A no-op otherwise.
    pub(crate) async fn settle_manifest(&mut self) -> Result<(), Error<D::Error>> {
        if self.manifest_unsure {
            let layout = self.manifest_layout();
            self.manifest
                .recommit_after_failure(self.wal.device_mut(), self.get_scratch.get_mut(), layout)
                .await?;
            self.manifest_unsure = false;
        }
        Ok(())
    }

    /// Where the manifest's copies live, and the digest they carry.
    fn manifest_layout(&self) -> ManifestLayout {
        let layout = if self.cfg.manifest_ring == 0 {
            ManifestLayout::pair(self.cfg.manifest_a, self.cfg.manifest_b)
        } else {
            ManifestLayout::ring(self.cfg.manifest_a, self.cfg.manifest_ring)
        };
        layout.with_digest(self.layout_digest(&layout))
    }

    /// CRC-32 over everything that decides where the data is and how the
    /// manifest names it: the block size, `KEY_MAX`, `LEVELS`, `TABLES`,
    /// the manifest copies and the region bounds. Every manifest commit
    /// stores it, so [`open`](Db::open) can refuse a store written under
    /// another layout (ADR-0086). The memtable sizes, `VAL_MAX`, the bloom
    /// filter, the cache, the node id and the compression level are not
    /// part of it: they may change between opens.
    fn layout_digest(&self, manifest: &ManifestLayout) -> u32 {
        let c = &self.cfg;
        let stride = Manifest::<LEVELS, TABLES, KEY_MAX>::max_blocks::<BLOCK>();
        // `usize` is at most 64 bits: the widenings are exact.
        let fields: [u64; 11] = [
            BLOCK as u64,
            KEY_MAX as u64,
            LEVELS as u64,
            TABLES as u64,
            u64::from(manifest.copies()),
            manifest.copy_start(0, stride),
            manifest.copy_start(1, stride),
            c.wal_start,
            c.wal_end,
            c.tbl_start,
            c.tbl_end,
        ];
        crate::crc::crc32(fields.map(u64::to_le_bytes).as_flattened())
    }

    /// Refuses a configuration whose regions are empty or overlap: the
    /// WAL, the table region, and every manifest copy
    /// (`Manifest::max_blocks` blocks each) must be pairwise disjoint.
    fn check_regions(&self) -> Result<(), Error<D::Error>> {
        let c = &self.cfg;
        let stride = Manifest::<LEVELS, TABLES, KEY_MAX>::max_blocks::<BLOCK>();
        let layout = self.manifest_layout();
        let disjoint = |a: (u64, u64), b: (u64, u64)| a.1 <= b.0 || b.1 <= a.0;
        let wal = (c.wal_start, c.wal_end);
        let tbl = (c.tbl_start, c.tbl_end);
        if wal.0 >= wal.1 || tbl.0 >= tbl.1 || !disjoint(wal, tbl) {
            return Err(Error::BadConfig);
        }
        // No node may have the id that marks a mixed table (ADR-0092).
        if c.node_id == MIXED_NODE {
            return Err(Error::BadConfig);
        }
        for k in 0..layout.copies() {
            let start = layout.copy_start(k, stride);
            let copy = (start, start.checked_add(stride).ok_or(Error::BadConfig)?);
            if !disjoint(copy, wal) || !disjoint(copy, tbl) {
                return Err(Error::BadConfig);
            }
            for j in 0..k {
                let other = layout.copy_start(j, stride);
                if !disjoint(copy, (other, other + stride)) {
                    return Err(Error::BadConfig);
                }
            }
        }
        Ok(())
    }

    /// The slot of live table `t` (`None` only for a ref the slot map
    /// never accepted, which `open()` rules out).
    fn slot_of(&self, t: &TableRef<KEY_MAX>) -> Option<u32> {
        self.slots.slot_of(t.first_block, u64::from(t.block_count))
    }

    /// Consumes the handle and returns the underlying device.
    #[must_use]
    pub fn into_device(self) -> D {
        self.wal.into_device()
    }

    /// Highest sequence number issued so far. The next mutation (via any
    /// write path) receives `next_seq() + 1`. The multiwriter drainer
    /// seeds its durable-seqnum tracking from this at construction.
    #[must_use]
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Takes a snapshot: registers the current sequence watermark and
    /// returns it. Reads pinned to the watermark (`get_at`, `Scan::seek`
    /// with `max_seq`) see exactly the mutations with `seq <= watermark`,
    /// however much is written afterwards. While the snapshot is live,
    /// compaction retains any tombstone a read at the watermark could
    /// observe. Release with [`release_snapshot`](Db::release_snapshot);
    /// snapshots are in-memory only and do not survive `open()`.
    ///
    /// # Errors
    ///
    /// [`Error::SnapshotLimit`] when eight snapshots (the fixed limit) are
    /// already live.
    pub const fn snapshot(&mut self) -> Result<u64, Error<D::Error>> {
        if !self.opened {
            return Err(Error::NotOpen);
        }
        if self.n_snapshots >= MAX_SNAPSHOTS {
            return Err(Error::SnapshotLimit);
        }
        let snap = self.next_seq;
        self.snapshots[self.n_snapshots] = snap;
        self.n_snapshots += 1;
        Ok(snap)
    }

    /// Releases a snapshot taken by [`snapshot`](Db::snapshot), freeing its
    /// slot so compaction may drop tombstones again. Releasing an unknown
    /// watermark is a no-op.
    pub const fn release_snapshot(&mut self, snap: u64) {
        let mut i = 0;
        while i < self.n_snapshots {
            if self.snapshots[i] == snap {
                self.n_snapshots -= 1;
                self.snapshots[i] = self.snapshots[self.n_snapshots];
                return;
            }
            i += 1;
        }
    }

    /// Oldest live snapshot watermark, or `u64::MAX` when none is live.
    /// Compaction captures this at select time as the tombstone-drop floor.
    pub(crate) const fn oldest_snapshot_seq(&self) -> u64 {
        let mut min = u64::MAX;
        let mut i = 0;
        while i < self.n_snapshots {
            if self.snapshots[i] < min {
                min = self.snapshots[i];
            }
            i += 1;
        }
        min
    }

    /// The device, for the scan iterator's block reads — and for the
    /// archive upload loop, which streams a sealed table's blocks through
    /// it ([`Db::archive_plan`]).
    #[must_use]
    pub const fn device(&self) -> &D {
        self.wal.device()
    }

    /// The memtable, for the scan iterator's memtable cursor.
    pub(crate) const fn memtable(&self) -> &MemTable<CAP, ARENA, KEY_MAX, VAL_MAX> {
        &self.table
    }

    /// The manifest, for the scan iterator's table cursors.
    pub(crate) const fn manifest_ref(&self) -> &Manifest<LEVELS, TABLES, KEY_MAX> {
        &self.manifest
    }

    /// The block cache, for the scan iterators' block reads. Scans borrow
    /// it through the same [`CachePort`] view the point-read path uses.
    pub(crate) const fn cache_port(&self) -> &dyn CachePort<BLOCK> {
        &self.cache
    }

    /// The layout in use: the [`Config`] given to [`new`](Db::new), with a
    /// [`Config::whole_device`] layout resolved to block ranges.
    #[must_use]
    pub const fn config(&self) -> Config {
        self.cfg
    }

    /// Table-region occupancy: how many table slots are used, reserved by
    /// an in-flight compaction job, or free. Zeroed before
    /// [`open`](Db::open).
    #[must_use]
    pub const fn slot_stats(&self) -> SlotStats {
        SlotStats {
            slots: self.slots.slots(),
            slot_blocks: self.slots.slot_blocks(),
            used: self.slots.used_slots(),
            reserved: self.slots.reserved_slots(),
            free: self.slots.free_slots(),
        }
    }

    /// Test-visible block-cache counters: hits, misses, occupancy. Lets
    /// callers prove the cache is earning its RAM instead of trusting us.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }

    /// Opens the database: recovers the manifest, rebuilds the table-slot
    /// map from it, replays the WAL from the manifest's `wal_head` into a
    /// fresh memtable, and resumes the sequence counter and the WAL append
    /// position. Idempotent.
    ///
    /// A device that holds no manifest yet is searched for one of another
    /// layout (its manifest copies and WAL region are read once) and gets
    /// its first one here (one block written and a device flush), so that the layout is on record
    /// before the first write is acknowledged (ADR-0086).
    ///
    /// The table region is laid out as `LEVELS * TABLES` equal slots (see
    /// [`SlotMap`]); a slot is used exactly when a manifest table lives in
    /// it. Blocks left behind by a torn flush or an abandoned compaction
    /// need no sweep: they sit in a slot no table references, which is
    /// simply free. Any in-flight compaction job is forgotten (its scratch
    /// resets on its next step).
    ///
    /// The memtable may be smaller than the one the log was written under
    /// (a firmware update that lowers `memtable_entries` or
    /// `memtable_arena`). A log that outgrows it goes into one level-0
    /// table instead, the one a `flush()` before the update would have
    /// written, and the memtable starts empty (ADR-0085). The log is read
    /// once more for each memtable's worth of records in it. A crash
    /// before the manifest commit leaves the log as it was.
    ///
    /// # Errors
    ///
    /// [`Error::NeedsCompaction`] when the log outgrows the memtable and
    /// its table has no room until tables merge. The handle stays closed,
    /// but [`compact_step`](Db::compact_step) runs: step it until
    /// [`Progress::Done`](crate::Progress::Done), then open again.
    /// [`Error::RegionFull`] when compaction cannot make that room
    /// either, or [`Error::ArenaFull`] when one range deletion is larger
    /// than the whole arena: nothing was written, and a build with the
    /// former memtable still opens the store.
    /// [`Error::ValueTooLarge`] when the log holds a value longer than
    /// this build's `VAL_MAX`: the data is intact, and a build with the
    /// former limit reads it.
    /// [`Error::BadConfig`] when the regions overlap or are empty, or the
    /// table region is too small for the slot layout (each slot must hold
    /// a full memtable's table),
    /// [`Error::LayoutChanged`] when the store was written under another
    /// layout (nothing is written: reopen it with the old settings),
    /// [`Error::CorruptManifest`] (also when a live table does not sit
    /// wholly inside its own slot), [`Error::CorruptWal`], or
    /// [`Error::Device`].
    pub async fn open(&mut self) -> Result<OpenReport, Error<D::Error>> {
        // A failed or interrupted open leaves the handle closed.
        self.opened = false;
        self.awaits_room = false;
        self.table.clear();
        self.jobs = [Job::IDLE; COMPACTION_LANES];
        self.lanes_driven = 1;
        self.job_gen = self.job_gen.wrapping_add(1);
        self.manual_level = None;
        self.check_regions()?;
        let mut slots = SlotMap::layout(
            self.cfg.tbl_start,
            self.cfg.tbl_end,
            Self::SLOTS,
            Self::MIN_SLOT_BLOCKS,
        )
        .ok_or(Error::BadConfig)?;
        // Recovery reads through the read scratch: nothing else can use
        // it during a `&mut self` call (ADR-0054).
        let layout = self.manifest_layout();
        // The manifest goes straight into the `Db`: held across an await,
        // it would grow the future by its size.
        let recovered =
            match Manifest::recover_from(self.wal.device_mut(), self.get_scratch.get_mut(), layout)
                .await
            {
                Ok((manifest, fresh)) => {
                    self.manifest = manifest;
                    Some(fresh)
                }
                Err(Error::CorruptManifest) => None,
                Err(e) => return Err(e),
            };
        // No manifest of this layout: before the store is taken for empty
        // or damaged, look for one of another.
        if recovered != Some(false)
            && Manifest::<LEVELS, TABLES, KEY_MAX>::finds_other_layout(
                self.wal.device(),
                self.get_scratch.get_mut(),
                layout,
                self.cfg.wal_start..self.cfg.wal_end,
            )
            .await?
        {
            return Err(Error::LayoutChanged);
        }
        let fresh = recovered.ok_or(Error::CorruptManifest)?;
        if fresh {
            // Nothing was ever committed: the whole WAL region is live.
            self.manifest.set_wal_head(self.cfg.wal_start);
            self.manifest
                .begin_at_copy_0(self.wal.device(), self.get_scratch.get_mut(), layout)
                .await?;
        }
        let recovered_seq = self.manifest.seq();
        // Rebuild the used set: every live table must sit wholly inside its
        // own slot. A table straddling a slot boundary, or two tables in
        // one slot, cannot have been written under this layout — the
        // manifest or the configuration is wrong, and guessing would hand
        // out live blocks. Next-fit resumes past the newest table, so
        // allocation keeps rotating across reboots.
        let mut newest: Option<(u32, u32)> = None;
        for t in self.manifest.tables() {
            let slot = slots
                .slot_of(t.first_block, u64::from(t.block_count))
                .ok_or(Error::CorruptManifest)?;
            if !slots.mark_used(slot) {
                return Err(Error::CorruptManifest);
            }
            if newest.is_none_or(|(id, _)| t.id > id) {
                newest = Some((t.id, slot));
            }
        }
        if let Some((_, slot)) = newest {
            slots.set_hint_after(slot);
        }
        self.slots = slots;
        // The persisted flush floor skips stale pre-wrap WAL records (see
        // `WalWriter::recover_from`). It must be the persisted value, not
        // one derived from live tables: compaction and archival can remove
        // the tables holding the newest sequences, and a derived floor
        // would then fall below stale records and replay them.
        let mut log = LogLoad::new(&mut self.table);
        let state: RecoverState = self
            .wal
            .replay(
                &mut log,
                self.manifest.wal_head(),
                self.manifest.flushed_seq(),
            )
            .await?;
        let overflow = log.overflow();
        // A group commit writes several blocks before its flush, and a
        // crash can leave records of it past where recovery stopped. Zero
        // the blocks after the stop that hold records newer than what was
        // recovered, so the next recovery cannot read them once the gap
        // is filled; and number new writes above every record left there,
        // so bytes a torn rewrite leaves behind always read as older than
        // what was written over them (ADR-0028). The unflushed blocks lie
        // within `GROUP_BLOCKS_MAX` of where recovery stopped reading,
        // which is past where writing resumes when a group that spanned
        // blocks broke off: scrub from the one to beyond the other
        // (ADR-0029).
        let newest = state.max_seq.max(self.manifest.flushed_seq());
        let stop = self.manifest.wal_head().saturating_add(state.blocks_read);
        let until = stop.saturating_add(GROUP_BLOCKS_MAX as u64);
        let (_, left_behind) = self.wal.scrub_stranded(newest, stop, until).await?;
        // Resume above every sequence ever issued: the WAL's newest record,
        // the persisted high-water mark, and any live table (an ingested
        // table can carry sequences from another history).
        self.next_seq = state
            .max_seq
            .max(self.manifest.seq_high())
            .max(self.manifest.max_seq())
            .max(left_behind);
        // What an earlier failed or dropped commit left was replayed just
        // now, or never landed: the memtable's own count covers it.
        self.unapplied.slots = 0;
        self.unapplied.arena = 0;
        if let Some(log) = overflow {
            // A build with a larger memtable wrote this log.
            self.flush_log(&log, &state).await?;
        }
        if fresh && self.manifest.seq() == recovered_seq {
            // Nothing above committed it. Last, so that a crash before it
            // finds the log as it was. A torn one leaves no other copy,
            // which is a fresh device still.
            self.manifest
                .commit_to(self.wal.device_mut(), self.get_scratch.get_mut(), layout)
                .await?;
        }
        self.opened = true;
        Ok(OpenReport {
            recovered_records: state.records,
            max_seq: self.next_seq,
            l0_tables: self.manifest.l0().len(),
        })
    }

    /// The most WAL blocks one atomic batch may span: [`GROUP_BLOCKS_MAX`],
    /// or the whole WAL region when that is smaller (a batch larger than
    /// the region is `BatchTooLarge`, not a `WalFull` no flush answers).
    fn span_blocks_max(&self) -> usize {
        let region = self.cfg.wal_end.saturating_sub(self.cfg.wal_start);
        usize::try_from(region).map_or(GROUP_BLOCKS_MAX, |r| r.min(GROUP_BLOCKS_MAX))
    }

    /// Checks that a batch of `ops` can commit, before any I/O, and
    /// returns the memtable arena bytes it takes: each record fits a
    /// block; the batch, one atomic group from a fresh block that may span
    /// blocks (ADR-0029), fits [`GROUP_BLOCKS_MAX`] blocks and an empty
    /// memtable (`BatchTooLarge`), the memtable as it is (`TableFull` /
    /// `ArenaFull`), and the WAL blocks left (`WalFull`).
    fn plan_write(
        &mut self,
        ops: &[crate::batch::BatchOp<KEY_MAX, VAL_MAX>],
    ) -> Result<usize, Error<D::Error>> {
        let n = ops.len();
        // Total capacity for the whole batch, up front: sizes were
        // validated when the batch was built.
        let mut need_arena = 0usize;
        let mut need_wal = 0usize;
        // A TTL record carries its 8-byte expiry after the value.
        let record = |op: &crate::batch::BatchOp<KEY_MAX, VAL_MAX>| {
            WAL_RECORD_OVERHEAD
                + op.key().len()
                + op.val().len()
                + if op.kind() == Op::PutTtl { 8 } else { 0 }
        };
        for op in ops {
            need_arena = need_arena
                .checked_add(op.key().len() + op.val().len())
                .ok_or(Error::ArenaFull)?;
            if record(op) > BLOCK {
                return Err(Error::BatchTooLarge {
                    bytes: record(op),
                    max: BLOCK,
                });
            }
            need_wal = need_wal.saturating_add(record(op));
        }
        // Where its records land, as the writer places them.
        let mut place = group::Placement::<BLOCK> {
            sealed: 0,
            filling: 0,
        };
        place.unit(need_wal, ops.iter().map(record));
        let most = self.span_blocks_max();
        if place.blocks() > most {
            return Err(Error::BatchTooLarge {
                bytes: need_wal,
                max: most.saturating_mul(BLOCK),
            });
        }
        // A batch even an empty memtable cannot hold: a flush would not
        // help, so it is not `TableFull` / `ArenaFull`.
        if n > CAP {
            return Err(Error::BatchTooLarge { bytes: n, max: CAP });
        }
        if need_arena > ARENA {
            return Err(Error::BatchTooLarge {
                bytes: need_arena,
                max: ARENA,
            });
        }
        if !Self::flush_fits(n, need_arena) {
            return Err(Error::BatchTooLarge {
                bytes: need_arena,
                max: ARENA,
            });
        }
        let (slots, arena) = self.memtable_taken();
        if slots.saturating_add(n) > CAP {
            return Err(Error::TableFull);
        }
        if arena.saturating_add(need_arena) > ARENA {
            return Err(Error::ArenaFull);
        }
        if !Self::flush_fits(slots.saturating_add(n), arena.saturating_add(need_arena)) {
            return Err(Error::TableFull);
        }
        // Every block the batch takes must be there before the first is
        // written: a batch cut short by the region's end would leave a
        // group that never closes.
        let blocks = u64::try_from(place.blocks()).unwrap_or(u64::MAX);
        if blocks > self.wal.blocks_left() {
            // The flush that answers it wraps the region now.
            self.wal_wanted = blocks;
            return Err(Error::WalFull);
        }
        Ok(need_arena)
    }

    /// Starts a commit whose records take the numbers up to `last`, and
    /// `slots` and `arena` in the memtable.
    ///
    /// The caller may drop the write's future at any device wait, and then
    /// no code after that wait runs (ADR-0088). So the commit is charged as
    /// failed-but-landed before its first wait: its numbers are consumed
    /// and its records counted as [`Unapplied`]. A commit that returns
    /// takes the charge back, through [`finish_commit`](Self::finish_commit)
    /// or [`rollback_commit`](Self::rollback_commit); a dropped one leaves
    /// it, which is what a commit that failed at that wait would leave.
    fn begin_commit(&mut self, last: u64, slots: usize, arena: usize) -> CommitMark {
        // Every commit empties the stage: what is in it is a dropped one's.
        self.wal.truncate_stage(0);
        let mark = CommitMark {
            next_block: self.wal.next_block(),
            next_seq: self.next_seq,
            unapplied: self.unapplied,
        };
        self.next_seq = last;
        self.unapplied.slots = self.unapplied.slots.saturating_add(slots);
        self.unapplied.arena = self.unapplied.arena.saturating_add(arena);
        self.unapplied.unsynced = true;
        mark
    }

    /// Ends a commit that is durable: its records go in the memtable now,
    /// so they no longer count as [`Unapplied`].
    const fn finish_commit(&mut self, mark: CommitMark) {
        self.unapplied = mark.unapplied;
    }

    /// Undoes a commit that failed with `e`. Records still staged never
    /// reached the device and are dropped, so no later commit writes them
    /// (a group that spans blocks can fail with part of it written and the
    /// rest staged).
    ///
    /// If a block may have reached the device since `mark`, its records may
    /// replay on recovery, so the charge of
    /// [`begin_commit`](Self::begin_commit) stays: the numbers are never
    /// reused, and the records count against the memtable until a flush
    /// moves `wal_head` past them. That is so when a block was written (the
    /// flush then failed: the device lied, indistinguishable from a crash
    /// at that instant), or when a block write failed. A write that reports
    /// an error may still have reached the medium (EIO after a partial
    /// write, a NOR program that failed part way): a later batch numbered
    /// the same could otherwise continue its span (review finding,
    /// ADR-0029). Otherwise the commit leaves no trace.
    fn rollback_commit(&mut self, mark: CommitMark, e: &Error<D::Error>) {
        self.wal.truncate_stage(0);
        let landed = self.wal.next_block() != mark.next_block || matches!(e, Error::Device(_));
        if !landed {
            self.next_seq = mark.next_seq;
            self.unapplied = mark.unapplied;
        }
    }

    /// Whether a memtable of `slots` entries over `arena` bytes still
    /// flushes into one table: one index block must name every data block
    /// the flush can seal (ADR-0047, issue #81). A write that would break
    /// it gets `TableFull`, so the caller flushes first instead of filling
    /// a memtable no flush can write.
    pub(crate) const fn flush_fits(slots: usize, arena: usize) -> bool {
        sstable::index_holds::<BLOCK>(
            sstable::flush_data_blocks_bound::<BLOCK>(slots, arena, KEY_MAX, VAL_MAX),
            KEY_MAX,
        )
    }

    /// Memtable slots and arena bytes taken, counting records a failed
    /// commit left in the WAL (see [`Unapplied`]).
    const fn memtable_taken(&self) -> (usize, usize) {
        (
            self.table.len().saturating_add(self.unapplied.slots),
            self.table.arena_len().saturating_add(self.unapplied.arena),
        )
    }

    /// Flushes the device before a write adds WAL blocks, when a failed
    /// commit left blocks that were never flushed (see [`Unapplied`]).
    async fn sync_unapplied(&mut self) -> Result<(), Error<D::Error>> {
        if self.unapplied.unsynced {
            self.sync_wal().await?;
        }
        Ok(())
    }

    /// The single-op write path shared by [`put`](Db::put),
    /// [`delete`](Db::delete), [`delete_range`](Db::delete_range) and
    /// [`put_with_ttl`](Db::put_with_ttl): validate against the memtable,
    /// append one WAL record, commit it, then apply it to the memtable.
    /// A failed append or commit rolls the WAL stage back
    /// ([`rollback_commit`](Self::rollback_commit)), so a rejected write
    /// leaves no trace and consumes no sequence number unless its block
    /// may already be durable.
    async fn commit_mutation(&mut self, m: Mutation<'_>) -> Result<u64, Error<D::Error>> {
        self.ensure_open()?;
        match m {
            Mutation::Put { key, val } | Mutation::PutTtl { key, val, .. } => {
                self.table.check_insert::<D::Error>(key, val, false)?;
            }
            Mutation::Delete { key } => self.table.check_insert::<D::Error>(key, &[], true)?,
            Mutation::RangeDelete { start, end } => {
                self.table.check_insert_range_del::<D::Error>(start, end)?;
            }
        }
        // What the record takes in the memtable, for the capacity check
        // and for the count of a failed commit's records.
        let arena = match m {
            Mutation::Put { key, val } | Mutation::PutTtl { key, val, .. } => key.len() + val.len(),
            Mutation::Delete { key } => key.len(),
            Mutation::RangeDelete { start, end } => start.len() + end.len(),
        };
        let (slots, used) = self.memtable_taken();
        if self.unapplied != Unapplied::NONE {
            if slots >= CAP {
                return Err(Error::TableFull);
            }
            if used.saturating_add(arena) > ARENA {
                return Err(Error::ArenaFull);
            }
        }
        if !Self::flush_fits(slots.saturating_add(1), used.saturating_add(arena)) {
            return Err(Error::TableFull);
        }
        let seq = self
            .next_seq
            .checked_add(1)
            .ok_or(Error::CounterExhausted)?;
        self.settle_manifest().await?;
        self.sync_unapplied().await?;
        let mark = self.begin_commit(seq, 1, arena);
        let appended = match m {
            Mutation::Put { key, val } => self.wal.append(seq, Op::Put, key, val).await,
            Mutation::PutTtl {
                key,
                val,
                expire_at,
            } => self.wal.append_ttl(seq, key, val, expire_at).await,
            Mutation::Delete { key } => self.wal.append(seq, Op::Delete, key, &[]).await,
            Mutation::RangeDelete { start, end } => {
                self.wal.append(seq, Op::RangeDelete, start, end).await
            }
        };
        if let Err(e) = appended {
            self.rollback_commit(mark, &e);
            return Err(e);
        }
        if let Err(e) = self.wal.commit().await {
            self.rollback_commit(mark, &e);
            return Err(e);
        }
        self.finish_commit(mark);
        // The memtable is unchanged since the check above, so the insert
        // cannot fail.
        match m {
            Mutation::Put { key, val } => self.table.insert(key, val, seq, false)?,
            Mutation::PutTtl {
                key,
                val,
                expire_at,
            } => self
                .table
                .insert_ttl::<D::Error>(key, val, seq, expire_at)?,
            Mutation::Delete { key } => self.table.insert(key, &[], seq, true)?,
            Mutation::RangeDelete { start, end } => {
                self.table.insert_range_del::<D::Error>(start, end, seq)?;
            }
        }
        Ok(seq)
    }

    /// Stores `key` → `val`, durable before it returns. Returns the sequence
    /// number assigned to the mutation.
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::ValueTooLarge`],
    /// [`Error::TableFull`] or [`Error::ArenaFull`] (flush, then retry),
    /// [`Error::WalFull`] (flush, then retry), [`Error::CounterExhausted`],
    /// or [`Error::Device`].
    pub async fn put(&mut self, key: &[u8], val: &[u8]) -> Result<u64, Error<D::Error>> {
        self.commit_mutation(Mutation::Put { key, val }).await
    }

    /// Deletes `key` via a tombstone, durable before it returns. Returns the
    /// sequence number assigned to the mutation.
    ///
    /// # Errors
    ///
    /// Same as [`put`](Db::put).
    pub async fn delete(&mut self, key: &[u8]) -> Result<u64, Error<D::Error>> {
        self.commit_mutation(Mutation::Delete { key }).await
    }

    /// Deletes every key in `[start, end)` via one range tombstone, durable
    /// before it returns. An empty or inverted range (`start >= end`) is a
    /// no-op: it consumes no sequence number, writes no WAL record, and
    /// returns the current sequence number. Returns the sequence number
    /// assigned to the tombstone.
    ///
    /// # Errors
    ///
    /// Same as [`put`](Db::put).
    pub async fn delete_range(&mut self, start: &[u8], end: &[u8]) -> Result<u64, Error<D::Error>> {
        self.ensure_open()?;
        if start >= end {
            return Ok(self.next_seq);
        }
        self.commit_mutation(Mutation::RangeDelete { start, end })
            .await
    }

    /// Puts `key`/`val` with an absolute expiry tick, durable before it
    /// returns. Horton owns no clock: `expire_at` is caller-defined, and
    /// timed reads ([`get_at_with_time`](Db::get_at_with_time)) suppress
    /// the value once `expire_at <= now`. `expire_at == 0` means no
    /// expiry and behaves exactly like [`put`](Db::put). Returns the
    /// sequence number assigned to the mutation.
    ///
    /// # Errors
    ///
    /// Same as [`put`](Db::put).
    pub async fn put_with_ttl(
        &mut self,
        key: &[u8],
        val: &[u8],
        expire_at: u64,
    ) -> Result<u64, Error<D::Error>> {
        self.commit_mutation(Mutation::PutTtl {
            key,
            val,
            expire_at,
        })
        .await
    }

    /// Applies every op in `batch` atomically: all become durable and
    /// visible together, or none does. Returns the base sequence number;
    /// op `i` (in queue order) takes `base + i`. Every queued kind is
    /// honored — puts, deletes, range deletes, and TTL puts (whose
    /// records carry the 8-byte expiry inside the same atomic group).
    ///
    /// Atomicity rides on one WAL group under one device flush: the batch
    /// starts a fresh WAL block, and recovery replays its records only
    /// when its closing record is intact. A batch larger than a block
    /// spans consecutive blocks (ADR-0029), up to
    /// [`GROUP_BLOCKS_MAX`] of them; recovery replays it only when every
    /// one of them is intact. A batch that does not fit those blocks, or
    /// even an empty memtable, is rejected with [`Error::BatchTooLarge`] —
    /// never silently split. An empty batch is a no-op returning the
    /// current sequence number.
    ///
    /// This is also horton's **group commit**: every single-op write
    /// (`put`, `delete`, …) costs one WAL block write — one sector erase on
    /// NOR flash — while a batch pays that once a block for all its ops.
    /// Batch writes that arrive together to save both time and flash wear.
    /// A batch of many blocks keeps the caller waiting for all of them
    /// before its one flush: on NOR flash, an erase each.
    ///
    /// # Errors
    ///
    /// [`Error::BatchTooLarge`], [`Error::TableFull`],
    /// [`Error::ArenaFull`], [`Error::WalFull`], [`Error::CounterExhausted`],
    /// or [`Error::Device`]. A batch rejected before any I/O leaves no
    /// trace: no WAL records, no staged bytes, no consumed sequence
    /// numbers. A device error once a block of it was written, or from a
    /// block write itself (it may have reached the medium all the same),
    /// fails the batch, unapplied; its sequence numbers are consumed, and
    /// the next open may replay it whole (never in part), as after a
    /// crash.
    pub async fn write<const OPS: usize>(
        &mut self,
        batch: &WriteBatch<KEY_MAX, VAL_MAX, OPS>,
    ) -> Result<u64, Error<D::Error>> {
        self.ensure_open()?;
        let ops = batch.ops();
        let n = ops.len();
        if n == 0 {
            return Ok(self.next_seq);
        }
        let need_arena = self.plan_write(ops)?;
        self.settle_manifest().await?;
        self.sync_unapplied().await?;
        let base = self
            .next_seq
            .checked_add(1)
            .ok_or(Error::CounterExhausted)?;
        let nu64 = u64::try_from(n).map_err(|_| Error::CounterExhausted)?;
        let last = base.checked_add(nu64 - 1).ok_or(Error::CounterExhausted)?;

        let mark = self.begin_commit(last, n, need_arena);
        for (i, op) in ops.iter().enumerate() {
            let seq = base
                .checked_add(u64::try_from(i).map_err(|_| Error::CounterExhausted)?)
                .ok_or(Error::CounterExhausted)?;
            // Unreachable in practice: sizes were validated when the batch
            // was built and the block fit was checked above. Roll back
            // anyway — atomicity is never best-effort here.
            // One atomic group: recovery replays all of it or none of it.
            let more = i + 1 < n;
            let appended = if op.kind() == Op::PutTtl {
                self.wal
                    .append_grouped_ttl(seq, op.key(), op.val(), op.expire_at(), more)
                    .await
            } else {
                self.wal
                    .append_grouped(seq, op.kind(), op.key(), op.val(), more)
                    .await
            };
            if let Err(e) = appended {
                // A group that spans blocks may have written some already.
                self.rollback_commit(mark, &e);
                return Err(e);
            }
        }
        if let Err(e) = self.wal.commit().await {
            self.rollback_commit(mark, &e);
            return Err(e);
        }
        self.finish_commit(mark);
        // The table is unchanged since the capacity check, so this cannot fail.
        for (i, op) in ops.iter().enumerate() {
            let seq = base
                .checked_add(u64::try_from(i).map_err(|_| Error::CounterExhausted)?)
                .ok_or(Error::CounterExhausted)?;
            // Batch-built validation makes every arm infallible here:
            // `range_delete` no-ops inverted ranges at queue time, and
            // `put_ttl` validates like `put`.
            match op.kind() {
                Op::Put => self
                    .table
                    .insert::<D::Error>(op.key(), op.val(), seq, false)?,
                Op::Delete => self
                    .table
                    .insert::<D::Error>(op.key(), op.val(), seq, true)?,
                Op::PutTtl => {
                    self.table
                        .insert_ttl::<D::Error>(op.key(), op.val(), seq, op.expire_at())?;
                }
                Op::RangeDelete => {
                    self.table
                        .insert_range_del::<D::Error>(op.key(), op.val(), seq)?;
                }
            }
        }
        Ok(base)
    }

    /// The live table refs at `level`, oldest first — the archive
    /// candidate list. Returns `None` for an out-of-range level.
    #[must_use]
    pub fn level_tables(&self, level: usize) -> Option<&[TableRef<KEY_MAX>]> {
        self.manifest.level(level)
    }
}
