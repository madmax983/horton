//! Bounded leveled compaction: the caller-driven merge engine.
//!
//! When a level fills (`TABLES` tables), [`Db::compact_step`] selects a job
//! draining the deepest full level into the one below: L0's tables (its
//! oldest ones, when free slots are short), or one table of a deeper
//! level, merged with every table of the level below whose key range
//! overlaps. The job policy — selection, admission, trivial moves,
//! consolidation, region pressure, and the commit protocol — lives in
//! `db::compaction`; this module is the merge engine it drives.
//!
//! The merge is incremental: one call pushes merged entries into the
//! current output table until an output block seals, the output fills at a
//! key boundary (`MergeOutcome::Split`: the `Db` seals and commits it and
//! opens the next), or the merge exhausts. Sources are read through one
//! cursor each; the target level's tables are disjoint and sorted, so one
//! concatenating cursor reads any number of them.
//!
//! The caller owns the [`Compaction`] scratch — the output table's staging
//! buffers plus the read cursors, at most [`COMPACTION_KMAX`] of them.
//! Nothing is allocated. Dropping the scratch mid-job is crash-safe: the
//! output being written is invisible until its commit, and its table slot
//! stays reserved only until the next `compact_step` (with any scratch)
//! abandons the stale job; outputs already committed stay, and a fresh
//! scratch merges on from there.
//!
//! Compaction preserves the read path's visibility rule: each key keeps
//! the newest version (the live view) plus the newest version at or below
//! each live snapshot's watermark — older versions are dead to every reader
//! and are not emitted. A bottommost tombstone older than every live
//! snapshot drops the whole key: nothing below can hide an older version,
//! and deletion is observationally identical to absence there.
//!
//! Range tombstones give space back the same way. A range tombstone
//! older than every live snapshot hides every older version of the keys
//! it covers from every reader, so the merge drops those versions — at
//! any level: the tombstone is kept and still hides older versions
//! elsewhere. At the bottom, the tombstone itself is dropped once nothing
//! it hides is left: every older version in its range was dropped by this
//! job, and nothing outside the job holds a version it hides (see
//! `Compaction::outside_same_min`). The
//! merge learns which tombstones cover each key from a second, streaming
//! rdel merge that runs alongside the key merge. It tracks only the
//! tombstones that can decide a key's cover (none newer and at least as
//! long covers them), with room for a few at once; where more are needed
//! it remembers the key range, and the tombstones reaching it are kept
//! (dropping hidden versions stays sound either way).
//!
//! [`Db::compact_step`]: crate::db::Db::compact_step

use core::future::poll_fn;

use crate::compress::{CompressScratch, Compressor};
use crate::db::MAX_SNAPSHOTS;
use crate::device::BlockDevice;
use crate::error::Error;
use crate::manifest::{KeyBound, MIXED_NODE, Manifest, TableRef};
use crate::slots::MAX_SLOTS;
use crate::sstable::{self, Origin, PushOutcome, SstEntry, TableWriter};

/// Maximum tables merged in one compaction job (spec `KMAX = 8`): the
/// default, and the most, merge cursors a [`Compaction`] holds.
pub const COMPACTION_KMAX: usize = 8;

/// Range tombstones the merge tracks as deciding the current key's cover
/// at once (the undominated ones: see `Compaction::cover_key`). More is
/// legal; the merge then keeps the range tombstones that reach the keys
/// where it overflowed (see `Compaction::inexact`).
const COVER_ACTIVE: usize = 8;

/// Key ranges a job remembers as inexact (see `Compaction::inexact`).
/// More are merged into the last one, which only widens it.
const INEXACT_RANGES: usize = 4;

/// What [`Db::compact_step`](crate::db::Db::compact_step) accomplished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    /// No compaction was needed, or the selected job just committed.
    Done,
    /// The job made bounded progress (one output block sealed); call again.
    More,
}

/// How a compaction job stores its outputs' data blocks (ADR-0030).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputBlocks {
    /// Trial-compressed with LZ77, kept compressed when it saves enough.
    Compressed,
    /// Stored as they are.
    Raw,
}

/// What [`Compaction::merge_detached`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detached {
    /// One output block sealed and the merge has more to do without the
    /// `Db`: call [`merge_detached`](Compaction::merge_detached) again.
    More,
    /// Nothing more can be done without the `Db`: the output is full, the
    /// inputs are exhausted, or the scratch holds no job in its merge.
    /// Call [`Db::compact_step`](crate::db::Db::compact_step).
    NeedsDb,
}

/// Merge state of the key currently being compacted. A sealed output block
/// may interrupt a key mid-versions; [`KeyState`] plus the `served` flags
/// resume it exactly. `Dropping` implies the key is active: the whole key
/// is being discarded (bottommost tombstone older than every live
/// snapshot), so the two booleans it replaces could never disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyState {
    /// No key is being merged (between keys, or the job just started).
    Idle,
    /// Merging versions of `key`; thresholds in `served` are being filled.
    Merging,
    /// The active key's versions are all dropped.
    Dropping,
}

/// Caller-owned scratch driving one compaction job at a time.
///
/// Create it once and hand it to every
/// [`compact_step`](crate::db::Db::compact_step) call; it is reusable
/// across jobs — a finished job leaves it idle, and the next call selects a
/// fresh job when some level is full again. The type parameters must match
/// the [`Db`](crate::db::Db) it drives.
///
/// `CURSORS` is the merge cursors it holds, one block each: from 2 up to
/// [`COMPACTION_KMAX`] (the default), and more than the `Db`'s tables per
/// level, since a level-0 job reads every level-0 table plus the level
/// below. Fewer cursors cost less RAM; the only job they change is a
/// bottom-level consolidation, which merges at most `CURSORS` small
/// tables at once (ADR-0055, ADR-0062).
pub struct Compaction<
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const BLOOM_BYTES: usize,
    const CURSORS: usize = COMPACTION_KMAX,
> {
    pub(crate) state: State,
    /// The job's source tables — all of L0, or one table of a deeper
    /// level — each read through its own cursor (`cursors[..n_src]`).
    pub(crate) inputs: [Input<KEY_MAX>; CURSORS],
    pub(crate) n_src: usize,
    /// Sources already retired by a progress commit (bit `i` for
    /// `inputs[i]`): their whole range lies behind the committed outputs,
    /// and their slots may already hold other tables.
    pub(crate) src_retired: u8,
    pub(crate) target_level: usize,
    /// Ids of the job's target-level tables, in key order. Target tables
    /// are disjoint and sorted, so one concatenating cursor
    /// (`cursors[n_src]`) reads them all in sequence: a job may span any
    /// number of them.
    ///
    /// The ids of the job's older foreign tables follow them, in
    /// `tgt[n_tgt..n_tgt + n_foreign]` (see `n_foreign`):
    /// together at most one per slot.
    pub(crate) tgt: [u32; MAX_SLOTS],
    pub(crate) n_tgt: usize,
    /// Other nodes' tables that overlap the job's range and are older
    /// than its tombstones, which therefore hide their versions of a key.
    /// A tombstone may drop only where none of them holds a key it covers:
    /// the merge looks (see [`ForeignTables`]). `0` while
    /// [`outside_foreign_min`](Self::outside_foreign_min) blocks the drop
    /// means the merge may not look, and every tombstone stays.
    pub(crate) n_foreign: usize,
    /// The foreign table each spare cursor is positioned in, `None` while
    /// it is in none. Only cursors the merge does not read are used.
    pub(crate) probed: [Option<u32>; CURSORS],
    /// Targets opened by the concatenating cursor so far (the one it is
    /// reading is `tgt[tgt_open - 1]`).
    pub(crate) tgt_open: usize,
    /// Targets whose whole key range lies behind the committed outputs
    /// (`tgt[..tgt_retired]`): removed from the manifest, their data lives
    /// in those outputs now.
    pub(crate) tgt_retired: usize,
    /// True when the output level is the bottommost one holding the merged
    /// key range: a tombstone there shadows nothing below and may be
    /// dropped — unless a live snapshot could still observe it (see
    /// `oldest_snapshot`).
    pub(crate) bottommost: bool,
    /// Live snapshot watermarks at select time, sorted descending. The
    /// merge's per-key keep-set is the newest version (the live view) plus
    /// the newest version at or below each watermark; older versions are
    /// dead to every reader and are not emitted.
    pub(crate) snapshots: [u64; MAX_SNAPSHOTS],
    /// How many entries of [`snapshots`](Self::snapshots) are live.
    pub(crate) n_snapshots: usize,
    /// Oldest live snapshot sequence at select time (`u64::MAX` when no
    /// snapshot is live). A bottommost tombstone is dropped only when its
    /// seq is below this floor: then every snapshot's visible version of
    /// the key is the tombstone itself, so the keep-set is just it, and
    /// deletion is observationally identical to absence. Captured at
    /// `compact_select`; a snapshot taken mid-compaction always has
    /// `seq >=` every version being merged, so it can never observe the
    /// difference.
    pub(crate) oldest_snapshot: u64,
    /// Minimum `min_seq` over the job's *same-node* outside tables — at
    /// any level, shallower ones included — overlapping the job's key
    /// range, and the memtable when it is same-node (`u64::MAX` when
    /// none). Captured at `compact_select`. A tombstone-drop must hide
    /// nothing in any outside table (see [`RdelDrop`]); same-node tables
    /// compare sequence numbers, so only their minimum matters.
    pub(crate) outside_same_min: u64,
    /// Minimum `(seal_wall, node_id)` over the job's *foreign* outside
    /// tables overlapping its range (`(u64::MAX, u32::MAX)` when none —
    /// the check then passes vacuously). Foreign tables compare
    /// `(seal_wall, node_id)` under the replica merge rule (see
    /// [`crate::version`]), so only their minimum matters. A foreign
    /// memtable is newer than any table and is left out.
    pub(crate) outside_foreign_min: (u64, u32),
    /// The origin node of the job's outputs. Its inputs and targets share
    /// it, so every tombstone piece the merge drops is from this node;
    /// but for a job that writes mixed tables, where it is [`MIXED_NODE`]
    /// and each entry has an origin of its own (ADR-0092).
    pub(crate) job_node: u32,
    /// The store's own node: the memtable's versions are its.
    pub(crate) own_node: u32,
    /// The node whose versions of [`key`](Self::key) a job that writes
    /// mixed tables keeps.
    key_node: u32,
    /// Maximum `seal_wall` over the job's inputs and targets: the wall
    /// of its outputs. Read when the job starts and again before each
    /// output commits, because `stamp_table` may fill in an input's wall
    /// while the job runs (issue #135).
    pub(crate) job_max_wall: u64,
    /// An upper bound on the wall of any version in the job, for the
    /// tombstone-drop gates: `job_max_wall` at the start, or `u64::MAX`
    /// when a later stamp could still raise an input's wall. Using it in
    /// place of a piece's true wall can only keep tombstones, never drop
    /// unsoundly (a drop under the overestimate implies the drop under
    /// the true wall). Fixed for the job: a merge quantum may run
    /// detached from the `Db`.
    pub(crate) job_drop_wall: u64,
    /// The job is *tight*: it did not get its estimate (plus the reserve,
    /// for a request), or it rewrites tables in place. It commits an output only when its
    /// committed outputs do not exceed its retired inputs
    /// ([`model_tight_commit_ok`](crate::model::model_tight_commit_ok)),
    /// so it needs one free slot and never grows the region.
    pub(crate) tight: bool,
    /// The job serves [`Db::request_compaction`](crate::db::Db::request_compaction).
    pub(crate) manual: bool,
    /// Outputs this job committed.
    pub(crate) outputs: u32,
    /// TTL purge cutoff for this job: an emitted value with
    /// `expire_at != 0 && expire_at <= purge_before` is converted to a
    /// point tombstone at the same sequence — never silently dropped
    /// (dropping it would resurrect the older version beneath it at
    /// snapshot reads). `0` disables the purge. Set before driving the
    /// job; the caller promises every future read uses
    /// `now >= purge_before`, so the converted tombstone is
    /// observationally identical to the expired value for all of them.
    /// Sticky across jobs until changed. It belongs to this scratch: with
    /// two lanes, each lane's scratch needs its own cutoff. Public so
    /// callers driving `compact_step` directly (and tests) can set it;
    /// `Db` leaves it `0` unless told otherwise.
    pub purge_before: u64,
    /// Data blocks every output may use: its slot minus the rdel budget
    /// and the 3 framing blocks. The writer's block limit.
    pub(crate) data_budget: u64,
    /// Blocks one key's retained versions can still need, closing seal
    /// included (see [`key_run_blocks`](Self::key_run_blocks)): an output
    /// ends before a key when fewer than this many are left.
    pub(crate) split_margin: u64,
    /// Bloom probes per key for every output.
    pub(crate) bloom_k: u8,
    /// The current output's reserved slot and its first block.
    pub(crate) out_slot: u32,
    pub(crate) out_base: u64,
    /// Left clip bound of the current output: the job range's lower bound
    /// for the first output, then the successor of the previous output's
    /// last key. Range tombstones are cut at output boundaries so the
    /// outputs stay disjoint, and inside the job's range.
    pub(crate) out_lo: KeyBound<KEY_MAX>,
    /// The [`Db`](crate::db::Db)'s job generation when this scratch
    /// selected its job. A mismatch means another scratch started a job,
    /// or the job was abandoned (archive, ingest, claim, reopen): the
    /// scratch is stale and resets instead of touching the device.
    pub(crate) job_gen: u32,
    pub(crate) writer: TableWriter<BLOCK, BLOOM_BYTES, KEY_MAX>,
    /// The compressor's hash table for the output tables: when the job
    /// compresses (`output_blocks`), every sealed data block is
    /// trial-compressed (see
    /// [`TableWriter::push`](crate::sstable::TableWriter::push)), its
    /// stream staged in [`raw`](Self::raw) (ADR-0050). Lives
    /// for the job's duration; `const`-constructible so [`new`](Self::new)
    /// stays `const`.
    pub(crate) compress: CompressScratch<BLOCK>,
    /// How this job's outputs store their data blocks: compressed when
    /// its target level is at or past `Config::compression_from_level`
    /// (ADR-0030). Set when the job is selected.
    pub(crate) output_blocks: OutputBlocks,
    /// Shared physical-read scratch: one block buffer lent to
    /// [`read_data_block`] on every cursor fill. The physical bytes are
    /// dead once inflated into the cursor's `block`, so the merge cursors
    /// share this instead of each owning one. It is just as dead while
    /// the output writer seals a block, so it stages the compressed
    /// stream then (ADR-0050).
    pub(crate) raw: [u8; BLOCK],
    pub(crate) cursors: [Cursor<BLOCK, KEY_MAX, VAL_MAX>; CURSORS],
    /// The key currently being merged: a sealed output block may interrupt
    /// a key mid-versions, and matching on these bytes resumes it exactly
    /// (thresholds already served are not served twice).
    key: [u8; KEY_MAX],
    key_len: usize,
    key_state: KeyState,
    /// Thresholds served for [`key`](Self::key): index 0 is the live view
    /// (`u64::MAX`), indices `1..=n_snapshots` are the snapshots.
    served: [bool; MAX_SNAPSHOTS + 1],
    /// The job's range tombstones in start order, all inputs merged: the
    /// tombstone stream. Each is taken once, before the key it starts at
    /// (or, past the last key, at the end): counted into the current
    /// output's share (ADR-0048) and, for a key, into its coverage.
    cover: RdelMerger<KEY_MAX, CURSORS>,
    /// Where the tombstone stream stands.
    cover_state: CoverState,
    /// The next merged tombstone, not yet taken (valid in
    /// [`CoverState::Look`]).
    cover_look: OwnedRdel<KEY_MAX>,
    /// Tombstones older than every live snapshot that cover the current
    /// key (start at or below it, end above it), less any that a newer
    /// one reaching at least as far dominates.
    active: [OwnedRdel<KEY_MAX>; COVER_ACTIVE],
    n_active: usize,
    /// Highest sequence among the tombstones covering [`key`](Self::key)
    /// that every reader sees (`0`: none). Versions below it are hidden
    /// from every reader and are dropped.
    key_cover: u64,
    /// Key ranges `[from, to)` where the coverage stream may have lost
    /// track of a tombstone deciding a key's cover: where the active set
    /// overflowed, from the key it overflowed at to the end of the
    /// tombstone it let go of. Everywhere else the stream tracked each
    /// tombstone that decides a key's cover (the undominated ones: see
    /// `cover_key`), so every version a tombstone hides there was dropped,
    /// and a bottommost output may drop a tombstone that misses these
    /// ranges (see [`RdelDrop`]). In key order;
    /// the last one widens to take any that do not fit.
    pub(crate) inexact: [(KeyBound<KEY_MAX>, KeyBound<KEY_MAX>); INEXACT_RANGES],
    pub(crate) n_inexact: usize,
    /// The tombstones counted into the current output, starting in its
    /// range: how many, and their unclipped bytes (`12 + start + end`).
    share_n: u64,
    share_bytes: u64,
    /// Tombstones taken from the stream but not yet counted into an
    /// output: one group sharing the start `grp_key`. A group goes whole
    /// into one output, since an output can only end after a key.
    grp_n: u64,
    grp_bytes: u64,
    grp_key: KeyBound<KEY_MAX>,
    /// The last key the current output can end after: a data key it holds
    /// whole, or the start of a tombstone group it holds. Empty while the
    /// output holds nothing.
    frontier: KeyBound<KEY_MAX>,
    /// Where a non-final output ends: its last key. Set when the merge
    /// returns [`MergeOutcome::Split`].
    pub(crate) split_after: KeyBound<KEY_MAX>,
    /// An upper bound on how many merged tombstones contain any one key
    /// (the dry run's depth): at most this many reach into an output from
    /// before its range, or past its end.
    pub(crate) rdel_depth: u64,
    /// Blocks of an output slot, and of an output's fixed tail (its full
    /// bloom filter, index and footer).
    pub(crate) slot_blocks: u64,
    pub(crate) meta_blocks: u64,
}

/// Where a scratch's job stands. `InStep` is left by a step whose future
/// was dropped. `Split`, `Exhausted` and `Failed` are
/// left by a detached merge quantum
/// ([`Compaction::merge_detached`]) for the next
/// [`Db::compact_step`](crate::db::Db::compact_step) to act on: the `Db`
/// is what seals an output, commits it and opens the next, and what
/// abandons a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// No job.
    Idle,
    /// A job is set up and its next step is a merge quantum.
    Merging,
    /// A step or a detached quantum of the job is running. Between calls it
    /// means that one's future was dropped at a device wait, with the
    /// merge part way through a change to its cursors, its writer or its
    /// output: the job cannot go on, and the next step abandons it
    /// (ADR-0088).
    InStep,
    /// A detached quantum found the output full at a key boundary.
    Split,
    /// A detached quantum exhausted every input.
    Exhausted,
    /// A detached quantum failed, and returned the error to its caller.
    Failed,
}

/// Where the range-tombstone coverage stream stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoverState {
    /// The next merged tombstone has not been pulled yet.
    Pull,
    /// `cover_look` holds the next merged tombstone.
    Look,
    /// No tombstone is left (or the job has none).
    Done,
}

/// One input table: its level and manifest reference.
#[derive(Clone, Copy)]
pub(crate) struct Input<const KEY_MAX: usize> {
    pub(crate) level: usize,
    pub(crate) tref: TableRef<KEY_MAX>,
}

impl<const KEY_MAX: usize> Input<KEY_MAX> {
    pub(crate) const EMPTY: Self = Self {
        level: 0,
        tref: TableRef::EMPTY,
    };
}

/// Read cursor over one input table's data blocks: the current block plus
/// the parsed head entry. Owns its logical block buffer so the k-way
/// merge never allocates; the physical read scratch is shared — the
/// [`Compaction`] (or [`EntryStream`]) hands its one `raw` buffer to
/// [`read_data_block`] on each fill, since the physical bytes are dead
/// once inflated.
#[derive(Clone, Copy)]
pub(crate) struct Cursor<const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize> {
    first_block: u64,
    data_blocks: u64,
    block_idx: u64,
    block_id: u64,
    /// Logical block: inflated here when the compression flag is set,
    /// copied here from the physical read when clear. Every parser
    /// below reads from here, so decompression is transparent.
    block: [u8; BLOCK],
    /// Start of the restart trailer: entries end at the first zero padding
    /// before this offset (the writer zero-fills `[payload..rstart)`).
    rstart: usize,
    next: usize,
    pub(crate) live: bool,
    key: [u8; KEY_MAX],
    key_len: usize,
    val: [u8; VAL_MAX],
    val_len: usize,
    seq: u64,
    tombstone: bool,
    /// TTL expiry of the head entry (`0` = no expiry). Carried so the
    /// merge's TTL purge can convert expired values to tombstones.
    expire_at: u64,
    /// Where the head entry came from: the table's origin, or the entry's
    /// own in a mixed table.
    origin: Origin,
}

impl<const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    Cursor<BLOCK, KEY_MAX, VAL_MAX>
{
    /// The cursor's block buffer, lent out as scratch while the cursor is
    /// not positioned (the job's dry run, before `init_cursor`).
    pub(crate) const fn block_mut(&mut self) -> &mut [u8; BLOCK] {
        &mut self.block
    }

    pub(crate) const EMPTY: Self = Self {
        first_block: 0,
        data_blocks: 0,
        block_idx: 0,
        block_id: 0,
        block: [0u8; BLOCK],
        rstart: 0,
        next: 0,
        live: false,
        key: [0u8; KEY_MAX],
        key_len: 0,
        val: [0u8; VAL_MAX],
        val_len: 0,
        seq: 0,
        tombstone: false,
        expire_at: 0,
        origin: Origin { node: 0, wall: 0 },
    };
}

/// What one [`Compaction::merge_step`] did.
pub(crate) enum MergeOutcome {
    /// One output block sealed; the merge has more entries.
    More,
    /// The current output is full at a key boundary: seal it, commit
    /// progress, and open the next output before merging on.
    Split,
    /// Every input is exhausted; the caller should seal and commit.
    Exhausted,
}

impl<
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const BLOOM_BYTES: usize,
    const CURSORS: usize,
> Default for Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
    const BLOOM_BYTES: usize,
    const CURSORS: usize,
> Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>
{
    /// `CURSORS` is in range: two cursors (a source and a target) at
    /// least, and no more than `src_retired`'s bits and the range-tombstone
    /// merge's heads.
    const CURSORS_OK: () = assert!(
        CURSORS >= 2 && CURSORS <= COMPACTION_KMAX,
        "a Compaction holds 2 to COMPACTION_KMAX merge cursors"
    );

    /// Fresh idle scratch.
    #[must_use]
    pub const fn new() -> Self {
        let () = Self::CURSORS_OK;
        Self {
            state: State::Idle,
            inputs: [Input::EMPTY; CURSORS],
            n_src: 0,
            src_retired: 0,
            target_level: 0,
            tgt: [0u32; MAX_SLOTS],
            n_tgt: 0,
            n_foreign: 0,
            probed: [None; CURSORS],
            tgt_open: 0,
            tgt_retired: 0,
            bottommost: false,
            snapshots: [0u64; MAX_SNAPSHOTS],
            n_snapshots: 0,
            oldest_snapshot: u64::MAX,
            outside_same_min: u64::MAX,
            outside_foreign_min: (u64::MAX, u32::MAX),
            job_node: 0,
            own_node: 0,
            key_node: 0,
            job_max_wall: 0,
            job_drop_wall: 0,
            tight: false,
            manual: false,
            outputs: 0,
            purge_before: 0,
            data_budget: 0,
            split_margin: 0,
            bloom_k: 1,
            out_slot: 0,
            out_base: 0,
            out_lo: KeyBound::EMPTY,
            job_gen: 0,
            writer: TableWriter::new(0, 0),
            compress: CompressScratch::new(),
            output_blocks: OutputBlocks::Compressed,
            raw: [0u8; BLOCK],
            cursors: [Cursor::EMPTY; CURSORS],
            key: [0u8; KEY_MAX],
            key_len: 0,
            key_state: KeyState::Idle,
            served: [false; MAX_SNAPSHOTS + 1],
            cover: RdelMerger::EMPTY,
            cover_state: CoverState::Done,
            cover_look: OwnedRdel::empty(),
            active: [OwnedRdel::empty(); COVER_ACTIVE],
            n_active: 0,
            key_cover: 0,
            inexact: [(KeyBound::EMPTY, KeyBound::EMPTY); INEXACT_RANGES],
            n_inexact: 0,
            share_n: 0,
            share_bytes: 0,
            grp_n: 0,
            grp_bytes: 0,
            grp_key: KeyBound::EMPTY,
            frontier: KeyBound::EMPTY,
            split_after: KeyBound::EMPTY,
            rdel_depth: 0,
            slot_blocks: 0,
            meta_blocks: 0,
        }
    }

    /// Abandons any in-progress job. Uncommitted output blocks were never
    /// referenced, so their slots are simply free once the `Db` releases
    /// the reservations; progress already committed stays, and a later
    /// select redoes the rest.
    ///
    /// `purge_before` is sticky across jobs (it is a caller-owned clock
    /// cutoff, not per-job state); change it explicitly when the cutoff
    /// moves.
    pub(crate) const fn reset(&mut self) {
        self.state = State::Idle;
        self.n_src = 0;
        self.src_retired = 0;
        self.n_tgt = 0;
        self.n_foreign = 0;
        self.probed = [None; CURSORS];
        self.tgt_open = 0;
        self.tgt_retired = 0;
        self.key_state = KeyState::Idle;
        self.out_lo = KeyBound::EMPTY;
        self.cover_state = CoverState::Done;
        self.n_active = 0;
        self.key_cover = 0;
        self.n_inexact = 0;
        self.share_n = 0;
        self.share_bytes = 0;
        self.grp_n = 0;
        self.grp_bytes = 0;
        self.grp_key = KeyBound::EMPTY;
        self.frontier = KeyBound::EMPTY;
        self.split_after = KeyBound::EMPTY;
        self.outside_same_min = u64::MAX;
        self.outside_foreign_min = (u64::MAX, u32::MAX);
        self.job_node = 0;
        self.job_max_wall = 0;
        self.job_drop_wall = 0;
        self.tight = false;
        self.manual = false;
        self.outputs = 0;
    }

    /// Tables the current job reads as its sources (`0` when idle): at
    /// most `CURSORS - 1` when one cursor reads the level below, and
    /// `CURSORS` for a bottom rewrite, which has no level below.
    #[must_use]
    pub const fn sources(&self) -> usize {
        self.n_src
    }

    /// True when this scratch holds a job whose next step is a merge
    /// quantum: the step [`merge_detached`](Self::merge_detached) can run
    /// without the `Db`. True after a
    /// [`compact_step`](crate::db::Db::compact_step) that returned
    /// [`Progress::More`].
    #[must_use]
    pub const fn wants_merge(&self) -> bool {
        matches!(self.state, State::Merging)
    }

    /// Runs one merge quantum of this scratch's job without the `Db`:
    /// merged entries are read from the job's inputs and written to its
    /// output through `device`, until one output block seals.
    ///
    /// This is the long part of a compaction job, and it needs nothing
    /// from the `Db` but a way to read and write blocks and the target
    /// level's table list. A host that shares a `Db` between threads
    /// runs it outside the lock that guards the `Db`, on another thread,
    /// while that `Db` goes on taking reads and writes (ADR-0024).
    /// Selecting a job, sealing and committing an output, and opening
    /// the next one stay with
    /// [`compact_step`](crate::db::Db::compact_step): when this returns
    /// [`Detached::NeedsDb`], the next `compact_step` with this scratch
    /// does whichever of those is due, and does not repeat the quantum.
    ///
    /// `device` is any handle to the storage the `Db` is on. The quantum
    /// reads the job's input tables and writes blocks of the slot the
    /// `Db` reserved for the job's output; nothing else. Blocks written
    /// through it must be durable by the `Db`'s next flush of its own
    /// handle (sealing an output flushes before the commit): flush
    /// `device` first if it buffers writes of its own. `manifest` is a
    /// copy of [`Db::manifest`](crate::db::Db::manifest) taken after the
    /// last `compact_step` with this scratch.
    ///
    /// **The caller keeps the job in place.** The `Db` cannot see a
    /// merge that does not borrow it. From the `compact_step` that
    /// returned [`Progress::More`] until the next `compact_step` with
    /// this scratch, do not call on that `Db`: `compact_step` with
    /// another scratch,
    /// [`request_compaction`](crate::db::Db::request_compaction),
    /// `archive_commit` or `open`. Each abandons the job or changes its
    /// tables, and frees the slot this merge is writing. (With two lanes,
    /// "another scratch" is another one in this scratch's lane: the other
    /// lane's steps may run.)
    /// Reads, scans, `put`, `delete`, `write`, `delete_range`, `flush`
    /// and snapshots may all run meanwhile, as they may between two
    /// `compact_step`s. So may `stamp_table` and `ingest_table`: they can
    /// abandon the job, but it keeps its slots until the next
    /// `compact_step` with this scratch, which then discards what this
    /// merge wrote and selects afresh (ADR-0069).
    ///
    /// **A broken contract is refused where `manifest` shows it.** If
    /// `manifest` no longer holds one of the job's live input tables, or
    /// names a live table on a block the quantum would write (a reopened
    /// `Db` flushed into the slot, say), the quantum writes nothing and
    /// returns [`Detached::NeedsDb`], and the job is given up as by
    /// [`abandon`](Self::abandon). A slot another job reserved but has
    /// not committed is not in the manifest, so the contract above still
    /// stands; this check turns the common way of breaking it from lost
    /// data into lost work (ADR-0066).
    ///
    /// The future may be dropped at a device wait (ADR-0088). The job's
    /// uncommitted output is then given up: [`wants_merge`](Self::wants_merge)
    /// is false, and the next `compact_step` with this scratch selects
    /// afresh.
    ///
    /// # Errors
    ///
    /// As a merge step of `compact_step`: [`Error::CorruptBlock`] on a
    /// torn input block, [`Error::TableTooLarge`], [`Error::RegionFull`]
    /// (a job that mixes nodes waits for a snapshot to be released,
    /// ADR-0092), [`Error::Device`]. The
    /// job is then lost: the next `compact_step` with this scratch
    /// abandons it (what it committed stays) and returns
    /// [`Progress::Done`], and the one after selects afresh.
    pub async fn merge_detached<D: BlockDevice, const LEVELS: usize, const TABLES: usize>(
        &mut self,
        device: &mut D,
        manifest: &Manifest<LEVELS, TABLES, KEY_MAX>,
    ) -> Result<Detached, Error<D::Error>> {
        if self.state != State::Merging {
            return Ok(Detached::NeedsDb);
        }
        if !self.job_stands_in(manifest) {
            // The job is not the one this manifest's `Db` holds (it was
            // reopened, or another scratch's job took the slot): the
            // quantum would write over a live table. Give it up instead
            // of touching the device (issue #111, ADR-0066).
            self.state = State::Failed;
            return Ok(Detached::NeedsDb);
        }
        // Until the quantum returns: see `State::InStep`.
        self.state = State::InStep;
        match self.merge_step(device, manifest).await {
            Ok(MergeOutcome::More) => {
                self.state = State::Merging;
                Ok(Detached::More)
            }
            Ok(MergeOutcome::Split) => {
                self.state = State::Split;
                Ok(Detached::NeedsDb)
            }
            Ok(MergeOutcome::Exhausted) => {
                self.state = State::Exhausted;
                Ok(Detached::NeedsDb)
            }
            Err(e) => {
                self.state = State::Failed;
                Err(e)
            }
        }
    }

    /// Whether `manifest` still holds this scratch's job as the job left
    /// it, so a merge quantum may write: every live input (a source or a
    /// target not yet retired) is still in it, where the job read it,
    /// and no live table holds a block of the current output's data
    /// region, `[out_base, out_base + data_budget)`, which is all a
    /// quantum writes.
    ///
    /// A `Db` that committed something this job did not (a table flushed
    /// or compacted into the slot after a reopen, or after another
    /// scratch's job reused it) shows here. A reservation another job
    /// holds but has not committed does not: the manifest does not
    /// record reservations. Table ids are never reused, so a reopened
    /// `Db` cannot pass off a new table as one of the job's inputs.
    fn job_stands_in<const LEVELS: usize, const TABLES: usize>(
        &self,
        manifest: &Manifest<LEVELS, TABLES, KEY_MAX>,
    ) -> bool {
        let same = |t: &TableRef<KEY_MAX>| {
            manifest
                .find_table(t.id)
                .is_some_and(|m| m.first_block == t.first_block)
        };
        for (i, input) in self.inputs[..self.n_src].iter().enumerate() {
            if self.src_retired & (1u8 << i) == 0 && !same(&input.tref) {
                return false;
            }
        }
        for &id in &self.tgt[self.tgt_retired.min(self.n_tgt)..self.n_tgt] {
            if manifest.find_table(id).is_none() {
                return false;
            }
        }
        let lo = self.out_base;
        let hi = self.out_base.saturating_add(self.data_budget);
        for level in 0..LEVELS {
            for t in manifest.level(level).unwrap_or(&[]) {
                let end = t.first_block.saturating_add(u64::from(t.block_count));
                if t.first_block < hi && lo < end {
                    return false;
                }
            }
        }
        true
    }

    /// Gives this scratch's job up, for a caller of
    /// [`merge_detached`](Self::merge_detached) whose own part in the
    /// merge failed outside a quantum (flushing its device handle, say):
    /// the next [`compact_step`](crate::db::Db::compact_step) abandons
    /// the job, as it does after a quantum that failed, and returns
    /// [`Progress::Done`]. What the job committed stays. An idle scratch
    /// is left idle.
    pub const fn abandon(&mut self) {
        if !matches!(self.state, State::Idle) {
            self.state = State::Failed;
        }
    }

    /// Starts the coverage stream over every input's range-tombstone
    /// section. Call once per job, after the inputs and targets are set;
    /// `has_rdels` is whether any of them has a section.
    pub(crate) fn start_cover(&mut self, has_rdels: bool) {
        self.cover = RdelMerger::new(
            &self.inputs[..self.n_src],
            0,
            self.n_tgt > 0,
            false,
            self.oldest_snapshot,
        );
        self.cover_state = if has_rdels {
            CoverState::Pull
        } else {
            CoverState::Done
        };
        self.n_active = 0;
        self.key_cover = 0;
        self.n_inexact = 0;
        self.share_n = 0;
        self.share_bytes = 0;
        self.grp_n = 0;
        self.grp_bytes = 0;
        self.grp_key = KeyBound::EMPTY;
        self.frontier = KeyBound::EMPTY;
    }

    /// Starts counting a new output's range-tombstone share. A tombstone
    /// group the last output could not take carries over (ADR-0048).
    pub(crate) const fn open_share(&mut self) {
        self.share_n = 0;
        self.share_bytes = 0;
        self.frontier = KeyBound::EMPTY;
    }

    /// Upper bound on the blocks of the current output's range-tombstone
    /// section if it ends after `n` counted tombstones of `bytes`
    /// unclipped bytes (ADR-0048). At most `depth` tombstones from before
    /// the output's range reach into it, each a piece of at most
    /// `12 + 2 * KEY_MAX` bytes; at most `depth` reach past its end, and
    /// clipping each there can lengthen its end to at most `KEY_MAX`
    /// bytes. Packed greedily, as the rdel writer packs.
    ///
    /// None in a job that writes mixed tables: they hold no range
    /// tombstone.
    pub(crate) const fn share_blocks(&self, n: u64, bytes: u64) -> u64 {
        if self.writes_mixed() {
            return 0;
        }
        let piece = 12 + 2 * KEY_MAX as u64;
        let total = self
            .rdel_depth
            .saturating_mul(piece + KEY_MAX as u64)
            .saturating_add(bytes);
        let n = n.saturating_add(self.rdel_depth);
        if n == 0 {
            return 0;
        }
        // Job sizes are far below `usize::MAX` on any host this runs on;
        // saturate rather than wrap where they are not (the casts are
        // range-checked).
        #[allow(clippy::cast_possible_truncation)]
        let total = if total > usize::MAX as u64 {
            usize::MAX
        } else {
            total as usize
        };
        #[allow(clippy::cast_possible_truncation)]
        let n = if n > usize::MAX as u64 {
            usize::MAX
        } else {
            n as usize
        };
        sstable::packed_blocks_bound(
            total,
            n,
            12 + 2 * KEY_MAX,
            BLOCK.saturating_sub(sstable::RDEL_TRAILER),
            sstable::MAX_RDEL_PER_BLOCK as usize,
        )
    }

    /// Whether the current output, `extra` more data blocks and a
    /// range-tombstone share of `n` tombstones over `bytes` still fit its
    /// slot with the output's fixed tail.
    const fn share_fits(&self, extra: u64, n: u64, bytes: u64) -> bool {
        self.writer
            .data_blocks()
            .saturating_add(extra)
            .saturating_add(self.share_blocks(n, bytes))
            .saturating_add(self.meta_blocks)
            <= self.slot_blocks
    }

    /// Counts the pending tombstone group into the current output when it
    /// fits (`extra` more data blocks for the closing seal) or the output
    /// holds nothing yet, which makes the group's start the output's
    /// frontier. Otherwise returns `true`: the output ends at its
    /// frontier, and the group carries over to the next one.
    const fn settle_group(&mut self, extra: u64) -> bool {
        if self.grp_n == 0 {
            return false;
        }
        let n = self.share_n + self.grp_n;
        let bytes = self.share_bytes + self.grp_bytes;
        if self.frontier.len != 0 && !self.share_fits(extra, n, bytes) {
            self.split_after = self.frontier;
            return true;
        }
        self.share_n = n;
        self.share_bytes = bytes;
        self.frontier = self.grp_key;
        self.grp_n = 0;
        self.grp_bytes = 0;
        false
    }

    /// Pulls the next merged tombstone into `cover_look`, unless one is
    /// there already. Returns whether one is there.
    async fn look<D: BlockDevice>(
        &mut self,
        device: &D,
        tgt_level: &[TableRef<KEY_MAX>],
    ) -> Result<bool, Error<D::Error>> {
        if self.cover_state == CoverState::Pull {
            let targets = TargetView {
                level: tgt_level,
                ids: &self.tgt[..self.n_tgt],
                retired: self.tgt_retired,
            };
            if self
                .cover
                .next_merged(device, &mut self.raw, &targets)
                .await?
            {
                self.cover_look.copy_from_entry(&self.cover.current_entry());
                self.cover_state = CoverState::Look;
            } else {
                self.cover_state = CoverState::Done;
            }
        }
        Ok(self.cover_state == CoverState::Look)
    }

    /// Takes the tombstone in `cover_look` into the pending group and, when
    /// a key is next, into that key's coverage.
    fn take(&mut self, key: Option<&[u8]>) {
        let l = self.cover_look;
        if self.grp_n == 0 {
            self.grp_key = KeyBound::from_slice(&l.start[..l.start_len]).unwrap_or(KeyBound::EMPTY);
        }
        self.grp_n += 1;
        self.grp_bytes += (12 + l.start_len + l.end_len) as u64;
        self.cover_state = CoverState::Pull;
        if let Some(k) = key {
            self.cover_add(l, k);
        }
    }

    /// Takes the stream's tombstones that start below `key` (all of them
    /// when `key` is `None`: the inputs are exhausted) into groups by
    /// start, and counts each group into the current output while it
    /// fits. Returns `true` when the output must end first, at
    /// [`split_after`](Self::split_after); the tombstones not yet taken
    /// all start past it.
    async fn share_gap<D: BlockDevice>(
        &mut self,
        device: &D,
        tgt_level: &[TableRef<KEY_MAX>],
        key: Option<&[u8]>,
    ) -> Result<bool, Error<D::Error>> {
        if let Some(k) = key {
            self.cover_prune(k);
        }
        while self.look(device, tgt_level).await? {
            let l = self.cover_look;
            let start = &l.start[..l.start_len];
            if key.is_some_and(|k| start >= k) {
                break;
            }
            if self.grp_n > 0 && start != self.grp_key.as_slice() {
                // A new start: the pending group is whole.
                if self.settle_group(1) {
                    return Ok(true);
                }
            }
            self.take(key);
        }
        // The pending group below `key` is whole too.
        Ok(self.grp_n > 0
            && key.is_none_or(|k| self.grp_key.as_slice() < k)
            && self.settle_group(1))
    }

    /// Takes the stream's tombstones that start at `key` into the pending
    /// group: they go with the key, into one output.
    async fn share_at<D: BlockDevice>(
        &mut self,
        device: &D,
        tgt_level: &[TableRef<KEY_MAX>],
        key: &[u8],
    ) -> Result<(), Error<D::Error>> {
        while self.look(device, tgt_level).await? {
            if &self.cover_look.start[..self.cover_look.start_len] != key {
                break;
            }
            self.take(Some(key));
        }
        Ok(())
    }

    /// Records that the active set let go, at key `from`, of a tombstone
    /// ending at `to`: versions it hides in `[from, to)` may have been
    /// kept. Calls come in key order, so a range that meets the last one
    /// extends it, and one that does not fit widens the last to reach it.
    /// (Takes the fields, not `self`: the caller holds a borrow of the
    /// targets.)
    fn evict(
        inexact: &mut [(KeyBound<KEY_MAX>, KeyBound<KEY_MAX>); INEXACT_RANGES],
        n: &mut usize,
        from: &[u8],
        to: &[u8],
    ) {
        let (Some(from), Some(to)) = (KeyBound::from_slice(from), KeyBound::from_slice(to)) else {
            // Keys and ends are at most `KEY_MAX` bytes: unreachable.
            // Stay sound anyway: everything is inexact.
            inexact[0] = (KeyBound::EMPTY, KeyBound::EMPTY);
            *n = usize::MAX;
            return;
        };
        if *n == usize::MAX {
            return;
        }
        if *n > 0 && (*n == INEXACT_RANGES || from.as_slice() <= inexact[*n - 1].1.as_slice()) {
            let last = &mut inexact[*n - 1].1;
            if to.as_slice() > last.as_slice() {
                *last = to;
            }
        } else {
            inexact[*n] = (from, to);
            *n += 1;
        }
    }

    /// Drops the tracked tombstones that end at or below `key`: they cover
    /// nothing from there on.
    fn cover_prune(&mut self, key: &[u8]) {
        let mut i = 0;
        while i < self.n_active {
            if self.active[i].end[..self.active[i].end_len] <= *key {
                self.n_active -= 1;
                self.active[i] = self.active[self.n_active];
            } else {
                i += 1;
            }
        }
    }

    /// Tracks tombstone `r`, which starts at or below `key`, for the
    /// coverage of `key` and the keys after it.
    fn cover_add(&mut self, r: OwnedRdel<KEY_MAX>, key: &[u8]) {
        if r.seq >= self.oldest_snapshot || r.end[..r.end_len] <= *key {
            // Some snapshot cannot see it, or it ends before the key.
            return;
        }
        let r_end = &r.end[..r.end_len];
        if self.active[..self.n_active]
            .iter()
            .any(|a| a.seq >= r.seq && a.end[..a.end_len] >= *r_end)
        {
            return;
        }
        let mut i = 0;
        while i < self.n_active {
            let a = &self.active[i];
            if a.seq <= r.seq && a.end[..a.end_len] <= *r_end {
                self.n_active -= 1;
                self.active[i] = self.active[self.n_active];
            } else {
                i += 1;
            }
        }
        if self.n_active < COVER_ACTIVE {
            self.active[self.n_active] = r;
            self.n_active += 1;
        } else {
            // Too many at once: keep the newest (dropping hidden
            // versions stays sound for any subset) and let the oldest
            // go; the outputs it reaches keep their tombstones.
            let mut min = 0;
            for j in 1..COVER_ACTIVE {
                if self.active[j].seq < self.active[min].seq {
                    min = j;
                }
            }
            if r.seq > self.active[min].seq {
                let old = self.active[min];
                self.active[min] = r;
                Self::evict(
                    &mut self.inexact,
                    &mut self.n_inexact,
                    key,
                    &old.end[..old.end_len],
                );
            } else {
                Self::evict(&mut self.inexact, &mut self.n_inexact, key, r_end);
            }
        }
    }

    /// The highest sequence of a tombstone every reader sees that covers
    /// [`key`](Self::key) (`0`: none). `share_gap` and `share_at` took
    /// every tombstone starting at or below the key from the stream, and
    /// pruned those ending at or below it, before the key was admitted.
    /// An output that ends before a key leaves only tombstones starting
    /// past its last key in the stream, so an input whose whole range lies
    /// behind a committed output was read to its end while it was still
    /// live: the stream never touches a retired input's blocks.
    fn cover_key(&self) -> u64 {
        let mut cover = 0;
        for r in &self.active[..self.n_active] {
            cover = cover.max(r.seq);
        }
        cover
    }

    /// Cursors the merge reads: one per source, plus the concatenating
    /// target cursor when the job has targets.
    pub(crate) const fn n_cursors(&self) -> usize {
        self.n_src + if self.n_tgt > 0 { 1 } else { 0 }
    }

    /// Loads the next target that has point entries into the concatenating
    /// cursor, or parks it exhausted after the last target. Range-only
    /// targets have no data blocks and are skipped (their range tombstones
    /// reach the outputs through the rdel merge).
    ///
    /// `tgt_level` is the target level's live refs; the job's targets are
    /// found in it by id.
    pub(crate) async fn open_next_target<D: BlockDevice>(
        &mut self,
        device: &D,
        tgt_level: &[TableRef<KEY_MAX>],
    ) -> Result<(), Error<D::Error>> {
        let ci = self.n_src;
        loop {
            if self.tgt_open >= self.n_tgt {
                // A job with no targets may use every cursor for its
                // sources (a bottom rewrite): then there is no target
                // cursor to park.
                if let Some(c) = self.cursors.get_mut(ci) {
                    c.live = false;
                }
                return Ok(());
            }
            let id = self.tgt[self.tgt_open];
            let tref = tgt_level
                .iter()
                .find(|t| t.id == id)
                .copied()
                .ok_or(Error::CorruptManifest)?;
            self.tgt_open += 1;
            init_cursor(device, &mut self.raw, &tref, &mut self.cursors[ci]).await?;
            if self.cursors[ci].live {
                return Ok(());
            }
        }
    }

    /// Advances input cursor `ci` past its head; the concatenating target
    /// cursor rolls over to the next target when its table runs out.
    async fn advance_input<D: BlockDevice>(
        &mut self,
        device: &D,
        ci: usize,
        tgt_level: &[TableRef<KEY_MAX>],
    ) -> Result<(), Error<D::Error>> {
        if !advance_cursor(device, &mut self.raw, &mut self.cursors[ci]).await? && ci == self.n_src
        {
            self.open_next_target(device, tgt_level).await?;
        }
        Ok(())
    }

    /// Whether the current output should end before the next key starts.
    /// Outputs end only at key boundaries, so every key's versions land in
    /// one table and the outputs stay disjoint. A key emits at most one
    /// version per threshold (live view plus each snapshot), each push
    /// seals at most one block, and closing the output seals one more — so
    /// the output ends while that worst case still fits both its data
    /// budget and its one-block index.
    const fn should_split(&mut self) -> bool {
        // An output that holds nothing cannot end; one whose only items
        // are tombstones ends after the last of them.
        if self.frontier.len == 0 {
            return false;
        }
        self.split_after = self.frontier;
        if !self.share_fits(
            self.split_margin,
            self.share_n + self.grp_n,
            self.share_bytes + self.grp_bytes,
        ) {
            return true;
        }
        // Every seal adds one index entry of `18 + key` bytes, and at
        // most 2 to the index's trailer (`index_len` counts the trailer
        // as it stands).
        // The room stops where a `u16` stride offset does (ADR-0045).
        let index_room = sstable::index_room::<BLOCK>();
        // `split_margin` is a handful of blocks: the narrowing is exact.
        #[allow(clippy::cast_possible_truncation)]
        let index_need = self.split_margin as usize * (18 + KEY_MAX + 2);
        self.writer.index_len() + index_need > index_room
    }

    /// Blocks one key can still need in the output, its closing seal
    /// included. A key emits at most one version per threshold (the live
    /// view plus each of `n_snapshots` snapshots), each at most
    /// `ENTRY_HEADER + KEY_MAX + VAL_MAX + 8` bytes (the 8: a TTL expiry).
    /// The first push may seal the block already in progress; after that a
    /// block seals only once it holds more than a block's room minus one
    /// entry, so `v` versions seal at most `1 + v * entry / min_fill`
    /// blocks — then the output's closing seal.
    pub(crate) const fn key_run_blocks(n_snapshots: usize) -> u64 {
        Self::run_blocks(n_snapshots, 0)
    }

    /// [`key_run_blocks`](Self::key_run_blocks) in a mixed table, whose
    /// entries end in their origins.
    pub(crate) const fn mixed_run_blocks(n_snapshots: usize) -> u64 {
        Self::run_blocks(n_snapshots, sstable::ORIGIN_LEN)
    }

    const fn run_blocks(n_snapshots: usize, origin: usize) -> u64 {
        let versions = 1 + n_snapshots;
        let entry = sstable::ENTRY_HEADER + KEY_MAX + VAL_MAX + 8 + origin;
        let room = sstable::data_room::<BLOCK>();
        let seals = if room > entry {
            1 + versions * entry / (room - entry + 1)
        } else {
            versions
        };
        // A handful of blocks: the widening is exact.
        (seals + 1) as u64
    }

    /// Index of the live cursor on the minimum key, or `COMPACTION_KMAX`
    /// when every cursor is exhausted. At most `COMPACTION_KMAX` cursors,
    /// so a linear scan is trivially bounded — and unlike a heap it cannot
    /// hold stale entries for exhausted cursors.
    fn min_key_cursor(cursors: &[Cursor<BLOCK, KEY_MAX, VAL_MAX>]) -> usize {
        let mut best = COMPACTION_KMAX;
        for (ci, c) in cursors.iter().enumerate() {
            if !c.live {
                continue;
            }
            if best == COMPACTION_KMAX
                || c.key[..c.key_len] < cursors[best].key[..cursors[best].key_len]
            {
                best = ci;
            }
        }
        best
    }

    /// Index of the highest-sequence cursor tied on `best`'s key. Each
    /// cursor sits at its table's version-run start and runs are
    /// newest-first, so the head is the newest version not yet processed
    /// for this key.
    fn head_cursor(cursors: &[Cursor<BLOCK, KEY_MAX, VAL_MAX>], best: usize) -> usize {
        let mut head = best;
        let bkey = &cursors[best].key[..cursors[best].key_len];
        for (ci, c) in cursors.iter().enumerate() {
            if c.live && ci != best && &c.key[..c.key_len] == bkey && c.seq > cursors[head].seq {
                head = ci;
            }
        }
        head
    }

    /// Whether the job writes mixed tables (ADR-0092).
    pub(crate) const fn writes_mixed(&self) -> bool {
        self.job_node == MIXED_NODE
    }

    /// Whether the job mixes the bottom tables of several nodes: sources
    /// of any node, targets and outputs mixed, all in the bottom level
    /// (ADR-0092). It runs alone.
    pub(crate) fn mixes(&self) -> bool {
        self.writes_mixed() && self.inputs[..self.n_src].iter().any(|i| !i.tref.is_mixed())
    }

    /// Which node's versions of the key at cursor `best` a mixed table
    /// keeps, as the cursor on that node's newest one; `None` when that is
    /// the range tombstone `cover` (its origin and sequence), which hides
    /// the whole key. The rule is the read's (ADR-0094,
    /// [`model_node_winner`]): of each node the newest version counts, and
    /// of those the greatest `(wall, node)` wins. Every cursor sits at the
    /// start of its run, which is one node's, newest first.
    ///
    /// [`model_node_winner`]: crate::model::model_node_winner
    fn node_winner(
        cursors: &[Cursor<BLOCK, KEY_MAX, VAL_MAX>],
        best: usize,
        cover: Option<(Origin, u64)>,
    ) -> Option<usize> {
        let bkey = &cursors[best].key[..cursors[best].key_len];
        let tied = || {
            cursors
                .iter()
                .enumerate()
                .filter(|(_, c)| c.live && &c.key[..c.key_len] == bkey)
        };
        let rank = |c: &Cursor<BLOCK, KEY_MAX, VAL_MAX>| (c.origin.wall, c.origin.node);
        let mut win: Option<usize> = None;
        for (ci, c) in tied() {
            // Sequence 0 is reserved and never wins.
            let newest = c.seq != 0
                && tied().all(|(_, u)| u.origin.node != c.origin.node || u.seq <= c.seq)
                && cover.is_none_or(|(o, seq)| o.node != c.origin.node || seq < c.seq);
            if newest && win.is_none_or(|w| rank(c) > rank(&cursors[w])) {
                win = Some(ci);
            }
        }
        let hides = |(o, seq): (Origin, u64)| {
            tied().all(|(_, c)| c.origin.node != o.node || c.seq < seq)
                && win.is_none_or(|w| (o.wall, o.node) > rank(&cursors[w]))
        };
        if cover.is_some_and(hides) {
            return None;
        }
        Some(win.unwrap_or(best))
    }

    /// Whether some reader may see another winner than the live view does
    /// for the key at cursor `best`: several nodes wrote it, `cover`
    /// counted, and a live snapshot cannot see all of their versions.
    fn winner_varies(&self, best: usize, cover: Option<(Origin, u64)>) -> bool {
        let b = &self.cursors[best];
        let tied = || {
            self.cursors[..self.n_cursors()]
                .iter()
                .filter(|c| c.live && c.key[..c.key_len] == b.key[..b.key_len])
        };
        let several = tied().any(|c| c.origin.node != b.origin.node)
            || cover.is_some_and(|(o, _)| o.node != b.origin.node);
        self.n_snapshots > 0 && several && tied().any(|c| c.seq > self.oldest_snapshot)
    }

    /// Whether dropping all but the winner `win` for the key at cursor
    /// `best` could drop a version of the store's own node that an older
    /// one in the memtable is waiting behind. The memtable's outranks
    /// every other node's version, so it would come out.
    fn uncovers_memtable(&self, best: usize, win: Option<usize>) -> bool {
        let b = &self.cursors[best];
        win.is_none_or(|w| self.cursors[w].origin.node != self.own_node)
            && self.cursors[..self.n_cursors()].iter().any(|c| {
                c.live
                    && c.key[..c.key_len] == b.key[..b.key_len]
                    && c.origin.node == self.own_node
                    && c.seq > self.outside_same_min
            })
    }

    /// The origin and sequence of the newest range tombstone that hides
    /// older versions of the key at cursor `best` in a job that writes
    /// mixed tables. One source at most has range tombstones, all older
    /// than every live snapshot ([`Db::mix_select`]).
    ///
    /// The job's outputs hold no range tombstone, so unlike
    /// [`cover_key`](Self::cover_key) this must not miss one: where the
    /// stream may have lost track, it reads the source's section.
    ///
    /// [`Db::mix_select`]: crate::db::Db
    async fn mixed_cover<D: BlockDevice>(
        &mut self,
        device: &D,
        best: usize,
    ) -> Result<Option<(Origin, u64)>, Error<D::Error>> {
        let live = |i: &usize| self.src_retired & (1u8 << *i) == 0;
        let Some(t) = (0..self.n_src)
            .filter(live)
            .map(|i| &self.inputs[i].tref)
            .find(|t| t.rdel_blocks > 0)
        else {
            return Ok(None);
        };
        let c = &self.cursors[best];
        let key = &c.key[..c.key_len];
        let lost = self.n_inexact == usize::MAX
            || self.inexact[..self.n_inexact.min(INEXACT_RANGES)]
                .iter()
                .any(|(a, b)| a.as_slice() <= key && key < b.as_slice());
        let seq = if lost {
            let first = t.rdel_first().ok_or(Error::CorruptManifest)?;
            sstable::covering_rdel_seq_in(
                device,
                None,
                t.id,
                &mut self.raw,
                first,
                t.rdel_blocks,
                key,
                u64::MAX,
            )
            .await?
            .unwrap_or(0)
        } else {
            self.cover_key()
        };
        let origin = Origin {
            node: t.node_id,
            wall: t.seal_wall,
        };
        Ok((seq > 0).then_some((origin, seq)))
    }

    /// [`head_cursor`](Self::head_cursor) for a key whose versions of node
    /// `node` are kept: those first, then any other's, to be passed over.
    fn head_cursor_of(
        cursors: &[Cursor<BLOCK, KEY_MAX, VAL_MAX>],
        best: usize,
        node: u32,
    ) -> usize {
        let mut head = best;
        let bkey = &cursors[best].key[..cursors[best].key_len];
        let rank = |c: &Cursor<BLOCK, KEY_MAX, VAL_MAX>| (c.origin.node == node, c.seq);
        for (ci, c) in cursors.iter().enumerate() {
            if c.live && &c.key[..c.key_len] == bkey && rank(c) > rank(&cursors[head]) {
                head = ci;
            }
        }
        head
    }

    /// Whether the output must end before the new key at cursor `best`:
    /// the tombstones before the key, then the key with the tombstones
    /// that start at it, must fit the output with the key's worst case
    /// (ADR-0048).
    async fn splits_before<D: BlockDevice>(
        &mut self,
        device: &D,
        tgt_level: &[TableRef<KEY_MAX>],
        best: usize,
    ) -> Result<bool, Error<D::Error>> {
        let hkey_len = self.cursors[best].key_len;
        let mut bkey = [0u8; KEY_MAX];
        bkey[..hkey_len].copy_from_slice(&self.cursors[best].key[..hkey_len]);
        let split = self
            .share_gap(device, tgt_level, Some(&bkey[..hkey_len]))
            .await?
            || {
                self.share_at(device, tgt_level, &bkey[..hkey_len]).await?;
                self.should_split()
            };
        if split {
            // Nothing of the new key was consumed; the next call starts it
            // afresh in the next output, with the tombstones taken for it.
            self.key_state = KeyState::Idle;
        }
        Ok(split)
    }

    /// One bounded merge quantum: pushes merged entries into the current
    /// output table until one output block seals ([`MergeOutcome::More`]),
    /// the output is full at a key boundary ([`MergeOutcome::Split`]: the
    /// caller seals it, commits progress, and opens the next output; the
    /// next key is not consumed), or every input is exhausted
    /// ([`MergeOutcome::Exhausted`]).
    ///
    /// Each key's versions surface newest-first, one per loop iteration:
    /// the iteration's head (highest sequence among the cursors tied on
    /// the minimum key) is emitted exactly when an unserved threshold —
    /// the live view, then each snapshot, descending — covers it. That
    /// emission then serves every threshold the version satisfies, which
    /// is precisely the keep-set: the newest version plus the newest
    /// version at or below each snapshot. A sealed block may interrupt a
    /// key mid-versions; the per-key state resumes it exactly.
    ///
    /// `manifest` gives the target level's live refs, for the
    /// concatenating target cursor, and the job's foreign tables.
    ///
    /// # Errors
    ///
    /// [`Error::CorruptBlock`] on a torn input block (compaction must never
    /// silently drop entries), [`Error::TableTooLarge`] when an entry cannot fit
    /// in an empty output block, [`Error::RegionFull`] when a job that mixes
    /// nodes meets a key two of them wrote while a snapshot is live, or
    /// [`Error::Device`] on I/O failure.
    #[allow(clippy::too_many_lines)] // one key, start to end: its state resumes here
    pub(crate) async fn merge_step<D: BlockDevice, const LEVELS: usize, const TABLES: usize>(
        &mut self,
        device: &mut D,
        manifest: &Manifest<LEVELS, TABLES, KEY_MAX>,
    ) -> Result<MergeOutcome, Error<D::Error>> {
        let tgt_level = manifest.level(self.target_level).unwrap_or(&[]);
        let n = self.n_cursors();
        loop {
            let best = Self::min_key_cursor(&self.cursors[..n]);
            if best == COMPACTION_KMAX {
                self.key_state = KeyState::Idle;
                // The tombstones past the last key go to the last output,
                // or to more outputs when they do not fit one (ADR-0048).
                if self.share_gap(&*device, tgt_level, None).await? {
                    return Ok(MergeOutcome::Split);
                }
                return Ok(MergeOutcome::Exhausted);
            }
            let mut head = if self.writes_mixed() {
                Self::head_cursor_of(&self.cursors[..n], best, self.key_node)
            } else {
                Self::head_cursor(&self.cursors[..n], best)
            };
            // New key: (re)start the per-key threshold state. After a
            // mid-key seal the bytes match and the served flags resume the
            // key exactly where it stopped.
            let hkey_len = self.cursors[best].key_len;
            if self.key_state == KeyState::Idle
                || self.key_len != hkey_len
                || self.key[..hkey_len] != self.cursors[best].key[..hkey_len]
            {
                if self.splits_before(&*device, tgt_level, best).await? {
                    return Ok(MergeOutcome::Split);
                }
                let mut key_cover = self.cover_key();
                let mut hidden = false;
                if self.writes_mixed() {
                    let cover = self.mixed_cover(&*device, best).await?;
                    // One node's versions of a key go in a mixed table. A
                    // reader that cannot see them all may need another's:
                    // the job waits until no such snapshot is live
                    // (ADR-0092).
                    if self.winner_varies(best, cover) {
                        return Err(Error::RegionFull);
                    }
                    let win = Self::node_winner(&self.cursors[..n], best, cover);
                    if self.uncovers_memtable(best, win) {
                        return Err(Error::RegionFull);
                    }
                    hidden = win.is_none();
                    head = win.unwrap_or(best);
                    self.key_node = self.cursors[head].origin.node;
                    // Another node's tombstone hides all or nothing.
                    key_cover = cover
                        .filter(|(o, _)| o.node == self.key_node)
                        .map_or(0, |(_, seq)| seq);
                }
                // Decided before the key's state changes: a step dropped
                // at a device wait in here starts the key afresh.
                let drops = hidden
                    || (self.may_drop_key(head)
                        && (self.foreign_clear()
                            || !self.foreign_holds(&*device, manifest, best).await?));
                // The key goes in this output, whole: so do the
                // tombstones that start at it.
                self.share_n += self.grp_n;
                self.share_bytes += self.grp_bytes;
                self.grp_n = 0;
                self.grp_bytes = 0;
                self.frontier = KeyBound::from_slice(&self.cursors[best].key[..hkey_len])
                    .unwrap_or(KeyBound::EMPTY);
                self.key[..hkey_len].copy_from_slice(&self.cursors[best].key[..hkey_len]);
                self.key_len = hkey_len;
                self.key_state = KeyState::Merging;
                self.served = [false; MAX_SNAPSHOTS + 1];
                if drops {
                    self.key_state = KeyState::Dropping;
                }
                self.key_cover = key_cover;
            }
            let (seq, tombstone, val_len, expire_at) = {
                let c = &self.cursors[head];
                (c.seq, c.tombstone, c.val_len, c.expire_at)
            };
            // TTL purge: an emitted value already expired as of
            // `purge_before` becomes a point tombstone at the same
            // sequence — never silently dropped. Dropping it would
            // resurrect the older version beneath it at snapshot reads
            // (the expired version can be some snapshot's newest visible
            // version, and only its presence — or a tombstone at its
            // sequence — keeps that read at absent). The drop check above
            // already treated it as a tombstone, so the existing
            // threshold/bottommost machinery keeps or drops it exactly as
            // if the caller had deleted the key. `purge_before == 0`
            // disables the purge. Surviving values carry their `expire_at`
            // through to the output table.
            let purged = !tombstone && expire_at != 0 && expire_at <= self.purge_before;
            // The head is emitted when some unserved threshold covers it:
            // threshold 0 is the live view, the rest are the snapshots.
            // A version below a tombstone every reader sees is hidden from
            // all of them: dropped, serving no threshold.
            // So is another node's version than the one a mixed table keeps.
            let origin = self.cursors[head].origin;
            let hidden =
                seq < self.key_cover || (self.writes_mixed() && origin.node != self.key_node);
            let mut emit = false;
            if self.key_state != KeyState::Dropping && !hidden {
                let mut ti = 0;
                while ti < 1 + self.n_snapshots {
                    let th = if ti == 0 {
                        u64::MAX
                    } else {
                        self.snapshots[ti - 1]
                    };
                    if !self.served[ti] && seq <= th {
                        emit = true;
                        break;
                    }
                    ti += 1;
                }
            }
            if emit {
                let sealed = {
                    let c = &self.cursors[head];
                    let e = SstEntry {
                        key: &c.key[..c.key_len],
                        val: if purged { &[] } else { &c.val[..val_len] },
                        seq,
                        tombstone: tombstone || purged,
                        expire_at: if tombstone || purged { 0 } else { expire_at },
                    };
                    // The physical-read scratch is idle while the
                    // writer seals: it stages the compressed stream.
                    let mut cs = match self.output_blocks {
                        OutputBlocks::Compressed => Some(Compressor {
                            scratch: &mut self.compress,
                            out: &mut self.raw,
                        }),
                        OutputBlocks::Raw => None,
                    };
                    let origin = (self.job_node == MIXED_NODE).then_some(origin);
                    self.writer
                        .push_from(device, e, origin, cs.as_mut())
                        .await?
                };
                // The emitted version is the newest at or below every
                // threshold it satisfies (versions surface newest-first),
                // so it serves all of them at once.
                let mut ti = 0;
                while ti < 1 + self.n_snapshots {
                    let th = if ti == 0 {
                        u64::MAX
                    } else {
                        self.snapshots[ti - 1]
                    };
                    if seq <= th {
                        self.served[ti] = true;
                    }
                    ti += 1;
                }
                self.advance_input(&*device, head, tgt_level).await?;
                if sealed == PushOutcome::BlockSealed {
                    return Ok(MergeOutcome::More);
                }
            } else {
                // Skipped (or the key is dropped): this version serves no
                // threshold. Only the head advances — a tied cursor parked
                // on an older version may still serve a smaller threshold
                // on a later iteration.
                self.advance_input(&*device, head, tgt_level).await?;
            }
        }
    }

    /// The bottommost tombstone drop, decided on a key's newest version
    /// (the `head` cursor). Dropping the whole key is safe exactly when:
    ///
    /// - the output is bottommost for the job's range and the head is a
    ///   tombstone (or a value the TTL purge will turn into one, so the
    ///   drop matches a caller-issued delete exactly);
    /// - the tombstone predates every live snapshot — then each
    ///   snapshot's visible version is the tombstone itself, the keep-set
    ///   is just it, and deletion is observationally identical to absence;
    /// - nothing outside the job can hold an older version it hides. This
    ///   checks the outside tables of the job's own node, by sequence
    ///   number. The caller checks the foreign ones, which compare
    ///   `(seal_wall, node_id)` under the replica merge rule: all at once
    ///   ([`foreign_clear`](Self::foreign_clear)), or else by whether an
    ///   older one holds the key ([`foreign_holds`](Self::foreign_holds)).
    ///
    /// Inputs holding older versions of the key are no hazard: the
    /// progress commit that makes this output live also retires, or
    /// narrows past the key, every input that reaches it.
    const fn may_drop_key(&self, head: usize) -> bool {
        let c = &self.cursors[head];
        let effective_tombstone =
            c.tombstone || (c.expire_at != 0 && c.expire_at <= self.purge_before);
        self.bottommost
            && effective_tombstone
            && c.seq < self.oldest_snapshot
            // In a mixed job this is the memtable's, which is the store's
            // own node's; it looks for the key in every table outside.
            && (c.seq < self.outside_same_min
                || (self.writes_mixed() && c.origin.node != self.own_node))
    }

    /// Whether every foreign table over the job's range is newer than the
    /// job's tombstones, which then hide nothing in any of them.
    pub(crate) const fn foreign_clear(&self) -> bool {
        // `(job_drop_wall, job_node) < (w, n)` spelled out: tuple `<` is
        // not const.
        let (w, n) = self.outside_foreign_min;
        self.job_drop_wall < w || (self.job_drop_wall == w && self.job_node < n)
    }

    /// Whether an older foreign table holds, or may hold, the key at
    /// cursor `best`.
    async fn foreign_holds<D: BlockDevice, const LEVELS: usize, const TABLES: usize>(
        &mut self,
        device: &D,
        manifest: &Manifest<LEVELS, TABLES, KEY_MAX>,
        best: usize,
    ) -> Result<bool, Error<D::Error>> {
        let n = self.n_cursors();
        let (merging, spare) = self.cursors.split_at_mut(n);
        let mut foreign = ForeignTables {
            ids: &self.tgt[self.n_tgt..self.n_tgt + self.n_foreign],
            cursors: spare,
            probed: &mut self.probed[n..],
        };
        let c = &merging[best];
        foreign
            .hold(device, manifest, &mut self.raw, &c.key[..c.key_len], None)
            .await
    }
}

/// The older foreign tables of a job, asked whether they hold a key a
/// tombstone covers (ADR-0070).
///
/// Each question seeks one table with a cursor the merge leaves idle, and
/// the cursor stays there: questions come in ascending key order, so its
/// head answers every later one up to that key with no I/O, and a table
/// is read at most once through. More tables than spare cursors share
/// them, at a seek each time one changes tables.
pub(crate) struct ForeignTables<'a, const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize>
{
    /// The tables' ids. None: the merge may not look, and `hold` says so
    /// by answering `true`.
    pub(crate) ids: &'a [u32],
    pub(crate) cursors: &'a mut [Cursor<BLOCK, KEY_MAX, VAL_MAX>],
    /// The table each of `cursors` is positioned in.
    pub(crate) probed: &'a mut [Option<u32>],
}

impl<const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    ForeignTables<'_, BLOCK, KEY_MAX, VAL_MAX>
{
    /// Whether some table holds a live entry in `[lo, hi)`, or at `lo`
    /// itself when `hi` is `None`. `true` too where it cannot tell: the
    /// merge may not look, no cursor is spare, or a table is gone. `lo`
    /// must not go down between calls that share cursor positions.
    pub(crate) async fn hold<D: BlockDevice, const LEVELS: usize, const TABLES: usize>(
        &mut self,
        device: &D,
        manifest: &Manifest<LEVELS, TABLES, KEY_MAX>,
        raw: &mut [u8; BLOCK],
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> Result<bool, Error<D::Error>> {
        if self.ids.is_empty() {
            return Ok(true);
        }
        let reached = |k: &[u8]| hi.map_or(k <= lo, |hi| k < hi);
        for (i, &id) in self.ids.iter().enumerate() {
            let Some(t) = manifest.find_table(id) else {
                return Ok(true);
            };
            if t.last_key.as_slice() < lo || !reached(t.first_key.as_slice()) {
                continue;
            }
            // No cursor to spare: assume the worst.
            let Some(at) = i.checked_rem(self.cursors.len()) else {
                return Ok(true);
            };
            let (Some(cur), Some(probed)) = (self.cursors.get_mut(at), self.probed.get_mut(at))
            else {
                return Ok(true);
            };
            seek_forward(device, raw, t, cur, probed, lo).await?;
            if cur.live && reached(&cur.key[..cur.key_len]) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Parks `cur` on the first live entry of `t` at or above `lo`, or
/// exhausts it. `probed` names the table `cur` is in; a cursor already in
/// `t` is at or below that entry, or is exhausted. It moves within its
/// block, and past the block it seeks through the index.
async fn seek_forward<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
>(
    device: &D,
    raw: &mut [u8; BLOCK],
    t: &TableRef<KEY_MAX>,
    cur: &mut Cursor<BLOCK, KEY_MAX, VAL_MAX>,
    probed: &mut Option<u32>,
    lo: &[u8],
) -> Result<(), Error<D::Error>> {
    if *probed == Some(t.id) {
        loop {
            if !cur.live || &cur.key[..cur.key_len] >= lo {
                return Ok(());
            }
            if cur.next >= cur.rstart || !parse_head_at(cur, cur.next)? {
                break;
            }
        }
    }
    // Unset until the seek is done: one dropped at a device wait leaves
    // the cursor half set.
    *probed = None;
    let mut from = *t;
    from.first_key = from
        .first_key
        .max(KeyBound::from_slice(lo).unwrap_or(KeyBound::EMPTY));
    init_cursor(device, raw, &from, cur).await?;
    *probed = Some(t.id);
    Ok(())
}

/// True when the two key ranges share at least one key.
pub(crate) fn ranges_overlap<const KEY_MAX: usize>(
    a_first: KeyBound<KEY_MAX>,
    a_last: KeyBound<KEY_MAX>,
    b_first: KeyBound<KEY_MAX>,
    b_last: KeyBound<KEY_MAX>,
) -> bool {
    a_first.as_slice() <= b_last.as_slice() && b_first.as_slice() <= a_last.as_slice()
}

/// The job's remaining target tables for a range-tombstone merge pass: the
/// target level's live refs plus the ids to read, in key order. Targets
/// are disjoint and sorted, so their rdel sections concatenate into one
/// sorted stream (every start in one table precedes every start in the
/// next) and one merge head reads them all.
pub(crate) struct TargetView<'a, const KEY_MAX: usize> {
    pub(crate) level: &'a [TableRef<KEY_MAX>],
    pub(crate) ids: &'a [u32],
    /// `ids[..retired]` were retired by the job's commits: they may be
    /// gone from the level. A stream that runs ahead of the commits
    /// (coverage, the output share) has taken every tombstone of theirs
    /// it needs, so one that is gone reads as an empty section.
    pub(crate) retired: usize,
}

impl<const KEY_MAX: usize> TargetView<'_, KEY_MAX> {
    /// The rdel section `(first block, blocks, live lower bound)` of
    /// target `i`, `None` past the last target. A target missing from the
    /// level, or too short for its sections, is a corrupt manifest.
    fn section<E>(&self, i: usize) -> Option<Result<(u64, u32, KeyBound<KEY_MAX>), Error<E>>> {
        let id = *self.ids.get(i)?;
        let Some(t) = self.level.iter().find(|t| t.id == id) else {
            if i < self.retired {
                return Some(Ok((0, 0, KeyBound::EMPTY)));
            }
            return Some(Err(Error::CorruptManifest));
        };
        Some(
            t.rdel_first()
                .map(|first| (first, t.rdel_blocks, t.first_key))
                .ok_or(Error::CorruptManifest),
        )
    }
}

/// Folded bounds of one compaction's output range-tombstone section, for
/// the output [`TableRef`](crate::manifest::TableRef).
pub(crate) struct RdelStats<const KEY_MAX: usize> {
    pub(crate) first: KeyBound<KEY_MAX>,
    pub(crate) last: KeyBound<KEY_MAX>,
    pub(crate) max_seq: u64,
    pub(crate) min_seq: u64,
}

impl<const KEY_MAX: usize> RdelStats<KEY_MAX> {
    pub(crate) const fn new() -> Self {
        Self {
            first: KeyBound::EMPTY,
            last: KeyBound::EMPTY,
            max_seq: 0,
            min_seq: u64::MAX,
        }
    }

    pub(crate) fn observe<E>(
        &mut self,
        e: &sstable::RdelEntry<'_>,
        id: u64,
    ) -> Result<(), Error<E>> {
        let corrupt = || Error::CorruptBlock { id };
        let start = KeyBound::from_slice(e.start).ok_or_else(corrupt)?;
        let end = KeyBound::from_slice(e.end).ok_or_else(corrupt)?;
        self.first = self.first.min(start);
        // The rdel end is exclusive; storing it as the table's inclusive
        // `last_key` is conservative for pruning (a table starting exactly
        // at `end` never holds a covered key, but treating it as
        // overlapping only skips a prune, never a result).
        self.last = self.last.max(end);
        if e.seq > self.max_seq {
            self.max_seq = e.seq;
        }
        if e.seq < self.min_seq {
            self.min_seq = e.seq;
        }
        Ok(())
    }
}

/// Streams the compaction inputs' range-tombstone sections into one sorted
/// output section: a bounded k-way merge over the inputs' stored rdel
/// sections, each sorted by `start` ascending. Ties on `start` may come in
/// any sequence order: a flush writes them newest first, but compaction
/// clips pieces to its outputs' ranges, and raising several starts to the
/// same lower bound keeps their original, start-ordered sequence. Nothing
/// here relies on the order of ties.
///
/// Per input the merge keeps a read position plus one copied head entry
/// (the shared `raw` block buffer is reused across inputs, so borrowed
/// heads would dangle). Each step takes the minimum head, coalesces it
/// into the pending entry when it shares the pending sequence and
/// overlaps or abuts it (same `seq` means the same logical delete, so the
/// union is exact — this also folds exact duplicates), and otherwise
/// emits the pending entry and starts a new one. Differently-sequenced
/// overlaps are kept as-is: correct, merely uncompacted. A tombstone is
/// dropped only when the output is bottommost and its `seq` is below the
/// oldest snapshot.
///
/// The merge is a pull iterator: [`next_merged`](RdelMerger::next_merged)
/// advances past one emitted entry and reports whether the merger's
/// [`current_entry`](RdelMerger::current_entry) is valid. Driving it twice
/// over the immutable input sections yields the identical entry sequence,
/// which is how compaction counts the section's exact block budget before
/// reserving output space (see [`count_rdel_merge`]).
///
/// Entry parsing is bounded by each block's stored count: the count/CRC
/// trailer is never parsed as entries.
///
/// # Errors
///
/// [`Error::CorruptBlock`] on CRC failure or malformed entries, or
/// [`Error::Device`] on I/O failure.
pub(crate) struct RdelMerger<const KEY_MAX: usize, const HEADS: usize = COMPACTION_KMAX> {
    heads: [RdelHead<KEY_MAX>; HEADS],
    n: usize,
    pending: OwnedRdel<KEY_MAX>,
    has_pending: bool,
    current: OwnedRdel<KEY_MAX>,
    /// The last emitted tombstone. An older identical-range tombstone may
    /// be dropped only when this shadows it with `seq <= oldest_snapshot`
    /// — otherwise a live snapshot between the two sequences would lose
    /// its covering tombstone and resurrect covered keys.
    last_emitted: Option<OwnedRdel<KEY_MAX>>,
    bottommost: bool,
    oldest_snapshot: u64,
}

/// One merge input: its section location, read position, and copied head
/// entry. The concatenating head reads the targets' sections one after
/// another (`next_target` is the next one to open).
#[derive(Clone, Copy)]
struct RdelHead<const KEY_MAX: usize> {
    first_block: u64,
    rdel_blocks: u32,
    /// The table's live lower bound (`first_key`). A table narrowed by a
    /// past job keeps range tombstones below it in its section; that part
    /// is dead to readers, so the head clips every entry to start here and
    /// skips entries ending at or below it.
    lower: KeyBound<KEY_MAX>,
    concat: bool,
    next_target: usize,
    /// Index of the block holding the next entry to parse.
    block: u32,
    /// Byte offset of that entry within its block.
    off: usize,
    /// Entries left in `block` from `off` onward. Zero exactly when `block`
    /// is fresh (just advanced to) or the section is exhausted.
    remaining: usize,
    has_head: bool,
    entry: OwnedRdel<KEY_MAX>,
}

/// An owned range-tombstone entry: `[u8; KEY_MAX]` is `Copy`, so heads and
/// the pending entry move by value without allocation.
#[derive(Clone, Copy)]
struct OwnedRdel<const KEY_MAX: usize> {
    start: [u8; KEY_MAX],
    start_len: usize,
    end: [u8; KEY_MAX],
    end_len: usize,
    seq: u64,
}

impl<const KEY_MAX: usize> OwnedRdel<KEY_MAX> {
    const fn empty() -> Self {
        Self {
            start: [0u8; KEY_MAX],
            start_len: 0,
            end: [0u8; KEY_MAX],
            end_len: 0,
            seq: 0,
        }
    }

    fn copy_from_entry(&mut self, e: &sstable::RdelEntry<'_>) {
        self.start = [0u8; KEY_MAX];
        self.start[..e.start.len()].copy_from_slice(e.start);
        self.start_len = e.start.len();
        self.end = [0u8; KEY_MAX];
        self.end[..e.end.len()].copy_from_slice(e.end);
        self.end_len = e.end.len();
        self.seq = e.seq;
    }

    /// True when `other` names the identical `(start, end)` range.
    fn same_range(&self, other: &Self) -> bool {
        if self.start_len != other.start_len || self.end_len != other.end_len {
            return false;
        }
        // Lengths are equal: compare with the shared length.
        let sl = self.start_len;
        let el = self.end_len;
        self.start[..sl] == other.start[..sl] && self.end[..el] == other.end[..el]
    }
}

impl<const KEY_MAX: usize> RdelHead<KEY_MAX> {
    const fn new(first_block: u64, rdel_blocks: u32, lower: KeyBound<KEY_MAX>) -> Self {
        Self {
            first_block,
            rdel_blocks,
            lower,
            concat: false,
            next_target: 0,
            block: 0,
            off: 0,
            remaining: 0,
            has_head: false,
            entry: OwnedRdel::empty(),
        }
    }
}

/// Merge order: `start` ascending, `seq` descending.
fn rdel_entry_less<const KEY_MAX: usize>(a: &OwnedRdel<KEY_MAX>, b: &OwnedRdel<KEY_MAX>) -> bool {
    match a.start[..a.start_len].cmp(&b.start[..b.start_len]) {
        core::cmp::Ordering::Less => true,
        core::cmp::Ordering::Greater => false,
        core::cmp::Ordering::Equal => a.seq > b.seq,
    }
}

/// Parses the next entry of `head`'s section into its copied head slot.
/// Idempotent: a no-op when the head is already filled or the section is
/// exhausted. The block is re-read on every call — `raw` is shared across
/// inputs — which is sound because sealed `SSTable` blocks are immutable.
async fn fill_rdel_head<D: BlockDevice, const BLOCK: usize, const KEY_MAX: usize>(
    device: &D,
    head: &mut RdelHead<KEY_MAX>,
    raw: &mut [u8; BLOCK],
    targets: &TargetView<'_, KEY_MAX>,
) -> Result<(), Error<D::Error>> {
    if head.has_head {
        return Ok(());
    }
    loop {
        if head.block >= head.rdel_blocks {
            // Section exhausted: the concatenating head moves on to the
            // next target's section; a single-table head is done.
            if !head.concat {
                return Ok(());
            }
            let Some(section) = targets.section(head.next_target) else {
                return Ok(());
            };
            let (first, blocks, lower) = section?;
            head.next_target += 1;
            head.first_block = first;
            head.rdel_blocks = blocks;
            head.lower = lower;
            head.block = 0;
            head.off = 0;
            head.remaining = 0;
            continue;
        }
        let id =
            head.first_block
                .checked_add(u64::from(head.block))
                .ok_or(Error::CorruptBlock {
                    id: head.first_block,
                })?;
        read_block_into(device, id, raw).await?;
        let count = sstable::rdel_block_count::<D::Error, BLOCK>(raw, id)?;
        if count == 0 {
            // Defensive: the writer never seals an empty rdel block, but a
            // zero-count block must not stall the merge.
            head.block += 1;
            head.off = 0;
            head.remaining = 0;
            continue;
        }
        if head.remaining == 0 {
            // Fresh block (invariant: `remaining == 0` only here or when
            // exhausted, which returned above).
            head.remaining = count;
        }
        let (e, next) =
            sstable::rdel_parse_at(&raw[..], head.off).map_err(|()| Error::CorruptBlock { id })?;
        head.off = next;
        head.remaining -= 1;
        if head.remaining == 0 {
            head.block += 1;
            head.off = 0;
        }
        let lower = head.lower.as_slice();
        if e.end <= lower {
            // Wholly below the live bound: dead.
            continue;
        }
        head.entry.copy_from_entry(&sstable::RdelEntry {
            start: if e.start < lower { lower } else { e.start },
            end: e.end,
            seq: e.seq,
        });
        head.has_head = true;
        return Ok(());
    }
}

impl<const KEY_MAX: usize, const HEADS: usize> RdelMerger<KEY_MAX, HEADS> {
    /// A merger over nothing: exhausted from the start.
    pub(crate) const EMPTY: Self = Self {
        heads: [RdelHead::new(0, 0, KeyBound::EMPTY); HEADS],
        n: 0,
        pending: OwnedRdel::empty(),
        has_pending: false,
        current: OwnedRdel::empty(),
        last_emitted: None,
        bottommost: false,
        oldest_snapshot: u64::MAX,
    };

    /// Merges the range-tombstone sections of `sources` (one head each,
    /// skipping those whose bit is set in `retired`) and, when
    /// `with_targets`, of the targets passed to every
    /// [`next_merged`](Self::next_merged) call (one concatenating head).
    /// `bottommost` and `oldest_snapshot` gate the tombstone drop rule.
    pub(crate) fn new(
        sources: &[Input<KEY_MAX>],
        retired: u8,
        with_targets: bool,
        bottommost: bool,
        oldest_snapshot: u64,
    ) -> Self {
        // The concatenating head takes the last slot only when there
        // are targets: a bottom rewrite has none, and every head reads a
        // source (issue #108).
        let n_src = sources.len().min(HEADS - usize::from(with_targets));
        let heads = core::array::from_fn(|i| {
            if i < n_src && retired & (1u8 << i) == 0 {
                let t = &sources[i].tref;
                // A malformed ref (no room for its sections) reads from an
                // impossible base, which surfaces as `CorruptBlock`.
                RdelHead::new(
                    t.rdel_first().unwrap_or(u64::MAX),
                    t.rdel_blocks,
                    t.first_key,
                )
            } else {
                // A retired source's blocks may already hold another
                // table: its head reads nothing.
                let mut h = RdelHead::new(0, 0, KeyBound::EMPTY);
                h.concat = i == n_src && with_targets;
                h
            }
        });
        Self {
            heads,
            n: n_src + usize::from(with_targets),
            pending: OwnedRdel::empty(),
            has_pending: false,
            current: OwnedRdel::empty(),
            last_emitted: None,
            bottommost,
            oldest_snapshot,
        }
    }

    /// Index of the minimum valid head under the merge order, if any.
    fn min_head(&self) -> Option<usize> {
        let mut m: Option<usize> = None;
        for i in 0..self.n {
            if !self.heads[i].has_head {
                continue;
            }
            let is_min =
                m.is_none_or(|j| rdel_entry_less(&self.heads[i].entry, &self.heads[j].entry));
            if is_min {
                m = Some(i);
            }
        }
        m
    }

    /// Moves head `mi` into the pending slot, applying the bottommost drop
    /// rule (a dropped head simply never becomes pending). A tombstone is
    /// droppable only when it is shadowed by the last emitted tombstone:
    /// identical `(start, end)`, a *newer* sequence, and
    /// `seq <= oldest_snapshot`. Then every live snapshot sees the
    /// shadowing tombstone (or a newer one), so the dropped one was never
    /// decisive. Without the shadow gate, dropping a tombstone below the
    /// oldest snapshot would resurrect covered keys at any live snapshot
    /// sitting between the two sequences. The *newer* check matters
    /// because ties on `start` can arrive oldest first (see
    /// [`RdelMerger`]): an identical range emitted earlier is not
    /// necessarily the newer one, and dropping the newer would expose
    /// every version between the two sequences.
    fn set_pending_from_head(&mut self, mi: usize) {
        let e = &self.heads[mi].entry;
        // The shadow gate: the last emitted tombstone must name the
        // identical range, be newer, and be visible to every live
        // snapshot.
        let shadowed = match &self.last_emitted {
            Some(p) => {
                let newer = p.seq > e.seq;
                let visible_to_all = p.seq <= self.oldest_snapshot;
                newer && visible_to_all && p.same_range(e)
            }
            None => false,
        };
        if self.bottommost && e.seq < self.oldest_snapshot && shadowed {
            self.has_pending = false;
        } else {
            self.pending = *e;
            self.has_pending = true;
        }
    }

    /// Advances past one merged entry. Returns `true` when
    /// [`current_entry`](RdelMerger::current_entry) now holds the next
    /// entry of the merged section, `false` when the merge is exhausted.
    ///
    /// # Errors
    ///
    /// [`Error::CorruptBlock`] on CRC failure or malformed entries, or
    /// [`Error::Device`] on I/O failure.
    pub(crate) async fn next_merged<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &D,
        raw: &mut [u8; BLOCK],
        targets: &TargetView<'_, KEY_MAX>,
    ) -> Result<bool, Error<D::Error>> {
        loop {
            for i in 0..self.n {
                if !self.heads[i].has_head {
                    fill_rdel_head(device, &mut self.heads[i], raw, targets).await?;
                }
            }
            let Some(mi) = self.min_head() else {
                if self.has_pending {
                    self.current = self.pending;
                    self.last_emitted = Some(self.pending);
                    self.has_pending = false;
                    return Ok(true);
                }
                return Ok(false);
            };
            let mut emit = false;
            let h = &self.heads[mi].entry;
            let p = &self.pending;
            if self.has_pending && h.seq == p.seq && h.start[..h.start_len] <= p.end[..p.end_len] {
                // Same-sequence overlap or adjacency: coalesce to the
                // union. Merge order is `start` ascending within a `seq`,
                // so `pending.start <= head.start` and only the end can
                // grow. Exact duplicates fold here too.
                if h.end[..h.end_len] > p.end[..p.end_len] {
                    self.pending.end = h.end;
                    self.pending.end_len = h.end_len;
                }
            } else {
                if self.has_pending {
                    self.current = self.pending;
                    self.last_emitted = Some(self.pending);
                    emit = true;
                }
                self.set_pending_from_head(mi);
            }
            self.heads[mi].has_head = false;
            if emit {
                return Ok(true);
            }
        }
    }

    /// The entry produced by the last
    /// [`next_merged`](RdelMerger::next_merged) returning `true`.
    pub(crate) fn current_entry(&self) -> sstable::RdelEntry<'_> {
        sstable::RdelEntry {
            start: &self.current.start[..self.current.start_len],
            end: &self.current.end[..self.current.end_len],
            seq: self.current.seq,
        }
    }
}

/// When a merged range-tombstone piece may leave a bottommost output: it
/// is older than every live snapshot and than anything of its own node
/// outside the job, and it misses every key range where the coverage
/// stream may have lost track of a tombstone (`Compaction::inexact`), so
/// every version of its node it hides was already dropped by the job. The
/// caller checks the foreign tables outside the job.
pub(crate) struct RdelDrop<'a, const KEY_MAX: usize> {
    /// Pieces at or above this sequence stay (`0`: every piece stays):
    /// the lower of the oldest live snapshot and the minimum `min_seq`
    /// over same-node outside tables.
    floor: u64,
    inexact: &'a [(KeyBound<KEY_MAX>, KeyBound<KEY_MAX>)],
}

impl<'a, const KEY_MAX: usize> RdelDrop<'a, KEY_MAX> {
    /// The rule from the job's fields (a free constructor so a caller can
    /// hold other fields of the scratch mutably meanwhile).
    pub(crate) fn new(
        bottommost: bool,
        oldest_snapshot: u64,
        outside_same_min: u64,
        inexact: &'a [(KeyBound<KEY_MAX>, KeyBound<KEY_MAX>); INEXACT_RANGES],
        n_inexact: usize,
    ) -> Self {
        // `usize::MAX`: the stream lost track everywhere.
        let floor = if bottommost && n_inexact != usize::MAX {
            oldest_snapshot.min(outside_same_min)
        } else {
            0
        };
        Self {
            floor,
            inexact: &inexact[..n_inexact.min(INEXACT_RANGES)],
        }
    }

    /// Whether the tombstone piece `[start, end)` at `seq` hides nothing
    /// of its own node any reader can still see.
    pub(crate) fn drops(&self, start: &[u8], end: &[u8], seq: u64) -> bool {
        seq < self.floor
            && self
                .inexact
                .iter()
                .all(|(from, to)| end <= from.as_slice() || to.as_slice() <= start)
    }
}

/// What the dry run of a job's range-tombstone merge found: its overlap
/// depth bounds the pieces that reach into any one output from outside
/// it (see `Compaction::share_blocks`, ADR-0048).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RdelDryRun {
    /// Merged entries.
    pub(crate) entries: u64,
    /// Their encoded bytes, unclipped: `12 + start + end` each.
    pub(crate) bytes: u64,
    /// An upper bound on how many merged entries contain any one key (the
    /// overlap depth): exact while the end tracker had room.
    pub(crate) depth: u64,
}

impl RdelDryRun {
    /// Upper bound on the blocks any one output's clipped share of the
    /// merged section needs, kept for the tests: outputs now count their
    /// own share as they go (`Compaction::share_blocks`). Two bounds hold, and the smaller is used:
    ///
    /// - every piece is at most `12 + 2 * KEY_MAX` bytes, and an output
    ///   holds at most `entries` pieces ([`rdel_blocks_bound`]);
    /// - clipping only shortens a piece, except where it replaces a start
    ///   by the output's lower bound or an end by its upper bound (each at
    ///   most `KEY_MAX` bytes). A piece is cut at the lower bound only if
    ///   its entry contains that key, so at most `depth` pieces are cut at
    ///   each end: the output's bytes are at most
    ///   `bytes + 2 * depth * KEY_MAX`, packed greedily.
    #[cfg(test)]
    pub(crate) fn blocks_bound<const BLOCK: usize, const KEY_MAX: usize>(&self) -> u64 {
        let by_entries = rdel_blocks_bound::<BLOCK, KEY_MAX>(self.entries);
        let (Ok(n), Ok(bytes), Ok(depth)) = (
            usize::try_from(self.entries),
            usize::try_from(self.bytes),
            usize::try_from(self.depth),
        ) else {
            return by_entries;
        };
        let clipped = depth.saturating_mul(2).saturating_mul(KEY_MAX);
        let by_bytes = sstable::packed_blocks_bound(
            bytes.saturating_add(clipped),
            n,
            12 + 2 * KEY_MAX,
            BLOCK.saturating_sub(sstable::RDEL_TRAILER),
            sstable::MAX_RDEL_PER_BLOCK as usize,
        );
        by_entries.min(by_bytes)
    }
}

/// Dry-run pass of the range-tombstone merge over a whole job: counts the
/// merged entries and their bytes, and bounds their overlap depth.
///
/// The depth bound tracks the ends of the entries still open at each
/// start in `ends`, a scratch block idle until the job's cursors are
/// positioned (`BLOCK / (KEY_MAX + 2)` ends fit). When it is full, an
/// entry is counted as never ending, so the bound only grows: it stays
/// sound, just looser. It is kept holding the ends that come soonest.
///
/// # Errors
///
/// [`Error::CorruptBlock`] on CRC failure or malformed entries,
/// [`Error::CorruptManifest`] when a target is missing, or
/// [`Error::Device`] on I/O failure.
pub(crate) async fn count_rdel_merge<D, const BLOCK: usize, const KEY_MAX: usize>(
    device: &D,
    sources: &[Input<KEY_MAX>],
    targets: &TargetView<'_, KEY_MAX>,
    raw: &mut [u8; BLOCK],
    ends: &mut [u8; BLOCK],
    bottommost: bool,
    oldest_snapshot: u64,
) -> Result<RdelDryRun, Error<D::Error>>
where
    D: BlockDevice,
{
    let mut merger = RdelMerger::<KEY_MAX>::new(
        sources,
        0,
        !targets.ids.is_empty(),
        bottommost,
        oldest_snapshot,
    );
    let mut run = RdelDryRun::default();
    let mut open = OpenEnds::<KEY_MAX>::default();
    while merger.next_merged(device, raw, targets).await? {
        let e = merger.current_entry();
        run.entries += 1;
        run.bytes = run
            .bytes
            .saturating_add((12 + e.start.len() + e.end.len()) as u64);
        open.expire(ends, e.start);
        open.insert(ends, e.end);
        run.depth = run.depth.max(open.depth());
    }
    Ok(run)
}

/// The ends of the range tombstones open at the dry run's position, in
/// fixed slots of a borrowed block (`u16` length, then `KEY_MAX` bytes),
/// plus a count of open ones it had no room to track.
#[derive(Default)]
struct OpenEnds<const KEY_MAX: usize> {
    stored: usize,
    untracked: u64,
}

impl<const KEY_MAX: usize> OpenEnds<KEY_MAX> {
    const STRIDE: usize = KEY_MAX + 2;

    fn end(buf: &[u8], i: usize) -> &[u8] {
        let at = i * Self::STRIDE;
        let len = usize::from(u16::from_le_bytes([buf[at], buf[at + 1]]));
        &buf[at + 2..at + 2 + len]
    }

    /// Forgets the tracked ends at or below `start`: those entries hold
    /// no key from here on.
    fn expire(&mut self, buf: &mut [u8], start: &[u8]) {
        let mut i = 0;
        while i < self.stored {
            if Self::end(buf, i) <= start {
                self.stored -= 1;
                let (from, to) = (self.stored * Self::STRIDE, i * Self::STRIDE);
                buf.copy_within(from..from + Self::STRIDE, to);
            } else {
                i += 1;
            }
        }
    }

    /// Tracks `end`. When full, the latest-ending of the tracked ends and
    /// `end` is counted as untracked instead.
    fn insert(&mut self, buf: &mut [u8], end: &[u8]) {
        let capacity = buf.len() / Self::STRIDE;
        let slot = if self.stored < capacity {
            self.stored += 1;
            self.stored - 1
        } else {
            self.untracked += 1;
            let mut max = None::<usize>;
            for i in 0..self.stored {
                if max.is_none_or(|m| Self::end(buf, i) > Self::end(buf, m)) {
                    max = Some(i);
                }
            }
            match max {
                Some(m) if Self::end(buf, m) > end => m,
                _ => return,
            }
        };
        let at = slot * Self::STRIDE;
        // `end.len() <= KEY_MAX <= 0xFFFF` (a decoded rdel key).
        let len = u16::try_from(end.len().min(KEY_MAX)).unwrap_or(0);
        buf[at..at + 2].copy_from_slice(&len.to_le_bytes());
        buf[at + 2..at + 2 + usize::from(len)].copy_from_slice(&end[..usize::from(len)]);
    }

    /// Entries open here, the untracked counted as never ending.
    const fn depth(&self) -> u64 {
        (self.stored as u64).saturating_add(self.untracked)
    }
}

/// Upper bound on the blocks `entries` range tombstones occupy, each at
/// most `12 + 2 * KEY_MAX` bytes. The rdel writer seals a block only when
/// the next entry no longer fits or the block holds `MAX_RDEL_PER_BLOCK`
/// entries, so every block but the last holds at least the smaller of
/// `(BLOCK - trailer) / max_entry` and that cap.
#[cfg(test)]
pub(crate) const fn rdel_blocks_bound<const BLOCK: usize, const KEY_MAX: usize>(
    entries: u64,
) -> u64 {
    if entries == 0 {
        return 0;
    }
    let per_block = sstable::rdel_entries_per_block::<BLOCK, KEY_MAX>();
    if per_block == 0 {
        return u64::MAX;
    }
    entries.div_ceil(per_block)
}

/// Reads one block; the closure-free form keeps the borrow checker happy
/// across the `.await`.
async fn read_block_into<D: BlockDevice, const BLOCK: usize>(
    device: &D,
    id: u64,
    block: &mut [u8; BLOCK],
) -> Result<(), Error<D::Error>> {
    poll_fn(|cx| device.poll_read_block(cx, id, block))
        .await
        .map_err(Error::Device)
}

/// Loads data block `idx` of the cursor's table: reads, CRC-checks,
/// inflates when the compression flag is set, and locates the entries end.
///
/// `cur.block` always ends up holding the logical block: a flagged block
/// is decompressed from `raw` into `cur.block`; a raw block is copied
/// `raw -> block` (one `BLOCK`-sized memcpy) so every parser below keeps
/// reading from a single buffer. `raw` is the caller's shared physical
/// scratch — its contents are dead on return.
async fn read_data_block<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
>(
    device: &D,
    raw: &mut [u8; BLOCK],
    cur: &mut Cursor<BLOCK, KEY_MAX, VAL_MAX>,
    idx: u64,
) -> Result<(), Error<D::Error>> {
    let id = cur
        .first_block
        .checked_add(idx)
        .ok_or(Error::CorruptBlock {
            id: cur.first_block,
        })?;
    // Compaction reads bypass the block cache: a merge streams each block
    // once, and its inputs are about to be retired.
    sstable::read_data_block(device, None, 0, id, raw, &mut cur.block, true).await?;
    let rstart = sstable::data_entries_end(&cur.block, id)?;
    if rstart == 0 {
        // A data block always carries at least one entry.
        return Err(Error::CorruptBlock { id });
    }
    cur.block_id = id;
    cur.block_idx = idx;
    cur.rstart = rstart;
    Ok(())
}

/// Parses the entry at `off` into the cursor's head buffers. Returns `true`
/// when parked on an entry, `false` at the writer's zero padding (end of
/// entries in this block — the same convention as the v0.3 lookup scan:
/// `data_entry_parse` rejects a zero `key_len`, which only padding has).
/// Anything else unparseable is [`Error::CorruptBlock`].
fn parse_head_at<E, const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize>(
    cur: &mut Cursor<BLOCK, KEY_MAX, VAL_MAX>,
    off: usize,
) -> Result<bool, Error<E>> {
    let Ok(entry) =
        sstable::parse_data_entry::<E, BLOCK>(&cur.block, off, cur.rstart, cur.block_id)
    else {
        // Genuine zero padding (all zeros up to the restart tail) marks
        // end-of-entries; any other unparseable structure is corruption.
        if sstable::all_zero(&cur.block[off..cur.rstart]) {
            return Ok(false);
        }
        return Err(Error::CorruptBlock { id: cur.block_id });
    };
    let key = entry.key;
    let val = entry.val;
    if key.len() > KEY_MAX {
        return Err(Error::KeyTooLarge {
            len: key.len(),
            max: KEY_MAX,
        });
    }
    if val.len() > VAL_MAX {
        return Err(Error::ValueTooLarge {
            len: val.len(),
            max: VAL_MAX,
        });
    }
    cur.key[..key.len()].copy_from_slice(key);
    cur.key_len = key.len();
    cur.val[..val.len()].copy_from_slice(val);
    cur.val_len = val.len();
    cur.seq = entry.seq;
    cur.tombstone = entry.tombstone;
    cur.expire_at = entry.expire_at;
    if let Some(origin) = entry.origin {
        cur.origin = origin;
    }
    cur.next = entry.next;
    cur.live = true;
    Ok(true)
}

/// Positions a cursor on its table's first *live* entry: the first entry
/// at or above the table's `first_key`, which a compaction commit may have
/// raised past a prefix it already merged (see
/// [`Manifest::narrow_table`](crate::manifest::Manifest::narrow_table)). A
/// table with no data blocks, or none at or above the bound, parks
/// exhausted.
///
/// The data section leads the table (`[data]* [rdel]* [bloom] [index]
/// [footer]`), so the cursor's block window is `[first_block, first_block +
/// data_blocks)`. The starting block comes from the table's index.
///
/// `raw` is the caller's shared physical-read scratch, lent to
/// [`read_data_block`] for the fill.
pub(crate) async fn init_cursor<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
>(
    device: &D,
    raw: &mut [u8; BLOCK],
    tref: &TableRef<KEY_MAX>,
    cur: &mut Cursor<BLOCK, KEY_MAX, VAL_MAX>,
) -> Result<(), Error<D::Error>> {
    *cur = Cursor::EMPTY;
    cur.first_block = tref.data_first();
    cur.origin = Origin {
        node: tref.node_id,
        wall: tref.seal_wall,
    };
    let data_blocks = tref.data_blocks().ok_or(Error::CorruptBlock {
        id: tref.first_block,
    })?;
    cur.data_blocks = data_blocks;
    if data_blocks == 0 {
        return Ok(());
    }
    // The first data block whose key range can reach the bound.
    let floor = tref.first_key.as_slice();
    // The manifest names the index block: no footer is read.
    let index_id = tref.index_block().ok_or(Error::CorruptManifest)?;
    read_block_into(device, index_id, raw).await?;
    sstable::check_block_crc(raw, index_id)?;
    let payload_end = BLOCK - sstable::CRC_LEN;
    let start = match sstable::index_lookup::<D::Error>(
        &raw[..payload_end],
        floor,
        index_id,
        &mut |_, _| true,
    )? {
        Some((id, _)) => id
            .checked_sub(cur.first_block)
            .filter(|&i| i < data_blocks)
            .ok_or(Error::CorruptBlock { id: index_id })?,
        None => 0,
    };
    read_data_block(device, raw, cur, start).await?;
    if !parse_head_at(cur, 0)? {
        // The writer never emits an empty data block.
        return Err(Error::CorruptBlock {
            id: cur.first_block,
        });
    }
    // Skip the dead prefix below the bound (at most the rest of the
    // starting block plus whatever the index could not rule out).
    while cur.live && &cur.key[..cur.key_len] < floor {
        advance_cursor(device, raw, cur).await?;
    }
    Ok(())
}

/// Advances the cursor past its head entry. Returns `true` when parked on a
/// new head, `false` when the table is exhausted.
///
/// `raw` is the caller's shared physical-read scratch, lent to
/// [`read_data_block`] when the next block loads.
async fn advance_cursor<
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
>(
    device: &D,
    raw: &mut [u8; BLOCK],
    cur: &mut Cursor<BLOCK, KEY_MAX, VAL_MAX>,
) -> Result<bool, Error<D::Error>> {
    // Another entry in this block? Zero padding means the block's entries
    // are done — move on to the next data block.
    if cur.next < cur.rstart && parse_head_at(cur, cur.next)? {
        return Ok(true);
    }
    let idx = cur
        .block_idx
        .checked_add(1)
        .ok_or(Error::CorruptBlock { id: cur.block_id })?;
    if idx >= cur.data_blocks {
        cur.live = false;
        return Ok(false);
    }
    read_data_block(device, raw, cur, idx).await?;
    if !parse_head_at(cur, 0)? {
        // The writer never emits an empty data block.
        return Err(Error::CorruptBlock { id: cur.block_id });
    }
    Ok(true)
}

/// Streams one table's entries for the tombstone-rule check.
///
/// A thin [`Cursor`] driver: it reuses compaction's entry parsing (and
/// CRC verification), so the resurrection check sees exactly the entries
/// compaction would merge. Built empty with [`new`](Self::new), in the
/// caller's future, then parked on the first entry by
/// [`open`](Self::open); [`head`](Self::head) returns `None` once the
/// table is exhausted. Every block read borrows the caller's physical-read
/// scratch, dead once the block is inflated into the cursor, so the
/// stream holds one block buffer, not two (ADR-0050).
pub(crate) struct EntryStream<
    'd,
    D: BlockDevice,
    const BLOCK: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    device: &'d D,
    cur: Cursor<BLOCK, KEY_MAX, VAL_MAX>,
}

impl<'d, D: BlockDevice, const BLOCK: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    EntryStream<'d, D, BLOCK, KEY_MAX, VAL_MAX>
{
    /// An exhausted stream over `device`: [`open`](Self::open) it on a
    /// table. Building it apart from the read keeps one copy of the
    /// cursor in the caller's future, where an `async` constructor
    /// returning `Self` would hold two across its read.
    pub(crate) const fn new(device: &'d D) -> Self {
        Self {
            device,
            cur: Cursor::EMPTY,
        }
    }

    /// Parks the stream on `tref`'s first entry. A table with no data
    /// blocks parks exhausted (its head is `None`). `raw` is the caller's
    /// physical-read scratch, free again on return.
    ///
    /// # Errors
    ///
    /// [`Error::CorruptBlock`] when a data block fails its CRC or an
    /// entry fails to parse, or [`Error::Device`] on I/O failure.
    pub(crate) async fn open(
        &mut self,
        tref: &TableRef<KEY_MAX>,
        raw: &mut [u8; BLOCK],
    ) -> Result<(), Error<D::Error>> {
        self.cur = Cursor::EMPTY;
        init_cursor(self.device, raw, tref, &mut self.cur).await
    }

    /// The parked entry's key, its sequence, and whether it can make the
    /// key read as missing (a tombstone, or a value with an expiry), or
    /// `None` when the table is exhausted.
    #[must_use]
    pub(crate) fn head(&self) -> Option<(&[u8], u64, bool)> {
        if !self.cur.live {
            return None;
        }
        Some((
            &self.cur.key[..self.cur.key_len],
            self.cur.seq,
            self.cur.tombstone || self.cur.expire_at != 0,
        ))
    }

    /// Advances past the head entry. Returns `true` when parked on a new
    /// head, `false` when the table is exhausted. `raw` as for
    /// [`open`](Self::open).
    ///
    /// # Errors
    ///
    /// [`Error::CorruptBlock`] when the next block fails its CRC or an
    /// entry fails to parse, or [`Error::Device`] on I/O failure.
    pub(crate) async fn advance(&mut self, raw: &mut [u8; BLOCK]) -> Result<bool, Error<D::Error>> {
        advance_cursor(self.device, raw, &mut self.cur).await
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::task::{Context, Poll, Waker};
    use std::vec;
    use std::vec::Vec;

    fn block_on<F: core::future::Future>(f: F) -> F::Output {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut pinned = std::boxed::Box::pin(f);
        loop {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(v) => return v,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    /// In-memory block device for merge tests. Always `Ready`.
    struct TestDevice<const BLOCK: usize> {
        blocks: Vec<[u8; BLOCK]>,
    }

    impl<const BLOCK: usize> TestDevice<BLOCK> {
        fn new() -> Self {
            Self { blocks: Vec::new() }
        }
    }

    impl<const BLOCK: usize> BlockDevice for TestDevice<BLOCK> {
        type Error = core::convert::Infallible;
        const BLOCK: usize = BLOCK;

        fn poll_read_block(
            &self,
            _cx: &mut Context<'_>,
            id: u64,
            buf: &mut [u8],
        ) -> Poll<Result<(), Self::Error>> {
            let mut tmp = [0u8; BLOCK];
            if let Some(b) = usize::try_from(id).ok().and_then(|i| self.blocks.get(i)) {
                tmp.copy_from_slice(b);
            }
            buf.copy_from_slice(&tmp[..buf.len()]);
            Poll::Ready(Ok(()))
        }

        fn poll_write_block(
            &mut self,
            _cx: &mut Context<'_>,
            id: u64,
            buf: &[u8],
        ) -> Poll<Result<(), Self::Error>> {
            if let Ok(i) = usize::try_from(id) {
                while self.blocks.len() <= i {
                    self.blocks.push([0u8; BLOCK]);
                }
                self.blocks[i].copy_from_slice(&buf[..BLOCK.min(buf.len())]);
            }
            Poll::Ready(Ok(()))
        }

        fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    /// Writes one input's rdel section at `base` from `(start, end, seq)`
    /// triples (already in merge order) and returns its `TableRef`.
    fn write_section<const BLOCK: usize>(
        dev: &mut TestDevice<BLOCK>,
        base: u64,
        entries: &[(&[u8], &[u8], u64)],
    ) -> TableRef<256> {
        let mut buf = [0u8; BLOCK];
        let rdel_blocks = block_on(sstable::write_rdel_blocks::<_, BLOCK>(
            dev,
            base,
            &mut buf,
            entries.iter().map(|(s, e, seq)| sstable::RdelEntry {
                start: s,
                end: e,
                seq: *seq,
            }),
        ))
        .unwrap();
        // A range-only table: no data blocks, so the rdel section starts at
        // `base` (bloom, index, and footer would follow it).
        let mut t = TableRef::<256>::EMPTY;
        t.first_block = base;
        t.rdel_blocks = rdel_blocks;
        t.bloom_blocks = 1;
        t.block_count = rdel_blocks + 3;
        t
    }

    /// Drives a merge to exhaustion, collecting `(start, end, seq)`.
    fn run_merge<const BLOCK: usize>(
        dev: &TestDevice<BLOCK>,
        inputs: &[Input<256>],
        bottommost: bool,
        oldest_snapshot: u64,
    ) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
        let mut merger = RdelMerger::<256>::new(inputs, 0, false, bottommost, oldest_snapshot);
        let mut raw = [0u8; BLOCK];
        let mut out = Vec::new();
        let none = TargetView {
            level: &[],
            ids: &[],
            retired: 0,
        };
        while block_on(merger.next_merged(dev, &mut raw, &none)).unwrap() {
            let e = merger.current_entry();
            out.push((e.start.to_vec(), e.end.to_vec(), e.seq));
        }
        out
    }

    fn input(t: &TableRef<256>) -> Input<256> {
        Input { level: 0, tref: *t }
    }

    /// ADR-0092: the node a mixed table keeps of a key is the one every
    /// read picks ([`model_node_winner`], ADR-0094), a covering range
    /// tombstone being a version like any other.
    ///
    /// [`model_node_winner`]: crate::model::model_node_winner
    #[test]
    fn a_mixed_table_keeps_the_node_the_reads_pick() {
        use super::{Cursor, Origin};
        use crate::model::{NodeVersion, model_node_winner};

        type C = super::Compaction<64, 8, 8, 8, 4>;
        let mut rng = 0x92u64;
        let mut draw = |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let (mut hidden, mut beaten) = (0, 0);
        for _ in 0..20_000 {
            let mut cursors = [Cursor::<64, 8, 8>::EMPTY; 4];
            let mut versions = Vec::new();
            // Distinct sequences: a counter never hands one out twice.
            let mut seq = 0;
            for c in &mut cursors {
                seq += 1 + draw(3);
                c.live = draw(5) > 0;
                c.key_len = 1;
                // Some cursors are at a later key: not in the contest.
                c.key[0] = b'a' + u8::from(draw(5) == 0);
                c.seq = seq;
                c.origin = Origin {
                    node: 1 + u32::try_from(draw(3)).unwrap(),
                    wall: 1 + draw(4),
                };
                if c.live && c.key[0] == b'a' {
                    versions.push(NodeVersion {
                        node: c.origin.node,
                        wall: c.origin.wall,
                        seq,
                    });
                }
            }
            let Some(best) = cursors.iter().position(|c| c.live && c.key[0] == b'a') else {
                continue;
            };
            let cover = (draw(2) == 0).then(|| {
                let o = Origin {
                    node: 1 + u32::try_from(draw(3)).unwrap(),
                    wall: 1 + draw(4),
                };
                (o, 1 + draw(12))
            });
            // A sequence is one write's: the tombstone's is its own.
            if cover.is_some_and(|(_, s)| versions.iter().any(|v| v.seq == s)) {
                continue;
            }
            versions.extend(cover.map(|(o, seq)| NodeVersion {
                node: o.node,
                wall: o.wall,
                seq,
            }));
            // Two nodes' versions never tie: `(wall, node)` differ.
            let want = versions[model_node_winner(&versions).unwrap()];
            match C::node_winner(&cursors, best, cover) {
                None => {
                    hidden += 1;
                    assert_eq!(Some(want.seq), cover.map(|(_, s)| s), "{versions:?}");
                }
                Some(w) => {
                    beaten += usize::from(cover.is_some());
                    assert_eq!(want.seq, cursors[w].seq, "{versions:?}");
                }
            }
        }
        assert!(hidden > 1000 && beaten > 1000, "{hidden} {beaten}");
    }

    #[test]
    fn rdel_merge_orders_coalesces_and_dedups() {
        let mut dev = TestDevice::<4096>::new();
        // Input 0: [a,c)@9 and [m,s)@5.
        let t0 = write_section(&mut dev, 10, &[(b"a", b"c", 9), (b"m", b"s", 5)]);
        // Input 1: [b,d)@7, an exact duplicate of [m,s)@5, and [n,t)@5
        // (same seq, overlapping -> coalesces to [m,t)@5).
        let t1 = write_section(
            &mut dev,
            20,
            &[(b"b", b"d", 7), (b"m", b"s", 5), (b"n", b"t", 5)],
        );
        let inputs = [input(&t0), input(&t1)];
        let got = run_merge(&dev, &inputs, false, 0);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"c".to_vec(), 9),
                (b"b".to_vec(), b"d".to_vec(), 7),
                (b"m".to_vec(), b"t".to_vec(), 5),
            ]
        );
    }

    /// Issue #108: without targets every head reads a source. A merger
    /// as wide as its inputs (a bottom rewrite using all its cursors)
    /// yields the last input's tombstones too.
    #[test]
    fn rdel_merge_without_targets_reads_a_source_with_every_head() {
        let mut dev = TestDevice::<4096>::new();
        let t0 = write_section(&mut dev, 10, &[(b"a", b"c", 9)]);
        let t1 = write_section(&mut dev, 20, &[(b"m", b"s", 5)]);
        let inputs = [input(&t0), input(&t1)];
        let none = TargetView {
            level: &[],
            ids: &[],
            retired: 0,
        };
        let mut raw = [0u8; 4096];
        let mut merger = RdelMerger::<256, 2>::new(&inputs, 0, false, false, 0);
        let mut got = Vec::new();
        while block_on(merger.next_merged(&dev, &mut raw, &none)).unwrap() {
            let e = merger.current_entry();
            got.push((e.start.to_vec(), e.end.to_vec(), e.seq));
        }
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"c".to_vec(), 9),
                (b"m".to_vec(), b"s".to_vec(), 5),
            ]
        );
    }

    #[test]
    fn rdel_merge_clips_to_each_inputs_live_lower_bound() {
        // Input 0 was narrowed to start at `m` by a past job: its entries
        // below `m` are dead to readers. They must not come back — a dead
        // tombstone re-emitted over another input's range would hide
        // versions readers see (once the live copy it duplicated is
        // collected at the bottom).
        let mut dev = TestDevice::<4096>::new();
        let mut t0 = write_section(
            &mut dev,
            10,
            &[(b"a", b"c", 9), (b"b", b"p", 8), (b"n", b"q", 4)],
        );
        t0.first_key = KeyBound::from_slice(b"m").unwrap();
        let t1 = write_section(&mut dev, 20, &[(b"d", b"e", 7)]);
        let inputs = [input(&t0), input(&t1)];
        let got = run_merge(&dev, &inputs, false, 0);
        assert_eq!(
            got,
            vec![
                (b"d".to_vec(), b"e".to_vec(), 7),
                (b"m".to_vec(), b"p".to_vec(), 8),
                (b"n".to_vec(), b"q".to_vec(), 4),
            ]
        );
    }

    #[test]
    fn rdel_merge_never_drops_the_newer_of_identical_ranges_arriving_oldest_first() {
        // A compaction output whose pieces were clipped up to its lower
        // bound holds ties on `start` in the order of their original
        // starts, which can be oldest first: here [k,p)@285 then [k,p)@355.
        // Bottommost with every snapshot newer, identical ranges may fold —
        // but only the *older* may go. Dropping @355 as "shadowed" by the
        // earlier-emitted @285 resurrected every version between the two
        // sequences (found by the tight-slot lifecycle fuzzer).
        let mut dev = TestDevice::<4096>::new();
        let t = write_section(&mut dev, 10, &[(b"k", b"p", 285), (b"k", b"p", 355)]);
        let got = run_merge(&dev, &[input(&t)], true, 474);
        assert!(
            got.iter()
                .any(|(s, e, q)| s == b"k" && e == b"p" && *q == 355),
            "the newer tombstone was dropped: {got:?}"
        );
        // In the usual order (newest first) the older one does fold away.
        let t = write_section(&mut dev, 30, &[(b"k", b"p", 355), (b"k", b"p", 285)]);
        let got = run_merge(&dev, &[input(&t)], true, 474);
        assert_eq!(got, vec![(b"k".to_vec(), b"p".to_vec(), 355)]);
    }

    #[test]
    fn rdel_merge_same_start_orders_seq_desc_and_keeps_both() {
        let mut dev = TestDevice::<4096>::new();
        let t0 = write_section(&mut dev, 10, &[(b"k", b"p", 3)]);
        let t1 = write_section(&mut dev, 20, &[(b"k", b"p", 8)]);
        let inputs = [input(&t0), input(&t1)];
        // Same (start, end), different seq: both survive, newest first —
        // a snapshot between the seqs still needs the older one.
        let got = run_merge(&dev, &inputs, false, 0);
        assert_eq!(
            got,
            vec![
                (b"k".to_vec(), b"p".to_vec(), 8),
                (b"k".to_vec(), b"p".to_vec(), 3),
            ]
        );
    }

    #[test]
    fn rdel_merge_never_drops_newest_range() {
        // A range tombstone that is the newest covering its range is never
        // dropped — not even bottommost below the oldest snapshot. Unlike a
        // point tombstone (whose whole key goes), dropping it would
        // resurrect covered values for live snapshots and the live view.
        let mut dev = TestDevice::<4096>::new();
        let t0 = write_section(&mut dev, 10, &[(b"a", b"b", 5), (b"c", b"d", 12)]);
        let inputs = [input(&t0)];
        // Bottommost with oldest snapshot 10: nothing drops.
        let got = run_merge(&dev, &inputs, true, 10);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"b".to_vec(), 5),
                (b"c".to_vec(), b"d".to_vec(), 12),
            ]
        );
        // Not bottommost: nothing drops either.
        let got = run_merge(&dev, &inputs, false, 10);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"b".to_vec(), 5),
                (b"c".to_vec(), b"d".to_vec(), 12),
            ]
        );
    }

    #[test]
    fn rdel_merge_drops_shadowed_identical_below_snapshot() {
        // An older identical-range tombstone drops only when the newer
        // shadowing tombstone is also at or below the oldest snapshot:
        // then no live reader falls between their sequences.
        let mut dev = TestDevice::<4096>::new();
        // Identical [a,z) at seq 5 and seq 8, plus an unrelated range.
        let t0 = write_section(&mut dev, 10, &[(b"a", b"z", 5)]);
        let t1 = write_section(&mut dev, 20, &[(b"a", b"z", 8), (b"m", b"n", 3)]);
        let inputs = [input(&t0), input(&t1)];
        // Oldest snapshot 8: the @8 shadow is visible to every live reader,
        // so @5 drops; the unrelated @3 is newest for its range and stays.
        let got = run_merge(&dev, &inputs, true, 8);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"z".to_vec(), 8),
                (b"m".to_vec(), b"n".to_vec(), 3),
            ]
        );
        // Oldest snapshot 7: a live snapshot sits between the sequences,
        // so @5 must stay.
        let got = run_merge(&dev, &inputs, true, 7);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"z".to_vec(), 8),
                (b"a".to_vec(), b"z".to_vec(), 5),
                (b"m".to_vec(), b"n".to_vec(), 3),
            ]
        );
        // Not bottommost: the shadow gate never opens.
        let got = run_merge(&dev, &inputs, false, 8);
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), b"z".to_vec(), 8),
                (b"a".to_vec(), b"z".to_vec(), 5),
                (b"m".to_vec(), b"n".to_vec(), 3),
            ]
        );
    }

    #[test]
    fn rdel_merge_spans_multiple_blocks_per_input() {
        // BLOCK=64: a 16-byte entry leaves ~3 per block, so 10 disjoint
        // entries span 4 blocks per input and stress head refill.
        let mut dev = TestDevice::<64>::new();
        let mk = |i: u8| [b'k', b'0' + i / 10, b'0' + i % 10];
        let e0: Vec<([u8; 3], [u8; 3], u64)> = (0..10)
            .map(|i| (mk(i * 2), mk(i * 2 + 1), u64::from(i)))
            .collect();
        let e1: Vec<([u8; 3], [u8; 3], u64)> = (0..10)
            .map(|i| (mk(i * 2 + 1), mk(i * 2 + 2), 100 + u64::from(i)))
            .collect();
        // Interleaved starts: input 1's entries sort between input 0's.
        let t0 = write_section(
            &mut dev,
            10,
            &e0.iter()
                .map(|(s, e, q)| (&s[..], &e[..], *q))
                .collect::<Vec<_>>(),
        );
        assert!(t0.rdel_blocks > 1);
        let t1 = write_section(
            &mut dev,
            50,
            &e1.iter()
                .map(|(s, e, q)| (&s[..], &e[..], *q))
                .collect::<Vec<_>>(),
        );
        assert!(t1.rdel_blocks > 1);
        let inputs = [input(&t0), input(&t1)];
        let got = run_merge(&dev, &inputs, false, 0);
        assert_eq!(got.len(), 20);
        // Merged output is sorted by (start asc); seqs are unique here.
        for w in got.windows(2) {
            assert!(w[0].0 < w[1].0, "out of order: {w:?}");
        }
    }

    #[test]
    fn rdel_blocks_bound_covers_the_writer() {
        // `rdel_blocks_bound` must never undercount what the writer packs,
        // for any mix of entry sizes up to the maximum (12 + 2 * KEY_MAX).
        // 64-byte blocks and KEY_MAX = 8: at most 28-byte entries, two per
        // block.
        assert_eq!(sstable::rdel_entries_per_block::<64, 8>(), 2);
        let mut rng = 7u64;
        for n in 0u8..30 {
            let mut dev = TestDevice::<64>::new();
            let mut buf = [0u8; 64];
            let mut w = sstable::RdelWriter::<64>::new(200, &mut buf);
            for i in 0..n {
                rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let sl = 1 + usize::try_from(rng >> 61).unwrap(); // 1..=8
                let el = 1 + usize::try_from((rng >> 58) & 7).unwrap();
                let start = vec![b'a'.wrapping_add(i); sl];
                let end = vec![b'z'; el];
                block_on(w.push(
                    &mut dev,
                    sstable::RdelEntry {
                        start: &start,
                        end: &end,
                        seq: u64::from(i),
                    },
                ))
                .unwrap();
            }
            let written = block_on(w.finish(&mut dev)).unwrap();
            let bound = rdel_blocks_bound::<64, 8>(u64::from(n));
            assert!(
                u64::from(written) <= bound,
                "{n} entries: {written} > {bound}"
            );
        }
        // Maximum-size entries meet the bound exactly.
        let mut dev = TestDevice::<64>::new();
        let mut buf = [0u8; 64];
        let mut w = sstable::RdelWriter::<64>::new(200, &mut buf);
        for i in 0..5u8 {
            block_on(w.push(
                &mut dev,
                sstable::RdelEntry {
                    start: &[i; 8],
                    end: &[0xFF; 8],
                    seq: u64::from(i),
                },
            ))
            .unwrap();
        }
        assert_eq!(u64::from(block_on(w.finish(&mut dev)).unwrap()), 3);
        assert_eq!(rdel_blocks_bound::<64, 8>(5), 3);
        assert_eq!(rdel_blocks_bound::<64, 8>(0), 0);
    }

    /// Random range tombstones over short keys, sorted by start as the
    /// merge yields them: `(start, end)` with `start < end`, at most 8
    /// bytes each.
    fn random_rdels(rng: &mut u64, n: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut next = || {
            *rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            *rng >> 33
        };
        let mut key = |len_bits: u64| {
            let len = 1 + usize::try_from(next() % len_bits).unwrap();
            (0..len)
                .map(|_| b'a' + u8::try_from(next() % 4).unwrap())
                .collect::<Vec<u8>>()
        };
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = (0..n)
            .filter_map(|_| {
                let (a, b) = (key(8), key(8));
                match a.cmp(&b) {
                    core::cmp::Ordering::Less => Some((a, b)),
                    core::cmp::Ordering::Greater => Some((b, a)),
                    core::cmp::Ordering::Equal => None,
                }
            })
            .collect();
        out.sort();
        out
    }

    /// The most entries containing any one key, by brute force.
    fn true_depth(rdels: &[(Vec<u8>, Vec<u8>)]) -> u64 {
        rdels
            .iter()
            .map(|(p, _)| {
                rdels
                    .iter()
                    .filter(|(s, e)| s.as_slice() <= p.as_slice() && p.as_slice() < e.as_slice())
                    .count() as u64
            })
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn open_ends_bound_the_overlap_depth() {
        // F22: the dry run's depth may only overestimate, and is exact
        // while the tracker has room.
        let mut rng = 11u64;
        for round in 0..200 {
            let rdels = random_rdels(&mut rng, 1 + round % 40);
            let want = true_depth(&rdels);
            // Room for 64 ends of up to 8 bytes: exact here.
            let mut roomy = [0u8; 640];
            // Room for 3: counts the rest as never ending.
            let mut tight = [0u8; 30];
            let (mut a, mut b) = (OpenEnds::<8>::default(), OpenEnds::<8>::default());
            let (mut da, mut db) = (0, 0);
            for (s, e) in &rdels {
                a.expire(&mut roomy, s);
                a.insert(&mut roomy, e);
                da = da.max(a.depth());
                b.expire(&mut tight, s);
                b.insert(&mut tight, e);
                db = db.max(b.depth());
            }
            assert_eq!(da, want, "{rdels:?}");
            assert!(db >= want, "{db} < {want}: {rdels:?}");
        }
    }

    #[test]
    fn dry_run_bound_covers_every_clipped_output() {
        // F22: `RdelDryRun::blocks_bound` sizes each output's range-
        // tombstone section from the entries' real lengths. Clipping can
        // lengthen a piece to a bound of up to KEY_MAX bytes, at most
        // `depth` times at each end: whatever the output boundaries, the
        // writer never packs more blocks than the bound.
        let mut rng = 5u64;
        for round in 0..300 {
            let rdels = random_rdels(&mut rng, 1 + round % 60);
            let run = RdelDryRun {
                entries: rdels.len() as u64,
                bytes: rdels
                    .iter()
                    .map(|(s, e)| (12 + s.len() + e.len()) as u64)
                    .sum(),
                depth: true_depth(&rdels),
            };
            let bound = run.blocks_bound::<64, 8>();
            // Output boundaries: long (KEY_MAX-byte) keys, sorted.
            let mut cuts: Vec<Vec<u8>> = random_rdels(&mut rng, 4)
                .into_iter()
                .map(|(s, _)| {
                    let mut k = s;
                    k.resize(8, b'b');
                    k
                })
                .collect();
            cuts.dedup();
            let mut lo: Option<Vec<u8>> = None;
            for i in 0..=cuts.len() {
                let hi = cuts.get(i).cloned();
                let mut dev = TestDevice::<64>::new();
                let mut buf = [0u8; 64];
                let mut w = sstable::RdelWriter::<64>::new(200, &mut buf);
                for (s, e) in &rdels {
                    let start = match &lo {
                        Some(l) if l > s => l.clone(),
                        _ => s.clone(),
                    };
                    let end = match &hi {
                        Some(h) if h < e => h.clone(),
                        _ => e.clone(),
                    };
                    if start < end {
                        block_on(w.push(
                            &mut dev,
                            sstable::RdelEntry {
                                start: &start,
                                end: &end,
                                seq: 1,
                            },
                        ))
                        .unwrap();
                    }
                }
                let written = u64::from(block_on(w.finish(&mut dev)).unwrap());
                assert!(written <= bound, "{written} > {bound}: {run:?}");
                lo = hi;
            }
            assert!(bound <= rdel_blocks_bound::<64, 8>(run.entries));
        }
        // Short keys: far below the KEY_MAX worst case.
        let short = RdelDryRun {
            entries: 1000,
            bytes: 1000 * 14,
            depth: 3,
        };
        assert!(short.blocks_bound::<4096, 256>() < rdel_blocks_bound::<4096, 256>(1000) / 10);
    }

    #[test]
    fn rdel_writer_refuses_to_pass_its_block_limit() {
        let mut dev = TestDevice::<64>::new();
        let mut buf = [0u8; 64];
        let mut w = sstable::RdelWriter::<64>::new(200, &mut buf).with_block_limit(1);
        let e = |i: u8| sstable::RdelEntry {
            start: &[b'a'; 8],
            end: &[b'z'; 8],
            seq: u64::from(i),
        };
        block_on(w.push(&mut dev, e(0))).unwrap();
        block_on(w.push(&mut dev, e(1))).unwrap();
        // The third entry would seal block 0 and open block 1: allowed.
        block_on(w.push(&mut dev, e(2))).unwrap();
        // Sealing block 1 would pass the limit.
        assert!(matches!(
            block_on(w.finish(&mut dev)),
            Err(Error::TableTooLarge)
        ));
    }

    #[test]
    fn rdel_merge_empty_inputs_yield_nothing() {
        let mut dev = TestDevice::<4096>::new();
        let t0 = write_section(&mut dev, 10, &[]);
        assert_eq!(t0.rdel_blocks, 0);
        let inputs = [input(&t0)];
        assert_eq!(run_merge(&dev, &inputs, false, 0), Vec::new());
        assert_eq!(run_merge(&dev, &[], false, 0), Vec::new());
    }
}
