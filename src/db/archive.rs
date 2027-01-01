//! Archive and ingest: moving sealed tables off and back onto the device.

use core::future::poll_fn;

use super::Db;
use crate::cache::CachePort;
use crate::compact::{EntryStream, ranges_overlap};
use crate::device::BlockDevice;
use crate::error::Error;
use crate::fingerprint::{FNV_OFFSET, fnv};
use crate::manifest::{KeyBound, MIXED_NODE, ManifestEdit, TableRef};
use crate::model::model_archive_reveals;
use crate::sstable;
/// A plan to archive (upload, then forget) one sealed `SSTable`.
///
/// Returned by [`Db::archive_plan`]: the table's level and placement
/// record. The caller streams every block in
/// `[table.first_block, table.end_block())` — read through
/// [`Db::device`] — to durable remote storage, confirms the upload, then
/// calls [`Db::archive_commit`] to drop the table from the manifest and
/// reclaim its blocks. This is the flush-to-object-storage primitive: the
/// table's bytes are immutable once sealed, so the upload needs no
/// coordination with horton beyond "all bytes, then commit".
#[derive(Debug, Clone, Copy)]
pub struct ArchivePlan<const KEY_MAX: usize> {
    /// The level holding the table.
    pub level: usize,
    /// The table's placement record: id and block range.
    pub table: TableRef<KEY_MAX>,
}

/// A placement-free table descriptor for re-attach (`ingest_table`).
///
/// Produced by [`ArchivePlan::sealed`] from a table that was archived away.
/// It carries everything needed to validate and graft a copy of the table
/// back into a database — possibly a different one — without any reference
/// to where the table's blocks lived on the source device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedTable<const KEY_MAX: usize> {
    /// The table's id where it was sealed. Ingest records the copy under
    /// an id of the receiving database's own (see [`Ingested::id`]): two
    /// primaries number their tables independently, so their ids
    /// collide (ADR-0067, Snag #103). Retries are recognised by the rest
    /// of the descriptor.
    pub id: u32,
    /// Total blocks: data blocks + rdel blocks + bloom blocks + index +
    /// footer.
    pub block_count: u32,
    /// Smallest key in the table.
    pub first_key: KeyBound<KEY_MAX>,
    /// Largest key in the table.
    pub last_key: KeyBound<KEY_MAX>,
    /// Highest sequence number in the table.
    pub max_seq: u64,
    /// Lowest sequence number in the table; cross-checked against the
    /// copied table's footer on ingest (compaction's tombstone-drop rule
    /// relies on it).
    pub min_seq: u64,
    /// Key/value entries (including tombstones); cross-checked against
    /// the copied table's footer on ingest.
    pub entry_count: u32,
    /// Range-tombstone blocks at the table's start; cross-checked against
    /// the copied table's footer on ingest, and needed to locate the data
    /// section when relocating the table.
    pub rdel_blocks: u32,
    /// Origin node of the table's versions (0 = unstamped): recorded into
    /// the manifest on ingest so the replica LWW merge orders the table's
    /// versions against local ones. A replication shipper stamps the
    /// source table first (see [`Db::stamp_table`]) so this is the sealed
    /// origin, not a guess.
    pub node_id: u32,
    /// Seal wall-clock (seconds) of the table's versions (0 = unstamped).
    pub seal_wall: u64,
}

/// What [`Db::ingest_table`] did with a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ingested {
    /// The table's id in the receiving database: a fresh one when the
    /// table was attached now, the attached copy's when it was already
    /// there. Not the descriptor's [`SealedTable::id`].
    pub id: u32,
    /// `true` when the table was attached now, `false` when a table with
    /// the same descriptor (every field but the id) is already attached
    /// (an idempotent retry). `true` does not mean a first delivery: a
    /// retry whose copy was compacted away attaches again, and the later
    /// tables must follow it (see [`Db::ingest_table`]).
    pub attached: bool,
}

impl<const KEY_MAX: usize> SealedTable<KEY_MAX> {
    /// Whether `t` is an attached copy of this table: every descriptor
    /// field but the id agrees. The origin is part of it, so, but for
    /// mixed tables, tables of two primaries never match one another; a shipper stamps a table
    /// before it seals the descriptor (see [`Db::stamp_table`]), so a
    /// retry ships the identical origin.
    fn describes(&self, t: &TableRef<KEY_MAX>) -> bool {
        t.block_count == self.block_count
            && t.first_key == self.first_key
            && t.last_key == self.last_key
            && t.max_seq == self.max_seq
            && t.min_seq == self.min_seq
            && t.entry_count == self.entry_count
            && t.rdel_blocks == self.rdel_blocks
            && t.node_id == self.node_id
            && t.seal_wall == self.seal_wall
    }
}

impl<const KEY_MAX: usize> SealedTable<KEY_MAX> {
    /// The manifest record for a copy of this table at `first_block`.
    /// The descriptor does not describe the bloom filter; the copy's
    /// verified footer does, and the caller passes what it says.
    const fn placed_at(
        &self,
        id: u32,
        first_block: u64,
        bloom_blocks: u16,
        bloom_k: u8,
        bloom_len: u32,
    ) -> TableRef<KEY_MAX> {
        TableRef {
            id,
            first_block,
            block_count: self.block_count,
            first_key: self.first_key,
            last_key: self.last_key,
            max_seq: self.max_seq,
            min_seq: self.min_seq,
            entry_count: self.entry_count,
            rdel_blocks: self.rdel_blocks,
            bloom_blocks,
            bloom_k,
            bloom_len,
            node_id: self.node_id,
            seal_wall: self.seal_wall,
        }
    }
}

impl<const KEY_MAX: usize> ArchivePlan<KEY_MAX> {
    /// Strips this plan down to its placement-free sealed descriptor.
    ///
    /// The descriptor is a pure value: it can cross a device boundary
    /// (e.g. to cold storage) and later re-enter through
    /// [`Db::ingest_table`].
    #[must_use]
    pub const fn sealed(&self) -> SealedTable<KEY_MAX> {
        SealedTable {
            id: self.table.id,
            block_count: self.table.block_count,
            first_key: self.table.first_key,
            last_key: self.table.last_key,
            max_seq: self.table.max_seq,
            min_seq: self.table.min_seq,
            entry_count: self.table.entry_count,
            rdel_blocks: self.table.rdel_blocks,
            node_id: self.table.node_id,
            seal_wall: self.table.seal_wall,
        }
    }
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
    /// Re-attaches an archived table from a source device (v0.12).
    ///
    /// `sealed` is the placement-free descriptor from
    /// [`ArchivePlan::sealed`](ArchivePlan::sealed); `remote` holds the
    /// table's blocks laid out contiguously starting at `src_base`. The
    /// table is copied into a free local table slot, its block CRCs are
    /// verified as they land, its index/footer block pointers are
    /// relocated to the destination layout, and the copy is validated
    /// (footer magic/CRC plus the descriptor's entry count) before it is
    /// grafted into L0 through one atomic manifest commit — the same
    /// visibility point flush uses. Data/index/bloom block CRCs are
    /// re-verified on the read paths, exactly as for flushed tables.
    ///
    /// The copy gets a fresh id of this database's own, whatever
    /// [`SealedTable::id`] says: tables shipped from several primaries
    /// collide on their ids, and only the receiving database sees them
    /// all (ADR-0067). Returns [`Ingested`] with that id and
    /// `attached: true`, or, when a live table already matches every
    /// descriptor field but the id (an idempotent retry), with its id and
    /// `attached: false`. For a mixed table, whose descriptor names no
    /// node, the data blocks must match too, so a retry reads them
    /// (ADR-0092). A retry after the attached copy was compacted
    /// away attaches the table again. The re-attached table joins L0, not
    /// its former level: L0 tolerates overlap and highest-version-wins
    /// stays exact.
    ///
    /// # Delivery order
    ///
    /// Attaching a table brings back its versions, and only a newer
    /// version still in this database hides them. Compaction drops a
    /// tombstone once it has merged away everything the tombstone hid, so
    /// **a table attached after a later delete was compacted undoes that
    /// delete**, with `attached: true` and no error (ADR-0077). Hence:
    ///
    /// - Deliver the tables one primary flushed in the order it flushed
    ///   them, each after the one before it returned `Ok`. Do not add the
    ///   outputs of its compactions: a job that began before a delete was
    ///   flushed seals the deleted version into a later table.
    /// - To start an empty replica from a primary's live tables
    ///   ([`tables`](Db::tables)), deliver the deepest level first and
    ///   level 0 last, oldest first; then go on with its later flushes.
    ///   Do the same if compaction took a flushed table before it was
    ///   shipped.
    /// - To deliver a table again when a later one from that primary has
    ///   already been ingested, deliver every later one again too, in
    ///   order. Keys deleted since can read as present until the last
    ///   of them lands; then reads are as before.
    /// - After re-attaching an archived table, delete again any of its
    ///   keys that were deleted since it was archived.
    ///
    /// With this order, reads of a key that one node writes match that
    /// primary. A key that several nodes write and delete can
    /// still differ between replicas: a merged delete no longer hides an
    /// older version that another node's table brings later
    /// (`docs/tiered-sweeper.md` §7).
    ///
    /// Crash safety: the slot is claimed only once the manifest commit
    /// lands, so a crash before the commit leaves only unreferenced blocks
    /// in a free slot; a crash after it leaves the table fully attached.
    /// Retrying after any crash converges to exactly one copy. A
    /// successful ingest abandons any in-flight compaction job (the job's
    /// tombstone-drop floor predates the ingested table). The job keeps
    /// its slots until the next `compact_step` in its lane, so an ingest
    /// may run while the job's scratch is lent to
    /// [`Compaction::merge_detached`](crate::Compaction::merge_detached)
    /// (ADR-0069).
    ///
    /// # Errors
    ///
    /// [`Error::NeedsCompaction`] when L0 is full
    /// (or no slot is free until compaction frees one),
    /// [`Error::RegionFull`] when no slot is free at all,
    /// [`Error::TableTooLarge`] when the table is larger than a slot,
    /// [`Error::CorruptBlock`] when the source
    /// bytes fail validation (the manifest is untouched), or
    /// [`Error::Device`] on I/O failure from either device.
    pub async fn ingest_table<R>(
        &mut self,
        sealed: &SealedTable<KEY_MAX>,
        remote: &R,
        src_base: u64,
    ) -> Result<Ingested, Error<D::Error>>
    where
        R: BlockDevice,
        R::Error: Into<D::Error>,
    {
        self.ensure_open()?;
        // A manifest a failed commit may have left names the slot this
        // ingest is about to write: settle it first (ADR-0058).
        self.settle_manifest().await?;
        // The source device must speak the same block size: the copy
        // buffer is `BLOCK` bytes and the trait contract requires
        // `buf.len() == R::BLOCK` on every call.
        if R::BLOCK != BLOCK {
            return Err(Error::BadBufferLen);
        }
        // A mixed table's versions name their own origins: it has a wall
        // over them all, and no range tombstones (ADR-0092).
        let mixed = sealed.node_id == MIXED_NODE;
        if mixed && (sealed.seal_wall == 0 || sealed.rdel_blocks != 0) {
            return Err(Error::CorruptBlock { id: src_base });
        }
        // Idempotency: a descriptor attaches once while its copy is
        // live. The source id plays no part: ids are per database.
        for t in self
            .manifest
            .tables()
            .iter()
            .filter(|t| sealed.describes(t))
        {
            // The descriptor of a mixed table names no node, so another
            // store's can match it: what the table holds decides.
            if mixed
                && !Self::same_data(
                    self.wal.device(),
                    t,
                    remote,
                    src_base,
                    self.get_scratch.get_mut(),
                )
                .await?
            {
                continue;
            }
            return Ok(Ingested {
                id: t.id,
                attached: false,
            });
        }
        // L0 must have room: like flush, a full L0 is the caller's signal
        // to compact first.
        if self.manifest.l0_is_full() {
            return Err(self.no_room());
        }
        let blocks = u64::from(sealed.block_count);
        // Pick a free slot (mirrors flush). It is claimed only after the
        // manifest commit below lands, so a crash mid-copy leaves nothing
        // but unreferenced blocks in a free slot.
        let slot = self.free_slot_for(blocks)?;
        let base = self.slots.slot_base(slot);
        // Stream the blocks from the source device, verifying each
        // block's CRC as it lands so remote corruption fails fast,
        // before the manifest commit.
        // The `Db`'s block scratch carries the copy: `&mut self` rules out
        // a concurrent read.
        Self::copy_verified_blocks(
            self.wal.device_mut(),
            remote,
            src_base,
            base,
            sealed.block_count,
            self.get_scratch.get_mut(),
        )
        .await?;
        // Relocate the copy: index entries and the footer carry the
        // absolute block ids of the table's original placement, which are
        // rewritten to the destination layout and re-sealed.
        sstable::relocate_table(
            self.wal.device_mut(),
            base,
            sealed.block_count,
            sealed.rdel_blocks,
            self.get_scratch.get_mut(),
        )
        .await?;
        // The copy is durable before the manifest commit makes it visible:
        // a device may land its cached writes in any order.
        poll_fn(|cx| self.wal.device_mut().poll_flush(cx))
            .await
            .map_err(Error::Device)?;
        // Validate the relocated copy: footer magic/CRC plus the
        // descriptor's entry count.
        let footer = base
            .checked_add(blocks)
            .and_then(|end| end.checked_sub(1))
            .ok_or(Error::CorruptManifest)?;
        let reader = sstable::TableReader::<D, BLOCK, BLOOM_BYTES>::open(
            self.wal.device(),
            self.get_scratch.get_mut(),
            footer,
        )
        .await?;
        if reader.entry_count() != u64::from(sealed.entry_count)
            || reader.rdel_blocks() != sealed.rdel_blocks
            || reader.min_seq() != sealed.min_seq
            || reader.is_mixed() != mixed
        {
            return Err(Error::CorruptBlock { id: footer });
        }
        // The descriptor does not describe the filter: the table does, in
        // the footer just verified, and `relocate_table` has checked its
        // block count against the table's length. This is the one place
        // a footer is read; from here on the manifest record speaks for
        // the table.
        let bloom_blocks =
            u16::try_from(reader.bloom_blocks()).map_err(|_| Error::CorruptBlock { id: footer })?;
        let bloom_len =
            u32::try_from(reader.bloom_len()).map_err(|_| Error::CorruptBlock { id: footer })?;
        let bloom_k = reader.bloom_k();
        // The ingested table may hold versions older than tombstones an
        // in-flight compaction job is about to drop (the job's drop floor
        // predates it), so the job restarts from scratch. Its scratch may
        // be lent to a detached merge: its slots stay held until its
        // lane's next step (ADR-0069).
        self.disown_jobs();
        // Graft into L0 through the atomic manifest commit, under the next
        // local id (the flush rule: the commit advances the counter).
        let id = self.manifest.next_table_id();
        let mut edit = ManifestEdit::new();
        edit.advance_next_table_id(id.checked_add(1).ok_or(Error::CounterExhausted)?);
        // The table may carry sequences from another history: the counter
        // must resume above them, or a later local write could lose to an
        // older ingested version under highest-sequence-wins.
        edit.raise_seq_high(self.next_seq.max(sealed.max_seq));
        edit.add::<D::Error>(
            0,
            sealed.placed_at(id, base, bloom_blocks, bloom_k, bloom_len),
        )?;
        self.commit_manifest(&edit).await?;
        // Commit point passed: the edit is applied; claim the slot —
        // strictly after the visibility point.
        self.next_seq = self.next_seq.max(sealed.max_seq);
        self.slots.claim(slot);
        Ok(Ingested { id, attached: true })
    }

    /// Whether the table at `src_base` of `remote` has the data blocks of
    /// the live table `t`. Relocation does not change those. There is one
    /// block buffer, so each pair is compared by its checksum and a 64-bit
    /// hash.
    async fn same_data<R>(
        device: &D,
        t: &TableRef<KEY_MAX>,
        remote: &R,
        src_base: u64,
        buf: &mut [u8; BLOCK],
    ) -> Result<bool, Error<D::Error>>
    where
        R: BlockDevice,
        R::Error: Into<D::Error>,
    {
        // Over the whole block a CRC would be the same for every one.
        let digest = |b: &[u8; BLOCK]| {
            let payload = &b[..BLOCK - sstable::CRC_LEN];
            (crate::crc::crc32(payload), fnv(FNV_OFFSET, payload))
        };
        for k in 0..t.data_blocks().ok_or(Error::CorruptManifest)? {
            let at = |base: u64| base.checked_add(k).ok_or(Error::CorruptManifest);
            let (src, own) = (at(src_base)?, at(t.first_block)?);
            poll_fn(|cx| remote.poll_read_block(cx, src, buf))
                .await
                .map_err(|e| Error::Device(e.into()))?;
            sstable::check_block_crc::<D::Error, BLOCK>(buf, src)?;
            let theirs = digest(buf);
            poll_fn(|cx| device.poll_read_block(cx, own, buf))
                .await
                .map_err(Error::Device)?;
            sstable::check_block_crc::<D::Error, BLOCK>(buf, own)?;
            if digest(buf) != theirs {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Copies `count` blocks from `remote` at `src_base` to the local
    /// device at `dst_base`, verifying each block's CRC as it lands.
    async fn copy_verified_blocks<R>(
        device: &mut D,
        remote: &R,
        src_base: u64,
        dst_base: u64,
        count: u32,
        buf: &mut [u8; BLOCK],
    ) -> Result<(), Error<D::Error>>
    where
        R: BlockDevice,
        R::Error: Into<D::Error>,
    {
        for k in 0..count {
            let src = src_base
                .checked_add(u64::from(k))
                .ok_or(Error::CorruptManifest)?;
            poll_fn(|cx| remote.poll_read_block(cx, src, buf))
                .await
                .map_err(|e| Error::Device(e.into()))?;
            sstable::check_block_crc::<D::Error, BLOCK>(buf, src)?;
            let dst = dst_base
                .checked_add(u64::from(k))
                .ok_or(Error::CorruptManifest)?;
            poll_fn(|cx| device.poll_write_block(cx, dst, buf))
                .await
                .map_err(Error::Device)?;
        }
        Ok(())
    }

    /// The sealed-table inventory: every table currently live at `level`
    /// (id, block range, key bounds, seq bounds, entry count,
    /// range-tombstone blocks — see [`TableRef`]). This is the polling
    /// endpoint for host-side policy loops — the tiered sweeper
    /// (`docs/tiered-sweeper.md`) and table-shipping replication — which
    /// enumerate tables to pick archive victims or replication units and
    /// then call [`Db::archive_plan`] on the chosen `(level, table_id)`.
    /// Returns `None` when `level` is out of range; an empty slice when
    /// the level holds no tables. Total: reads the in-memory manifest, no
    /// I/O, no failure modes.
    #[must_use]
    pub fn tables(&self, level: usize) -> Option<&[TableRef<KEY_MAX>]> {
        self.manifest.level(level)
    }

    /// This handle's node identity (see
    /// [`Config::with_node_id`](crate::Config::with_node_id)): the node its memtable versions carry in
    /// the replica LWW merge. `0` = legacy single-node.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.cfg.node_id
    }

    /// Stamps a sealed table's replica-merge origin: the `node_id` of the
    /// primary that sealed it and the `seal_wall` wall-clock (seconds) the
    /// host observed at the seal. Horton itself is clock-free — the host
    /// (usually the sweeper's seal log, which already observes every seal)
    /// supplies the time. Stamp promptly after the seal: until stamped, a
    /// table sorts as wall-clock 0, below every stamped table.
    ///
    /// Flush writes `(own_node, 0)` and ingest carries the sealed
    /// descriptor's origin, so this call fills in what the device couldn't
    /// know at write time. A stamp may fill in a missing piece once — the
    /// wall on an own-node `(node, 0)` flush output, or the whole origin
    /// on a legacy `(0, 0)` table — but a set `node_id` never changes
    /// hands and a stamp never replaces a set wall.
    ///
    /// The stamp is a position-preserving manifest edit (one atomic
    /// manifest write): the table keeps its level and slot. Filling in a
    /// wall is safe while a compaction job reads the table, detached or
    /// not: the job goes on, and its outputs take the wall. Versions the
    /// job has already moved into a committed output are covered too: the
    /// same write raises the wall of every table of the node whose
    /// sequence range meets this table's (ADR-0076). Once compaction has
    /// taken the whole table, the wall comes too late: the call returns
    /// `Ok(false)` and changes nothing. A claim of a
    /// legacy table abandons any compaction job in flight (what it
    /// committed stays; its lane's next step selects afresh). The job
    /// keeps its slots until that step, so a claim may run while the
    /// job's scratch is lent to
    /// [`Compaction::merge_detached`](crate::Compaction::merge_detached)
    /// (ADR-0069). Returns
    /// `Ok(true)` when stamped, `Ok(false)` when the table id is not
    /// attached (already archived, compacted away, or never existed —
    /// idempotent, safe to retry), and `Ok(true)` without a write when
    /// the identical stamp is already present.
    ///
    /// # Errors
    ///
    /// [`Error::StampConflict`] when the table is already stamped with a
    /// *different* origin — table ids are never reused, so this is a
    /// caller bug — when it is a mixed table or `node_id` is
    /// [`MIXED_NODE`], or when claiming a legacy table below level 0 would
    /// make it overlap `node_id`'s tables in its level, or sit out of key
    /// order among them (ADR-0067); stamp tables while they are at level
    /// 0. [`Error::Device`] on I/O failure.
    pub async fn stamp_table(
        &mut self,
        table_id: u32,
        node_id: u32,
        seal_wall: u64,
    ) -> Result<bool, Error<D::Error>> {
        self.ensure_open()?;
        let Some(cur) = self.manifest.find_table(table_id) else {
            return Ok(false);
        };
        // A mixed table's versions have their origins, and no node has
        // the id that marks one (ADR-0092).
        if cur.is_mixed() || node_id == MIXED_NODE {
            return Err(Error::StampConflict { id: table_id });
        }
        if cur.node_id == node_id && cur.seal_wall == seal_wall {
            return Ok(true);
        }
        // The wall may be filled in once, and a legacy `(0, 0)` table may
        // be claimed; anything else is a conflicting re-stamp.
        let wall_fill = cur.node_id == node_id && cur.seal_wall == 0;
        let legacy_claim = cur.node_id == 0 && cur.seal_wall == 0;
        if !(wall_fill || legacy_claim) {
            return Err(Error::StampConflict { id: table_id });
        }
        // A claim keeps the table where it is, so below level 0 it must
        // not break the per-node rule there (ADR-0067): the claimed table
        // would join `node_id`'s tables in its level, which must stay
        // disjoint and in key order.
        if legacy_claim && !self.claim_keeps_level_order(table_id, node_id) {
            return Err(Error::StampConflict { id: table_id });
        }
        let mut edit = ManifestEdit::new();
        if !self
            .manifest
            .stage_stamp::<D::Error>(&mut edit, table_id, node_id, seal_wall)?
        {
            return Ok(false);
        }
        // A claim moves the table to another node under any job in
        // flight: one that left it out as foreign would commit an output
        // of that node over it, and one that took it in would stamp the
        // claimed data with its old node. Those jobs restart from
        // scratch, as after an ingest; what they committed stays, and
        // their slots stay held until their lanes' next steps (ADR-0069).
        if legacy_claim {
            self.disown_jobs();
        }
        // After a failed or dropped commit, this one needs a number that
        // commit did not use (ADR-0058).
        self.settle_manifest().await?;
        self.commit_manifest(&edit).await?;
        Ok(true)
    }

    /// Whether table `id`, given to `node`, keeps `node`'s tables in its
    /// level disjoint and in key order: always at level 0, which holds
    /// overlapping tables; below it, `id` must end before each of
    /// `node`'s tables after it in the level and start after each before
    /// it (the per-node rule, ADR-0067).
    fn claim_keeps_level_order(&self, id: u32, node: u32) -> bool {
        for li in 1..LEVELS {
            let tables = self.manifest.level(li).unwrap_or(&[]);
            let Some(at) = tables.iter().position(|t| t.id == id) else {
                continue;
            };
            let t = &tables[at];
            let before = tables[..at]
                .iter()
                .filter(|u| u.node_id == node)
                .all(|u| u.last_key.as_slice() < t.first_key.as_slice());
            let after = tables[at + 1..]
                .iter()
                .filter(|u| u.node_id == node)
                .all(|u| t.last_key.as_slice() < u.first_key.as_slice());
            return before && after;
        }
        true
    }

    /// Plans the archival of one sealed table: returns its level and block
    /// range for upload, or `None` when `table_id` is not at `level`
    /// (already archived, compacted away, or never existed).
    ///
    /// The caller protocol:
    ///
    /// 1. Stream every block in `[plan.table.first_block,
    ///    plan.table.end_block())` — read through [`Db::device`] — to the
    ///    remote sink.
    /// 2. Confirm the bytes are durably stored remotely (the sink is the
    ///    caller's network code; horton never sees it).
    /// 3. Call [`Db::archive_commit`].
    ///
    /// Crash order is what makes this safe: a crash anywhere before the
    /// commit leaves the table in the manifest, so the upload simply
    /// repeats — the sink must therefore be idempotent per table id
    /// (re-uploading a fully uploaded table is always allowed). A crash
    /// during the commit is decided by the atomic manifest write: old
    /// slot (table still local, re-upload) or new slot (table gone, bytes
    /// already remote). The commit never runs before the upload is
    /// confirmed, so no crash can lose acknowledged data.
    ///
    /// Resurrection rule: the commit drops the table's tombstones and
    /// expiring values from local view, so
    /// [`archive_commit`](Db::archive_commit) refuses
    /// ([`Error::WouldResurrect`]) a table whose point or range tombstones
    /// still hide a value in any other table, the memtable, or any live
    /// snapshot, and one that holds a value with an expiry over an older
    /// value that outlives it (ADR-0079). Workloads that write each key
    /// once — sensor logs with timestamp keys — never trip it; with
    /// deletes, or TTLs on rewritten keys, compact the table down first.
    #[must_use]
    pub fn archive_plan(&self, level: usize, table_id: u32) -> Option<ArchivePlan<KEY_MAX>> {
        let tables = self.manifest.level(level)?;
        let table = tables.iter().find(|t| t.id == table_id)?;
        Some(ArchivePlan {
            level,
            table: *table,
        })
    }

    /// Commits an archival: drops the table from the manifest in one
    /// atomic manifest write and frees its table slot.
    ///
    /// Call only after the table's bytes are durably stored remotely —
    /// once this returns `Ok(true)` the data is gone locally by design.
    /// Returns `Ok(false)` when the table is no longer at `level`
    /// (idempotent: safe to retry after a crash that may or may not have
    /// committed, or when a concurrent compaction already merged it away —
    /// the uploaded bytes are still a valid copy of that data).
    ///
    /// A missing key stays missing: a table that hides an older value
    /// behind a tombstone or an expiry is refused. A key that still
    /// *has* a value can go back to an older one: when this table's
    /// version overwrote a version another table holds, reads return that
    /// older version once this one is archived. To avoid it, compact the
    /// versions together first, or archive the deepest level first and,
    /// within a level, the lowest [`max_seq`](TableRef::max_seq) first.
    /// `max_seq` alone is not enough across levels, and no order covers
    /// tables that came in through [`ingest_table`](Db::ingest_table),
    /// which join level 0 whatever their age (ADR-0079).
    ///
    /// Archiving an input of the in-flight compaction job aborts the job
    /// (its merge still reads the table); a later `compact_step` selects
    /// afresh.
    ///
    /// # Errors
    ///
    /// [`Error::WouldResurrect`] when removing the table could make a
    /// missing key read as an older value, now or once a value in the
    /// table expires; nothing changed. Compact first
    /// ([`request_compaction`](Db::request_compaction)), then archive.
    /// [`Error::Device`] on I/O failure. The manifest write is atomic:
    /// either the table is gone (all of it) or it is still fully present.
    pub async fn archive_commit(
        &mut self,
        level: usize,
        table_id: u32,
    ) -> Result<bool, Error<D::Error>> {
        self.ensure_open()?;
        let Some(plan) = self.archive_plan(level, table_id) else {
            return Ok(false);
        };
        // Resurrection-rule enforcement (v0.12): refuse to remove a table
        // whose deletion would resurrect a shadowed value in any live
        // view. v0.10's "only deeper tables are hazardous" prose was
        // incomplete — a same-level, shallower, or re-ingested older copy
        // can resurrect a value too — so the check reasons over every
        // other table, not just deeper levels. Pure reads: the database
        // is untouched on refusal.
        self.check_no_resurrection(&plan.table).await?;
        let slot = self.slot_of(&plan.table);
        if slot.is_some_and(|s| self.job_inputs() & (1u64 << s) != 0) {
            self.abort_job();
        }
        let mut edit = ManifestEdit::new();
        if !self
            .manifest
            .stage_remove::<D::Error>(&mut edit, level, table_id)?
        {
            return Ok(false);
        }
        edit.raise_seq_high(self.next_seq);
        // After a failed or dropped commit, this one needs a number that
        // commit did not use (ADR-0058).
        self.settle_manifest().await?;
        self.commit_manifest(&edit).await?;
        // Commit point passed: the edit is applied; free the table's slot
        // strictly after the visibility point.
        // The table's blocks are unreachable now; drop its cache entries
        // so their slots serve the hot set (hygiene — ids never repeat,
        // so stale entries could never be read).
        self.cache.invalidate_table(table_id);
        if let Some(slot) = slot {
            self.slots.free(slot);
        }
        Ok(true)
    }

    /// Resurrection-rule enforcement for [`Db::archive_commit`].
    ///
    /// Streams every tombstone and expiring value in `candidate` and, for
    /// the live view and every registered snapshot watermark, compares the
    /// current read against a read excluding the candidate table. If the
    /// key reads as missing, now or once its value expires, and the
    /// exclusion reveals a value then, the archival is refused with
    /// [`Error::WouldResurrect`]. Pure reads; the database is untouched.
    async fn check_no_resurrection(
        &self,
        candidate: &TableRef<KEY_MAX>,
    ) -> Result<(), Error<D::Error>> {
        let mut key = [0u8; KEY_MAX];
        let mut val = [0u8; VAL_MAX];
        self.check_points_no_resurrection(candidate, &mut key, &mut val)
            .await?;
        self.check_rdels_no_resurrection(candidate, &mut key, &mut val)
            .await
    }

    /// Whether `key`, read at `view`, could go from missing to a value
    /// when `candidate` is removed, at any `now`
    /// ([`model_archive_reveals`]). The read without the candidate comes
    /// first: it finds nothing for a key written once, the common case,
    /// and settles the answer alone.
    async fn removal_reveals(
        &self,
        candidate: &TableRef<KEY_MAX>,
        key: &[u8],
        val: &mut [u8; VAL_MAX],
        view: u64,
    ) -> Result<bool, Error<D::Error>> {
        // `now = 0` suppresses nothing: the rule compares the expiries.
        let after = self
            .read_point(key, val, view, 0, Some(candidate.id))
            .await?;
        if after.is_none() {
            return Ok(false);
        }
        let before = self.read_point(key, val, view, 0, None).await?;
        Ok(model_archive_reveals(
            before.map(|h| h.expire_at),
            after.map(|h| h.expire_at),
        ))
    }

    /// The point-entry half of [`check_no_resurrection`]: its own
    /// future, so the entry stream's block buffers and the rdel half's
    /// block buffer never coexist in the caller's future.
    ///
    /// [`check_no_resurrection`]: Self::check_no_resurrection
    // The block scratch is borrowed across each stream read on purpose
    // (ADR-0050), never across a probe; `try_borrow_mut` turns a
    // contended borrow into `Busy`, never a panic.
    #[allow(clippy::await_holding_refcell_ref)]
    async fn check_points_no_resurrection(
        &self,
        candidate: &TableRef<KEY_MAX>,
        key: &mut [u8; KEY_MAX],
        val: &mut [u8; VAL_MAX],
    ) -> Result<(), Error<D::Error>> {
        // The stream reads through the `Db`'s block scratch, which no
        // read below holds across a fill: `read_point` borrows it only
        // while it runs (ADR-0050).
        let busy = |_| Error::Busy;
        let mut stream = EntryStream::<D, BLOCK, KEY_MAX, VAL_MAX>::new(self.wal.device());
        stream
            .open(
                candidate,
                &mut *self.get_scratch.try_borrow_mut().map_err(busy)?,
            )
            .await?;
        // Copy the head key out so the stream borrow ends before the
        // read probes below.
        while let Some((k, seq, can_hide)) = stream.head() {
            let klen = k.len();
            key[..klen].copy_from_slice(k);
            // Where other nodes' tables cover the key, any version can
            // hide one: it holds back its own node's older version, which
            // may outrank the tombstone of another node (ADR-0094).
            if can_hide || self.manifest.several_nodes_over(&key[..klen], None) {
                // The live view plus every registered snapshot watermark.
                // Both probes use the same view watermark: a view whose
                // watermark predates the entry cannot see it and is
                // skipped, and for every other view the two reads differ
                // only by the candidate. (Reading the alternate at
                // `view.min(seq)` would hide later protective tombstones
                // and falsely report a resurrection.)
                let views = core::iter::once(u64::MAX)
                    .chain(self.snapshots[..self.n_snapshots].iter().copied());
                for view in views {
                    if seq > view {
                        continue;
                    }
                    if self
                        .removal_reveals(candidate, &key[..klen], val, view)
                        .await?
                    {
                        return Err(Error::WouldResurrect {
                            table: candidate.id,
                        });
                    }
                }
            }
            if !stream
                .advance(&mut *self.get_scratch.try_borrow_mut().map_err(busy)?)
                .await?
            {
                break;
            }
        }
        Ok(())
    }

    /// The range-tombstone half of [`check_no_resurrection`].
    ///
    /// [`check_no_resurrection`]: Self::check_no_resurrection
    async fn check_rdels_no_resurrection(
        &self,
        candidate: &TableRef<KEY_MAX>,
        key: &mut [u8; KEY_MAX],
        val: &mut [u8; VAL_MAX],
    ) -> Result<(), Error<D::Error>> {
        // Range tombstones: detaching the candidate must not resurrect a
        // key the tombstone currently hides. For each tombstone, the live
        // view plus every snapshot that can see it must observe no
        // difference with the candidate excluded. Two conservative,
        // bounded checks (full key enumeration would be O(database)):
        //
        // 1. No other table's key range may overlap the tombstone range —
        //    a deeper table could hold a key this tombstone hides.
        // 2. No memtable point key inside the range may flip from
        //    hidden to visible when the candidate is excluded.
        //
        // Refusal is the safe answer; the documented remedy is to
        // compact first (merging the tombstone into the overlapping
        // table), then archive.
        let mut raw = [0u8; BLOCK];
        let rdel_first = candidate.rdel_first().ok_or(Error::CorruptBlock {
            id: candidate.first_block,
        })?;
        let mut b = 0u32;
        while b < candidate.rdel_blocks {
            let id = rdel_first
                .checked_add(u64::from(b))
                .ok_or(Error::CorruptBlock {
                    id: candidate.first_block,
                })?;
            poll_fn(|cx| self.wal.device().poll_read_block(cx, id, &mut raw))
                .await
                .map_err(Error::Device)?;
            let count = sstable::rdel_block_count::<D::Error, BLOCK>(&raw, id)?;
            let mut off = 0usize;
            let mut i = 0usize;
            while i < count {
                // Bounded by the stored count: the count/CRC trailer is
                // never parsed as entries.
                let (e, next) = sstable::rdel_parse_at(&raw[..], off)
                    .map_err(|()| Error::CorruptBlock { id })?;
                self.check_rdel_no_resurrection(candidate, e.start, e.end, e.seq, key, val)
                    .await?;
                off = next;
                i += 1;
            }
            b += 1;
        }
        Ok(())
    }

    /// One range tombstone's share of the archival resurrection review.
    /// Refuses with [`Error::WouldResurrect`] unless the tombstone
    /// provably shadows nothing outside the candidate.
    async fn check_rdel_no_resurrection(
        &self,
        candidate: &TableRef<KEY_MAX>,
        start: &[u8],
        end: &[u8],
        seq: u64,
        key: &mut [u8; KEY_MAX],
        val: &mut [u8; VAL_MAX],
    ) -> Result<(), Error<D::Error>> {
        let refuse = || Error::WouldResurrect {
            table: candidate.id,
        };
        // Table bounds are inclusive; the tombstone end is exclusive, so
        // treating it as inclusive is conservative (a table starting
        // exactly at `end` holds no covered key, but flagging it only
        // skips an archive, never a result).
        let start_b = KeyBound::from_slice(start).ok_or(Error::CorruptBlock {
            id: candidate.first_block,
        })?;
        let end_b = KeyBound::from_slice(end).ok_or(Error::CorruptBlock {
            id: candidate.first_block,
        })?;
        for lvl in 0..LEVELS {
            let tables = self
                .manifest
                .level(lvl)
                .ok_or(Error::BadLevel { level: lvl })?;
            for t in tables {
                if t.id != candidate.id && ranges_overlap(t.first_key, t.last_key, start_b, end_b) {
                    return Err(refuse());
                }
            }
        }
        // The live view plus every registered snapshot watermark. A view
        // whose watermark predates the tombstone cannot see it and is
        // skipped, mirroring the point-tombstone review.
        let views =
            core::iter::once(u64::MAX).chain(self.snapshots[..self.n_snapshots].iter().copied());
        for view in views {
            if seq > view {
                continue;
            }
            // The memtable iterator is key-ascending, so the range walk
            // stops at `end`. Range-tombstone slots are skipped (they
            // affect both reads equally); memtable point tombstones are
            // skipped (they win in both reads, so no flip is possible).
            for entry in &self.table {
                let k = entry.key;
                if k < start {
                    continue;
                }
                if k >= end {
                    break;
                }
                if entry.range_del || entry.tombstone {
                    continue;
                }
                let klen = k.len();
                key[..klen].copy_from_slice(k);
                if self
                    .removal_reveals(candidate, &key[..klen], val, view)
                    .await?
                {
                    return Err(refuse());
                }
            }
        }
        Ok(())
    }
}
