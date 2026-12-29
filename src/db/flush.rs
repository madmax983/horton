//! Flush: the memtable becomes one `SSTable` in a free table slot.

use super::{Db, Unapplied};
use crate::compress::{CompressScratch, Compressor};
use crate::device::BlockDevice;
use crate::error::Error;
use crate::manifest::{KeyBound, ManifestEdit, TableRef};
use crate::memtable::MemTable;
use crate::sstable;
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
    /// With nothing unflushed: wraps the WAL when the region is
    /// exhausted, and moves `wal_head` past the records a failed commit
    /// left in the WAL (see [`Unapplied`]), so they no longer count
    /// against the memtable. Otherwise a no-op.
    ///
    /// The `wal_head` move rides a manifest commit, so it stays atomic with
    /// the flush; stale pre-wrap blocks are skipped at recovery by the
    /// sequence floor (see `WalWriter::recover_from`).
    async fn retire_wal(&mut self) -> Result<(), Error<D::Error>> {
        let full = self.wal_spent();
        if !full && self.unapplied == Unapplied::NONE {
            return Ok(());
        }
        // Safe: the memtable is empty, and every WAL record not yet flushed
        // into a table is replayed into the memtable at open — so no live
        // records exist. (Stale pre-wrap blocks may still sit between
        // `wal_head` and the append position; the sequence floor skips them
        // at recovery.)
        let mut edit = ManifestEdit::new();
        edit.set_wal_head(if full {
            self.cfg.wal_start
        } else {
            self.wal.next_block()
        });
        // Every issued mutation has left the WAL: the memtable is empty,
        // and a failed commit's records were never acknowledged.
        edit.note_flushed(self.next_seq);
        self.commit_manifest(&edit).await?;
        self.wal_head_moved(full);
        Ok(())
    }

    /// The WAL region does not hold the next commit: no block is left, or
    /// fewer than the last commit refused with `WalFull` needed (a batch
    /// may span blocks, ADR-0029). A flush wraps it then, so `WalFull`
    /// always has a flush for its remedy. The blocks skipped are reused on
    /// the next pass.
    fn wal_spent(&self) -> bool {
        self.wal.blocks_left() < self.wal_wanted.max(1)
    }

    /// After a manifest commit moved `wal_head` to the append position
    /// (or, when `wrapped`, back to `wal_start`): appending restarts at
    /// `wal_start` if wrapped, and no record a failed commit left behind
    /// lies past `wal_head` any more (see [`Unapplied`]).
    fn wal_head_moved(&mut self, wrapped: bool) {
        if wrapped {
            self.wal_wanted = 1;
            self.wal.reset_to(self.cfg.wal_start);
        }
        self.unapplied = Unapplied::NONE;
    }

    /// Flushes the device, which makes durable any blocks a failed commit
    /// left unflushed. Every commit that returns leaves the stage empty, so
    /// records in it are a dropped commit's: they are discarded, not
    /// written (ADR-0088).
    pub(super) async fn sync_wal(&mut self) -> Result<(), Error<D::Error>> {
        self.wal.truncate_stage(0);
        self.wal.commit().await?;
        self.unapplied.unsynced = false;
        Ok(())
    }

    /// Writes the memtable's range-tombstone section at `base` through
    /// the block buffer `buf`, returning the blocks written.
    async fn write_flush_rdel(
        device: &mut D,
        table: &MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
        base: u64,
        buf: &mut [u8; BLOCK],
    ) -> Result<u32, Error<D::Error>> {
        sstable::write_rdel_blocks::<D, BLOCK>(device, base, buf, Self::rdel_entries(table)).await
    }

    /// The memtable's range tombstones, in key order.
    fn rdel_entries(
        table: &MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    ) -> impl Iterator<Item = sstable::RdelEntry<'_>> {
        table
            .iter()
            .filter(|e| e.range_del)
            .map(|e| sstable::RdelEntry {
                start: e.key,
                end: e.val,
                seq: e.seq,
            })
    }

    /// Builds the flushed table's [`TableRef`]. Key bounds and `max_seq`
    /// cover both sections: range tombstones participate in table pruning
    /// and winner selection.
    pub(super) fn flush_tref(
        node_id: u32,
        id: u32,
        base: u64,
        total: u64,
        (bloom, bloom_k): (sstable::BloomShape, u8),
        plan: &sstable::TablePlan<KEY_MAX>,
        rdel_plan: &sstable::RdelPlan<'_>,
    ) -> Result<TableRef<KEY_MAX>, Error<D::Error>> {
        let rdel_first = rdel_plan
            .first
            .and_then(KeyBound::from_slice)
            .unwrap_or(KeyBound::EMPTY);
        let rdel_last = rdel_plan
            .max_end
            .and_then(KeyBound::from_slice)
            .unwrap_or(KeyBound::EMPTY);
        Ok(TableRef {
            id,
            first_block: base,
            block_count: u32::try_from(total).map_err(|_| Error::TableTooLarge)?,
            first_key: plan.first_key.min(rdel_first),
            last_key: plan.last_key.max(rdel_last),
            max_seq: plan.max_seq.max(rdel_plan.max_seq),
            min_seq: plan.min_seq.min(rdel_plan.min_seq),
            entry_count: u32::try_from(plan.entry_count).map_err(|_| Error::TableTooLarge)?,
            rdel_blocks: rdel_plan.blocks,
            // What the writer put in the footer: readers take it from
            // here.
            bloom_blocks: u16::try_from(bloom.blocks).map_err(|_| Error::TableTooLarge)?,
            bloom_k,
            bloom_len: u32::try_from(bloom.len).map_err(|_| Error::TableTooLarge)?,
            // The memtable holds this handle's own mutations; the
            // wall-clock half of the origin arrives post-seal via
            // Db::stamp_table (horton is clock-free).
            node_id,
            seal_wall: 0,
        })
    }

    /// Flushes the memtable into a new `SSTable` and commits the manifest.
    ///
    /// Protocol: commit the WAL (every acked mutation is durable) → plan the
    /// table → stream its blocks → commit the manifest (the single atomic
    /// visibility point) → clear the memtable. A crash before the manifest
    /// commit leaves the old manifest plus a replayable WAL; a crash after
    /// leaves the new state. Never a mix.
    ///
    /// The table goes into a free slot of the table region (see
    /// [`SlotMap`](crate::slots::SlotMap)), claimed only once the manifest commit lands, so a
    /// returned I/O error leaves the in-memory state exactly as it was and
    /// the flush can simply be retried.
    ///
    /// When the WAL region is exhausted (no block left, or fewer than a
    /// batch refused with [`Error::WalFull`] needs), the flush wraps it: every record is flushed at that point, so
    /// `wal_head` restarts at `wal_start` in the same atomic manifest
    /// commit, giving the WAL an unbounded lifetime. Stale pre-wrap blocks
    /// are skipped at recovery by the sequence floor.
    ///
    /// A flush with an empty memtable still commits the WAL and wraps it if
    /// exhausted, and is otherwise a no-op.
    ///
    /// # Errors
    ///
    /// [`Error::NeedsCompaction`] when level 0 is full, or no table slot
    /// is free beyond the compaction reserve and compaction can free one:
    /// run [`compact_step`](Db::compact_step) until
    /// [`Progress::Done`](crate::Progress::Done), then retry.
    /// [`Error::RegionFull`] when no slot is free and compaction has
    /// nothing to do, or [`Error::TooManyNodes`] when that is because the
    /// store holds tables of more than [`MAX_NODES`](Db::MAX_NODES) nodes.
    /// [`Error::TableTooLarge`] when the table's index or
    /// range-tombstone section would overflow its budget.
    /// [`Error::Device`] on I/O failure.
    pub async fn flush(&mut self) -> Result<(), Error<D::Error>> {
        self.ensure_open()?;
        // A manifest a failed commit may have left names the slot this
        // flush is about to write: settle it first (ADR-0058).
        self.settle_manifest().await?;
        // Every acked mutation must be durable in the WAL or the new table.
        self.sync_wal().await?;
        if self.table.is_empty() {
            // No table to write, but the WAL may need wrapping, or moving
            // past a failed commit's records.
            self.retire_wal().await?;
            return Ok(());
        }
        // Fail before doing I/O when level 0 cannot take another table;
        // `add_l0_table` re-checks authoritatively below.
        if self.manifest.l0_is_full() {
            return Err(self.no_room());
        }
        // Pass 1: pure computation of the table shape. Point entries and
        // range tombstones are planned separately: the rdel section sits
        // *before* the data section on device.
        let plan = sstable::plan_table::<D::Error, BLOCK, KEY_MAX>(
            self.table
                .iter()
                .filter(|e| !e.range_del)
                .map(sstable::SstEntry::from),
        )?;
        let rdel_plan =
            sstable::plan_rdel_blocks::<D::Error, BLOCK>(Self::rdel_entries(&self.table))?;
        // The entry count is known, so the filter's size and its probe
        // count are exact.
        let k = sstable::TableWriter::<BLOCK, BLOOM_BYTES, KEY_MAX>::probes_for(plan.entry_count);
        let bloom = sstable::BloomShape::for_entries(BLOOM_BYTES, BLOCK, plan.entry_count);
        let total = u64::from(rdel_plan.blocks)
            .checked_add(plan.data_blocks)
            .and_then(|n| n.checked_add(u64::from(bloom.blocks)))
            .and_then(|n| n.checked_add(2))
            .ok_or(Error::TableTooLarge)?;
        // Pick a free slot; it is claimed only once the manifest commit
        // below has landed.
        let slot = self.free_slot_for(total)?;
        let base = self.slots.slot_base(slot);
        // Pass 2: stream the blocks — the data section at `base`, then the
        // rdel section right after it, then bloom/index/footer. `cs` is
        // this flush's compressor: when the config compresses level 0
        // (not by default, ADR-0030), every data block is trial-compressed
        // and the compressed form kept when it saves enough, its stream
        // staged in the decompression buffer, which nothing reads during
        // a flush (ADR-0050). The writer's block limit is the planned
        // data-block count: plan and writer share one packing rule, so it
        // is never reached — but a mismatch fails loudly instead of
        // overrunning the slot. The rdel section is written through the
        // writer's data buffer, idle between `seal_data` and `finish_meta`.
        // The writer builds its index in the `Db`'s read scratch, which
        // nothing else touches until the manifest commit below, after the
        // writer is done (ADR-0054).
        let mut scratch = self.cfg.compresses(0).then(CompressScratch::<BLOCK>::new);
        {
            let device = self.wal.device_mut();
            let mut cs = Compressor::lend(&mut scratch, self.decomp_scratch.get_mut());
            let table = &self.table;
            let mut w = sstable::TableWriter::<BLOCK, BLOOM_BYTES, KEY_MAX, _>::with_index(
                base,
                k,
                self.get_scratch.get_mut(),
            )
            .with_block_limit(plan.data_blocks);
            for e in table
                .iter()
                .filter(|e| !e.range_del)
                .map(sstable::SstEntry::from)
            {
                w.push(&mut *device, e, cs.as_mut()).await?;
            }
            let data_blocks = w.seal_data(&mut *device, cs.as_mut()).await?;
            debug_assert_eq!(data_blocks, plan.data_blocks);
            let rdel_base = base.checked_add(data_blocks).ok_or(Error::TableTooLarge)?;
            let rdel_written =
                Self::write_flush_rdel(&mut *device, table, rdel_base, w.spare_block()).await?;
            debug_assert_eq!(rdel_written, rdel_plan.blocks);
            let done = w
                .finish_meta(&mut *device, rdel_written, rdel_plan.min_seq)
                .await?;
            debug_assert_eq!(
                (done.bloom_blocks, done.bloom_len as usize, done.bloom_k),
                (bloom.blocks, bloom.len, k)
            );
        }
        let tref = Self::flush_tref(
            self.cfg.node_id,
            self.manifest.next_table_id(),
            base,
            total,
            (bloom, k),
            &plan,
            &rdel_plan,
        )?;
        let (edit, wrap) = self.flush_edit(tref)?;
        self.commit_manifest(&edit).await?;
        self.flush_landed(slot, wrap);
        Ok(())
    }

    /// The manifest change that makes `tref`, a table of every unflushed
    /// record, visible in level 0 and moves the WAL past those records;
    /// and whether the WAL wraps with it. Its commit is the atomic
    /// visibility point. Staged as an edit, applied in memory only once
    /// the commit lands, so a returned I/O error leaves the in-memory
    /// state exactly as it was and the flush can simply be retried.
    pub(super) fn flush_edit(
        &self,
        tref: TableRef<KEY_MAX>,
    ) -> Result<(ManifestEdit<KEY_MAX>, bool), Error<D::Error>> {
        let mut edit = ManifestEdit::new();
        edit.advance_next_table_id(tref.id.checked_add(1).ok_or(Error::CounterExhausted)?);
        edit.add::<D::Error>(0, tref)?;
        // Advance the WAL head past the flushed records; wrap the region
        // when it is exhausted. Folded into this same atomic commit, so no
        // extra crash window opens between the wrap and its durability.
        let wrap = self.wal_spent();
        edit.set_wal_head(if wrap {
            self.cfg.wal_start
        } else {
            self.wal.next_block()
        });
        // Every issued mutation is now in a table or behind `wal_head`:
        // raise the persisted replay floor with this same commit.
        edit.note_flushed(self.next_seq);
        Ok((edit, wrap))
    }

    /// After the commit of a [`flush_edit`](Self::flush_edit): claims the
    /// table's slot and drops the memtable, whose contents now live in
    /// the table.
    pub(super) fn flush_landed(&mut self, slot: u32, wrap: bool) {
        self.slots.claim(slot);
        self.table.clear();
        self.wal_head_moved(wrap);
    }
}
