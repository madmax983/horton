//! Opening a store whose log outgrows the memtable (ADR-0085).
//!
//! A build with a larger memtable wrote the log. `open()` then does what
//! a `flush()` under that build would have done: it writes the log's
//! records into one level-0 table. The memtable cannot hold them all, so
//! this is an external sort: each pass replays the whole log and keeps
//! the next memtable's worth of records in table order.

use super::Db;
use crate::device::{BlockDevice, RECOVERY_READS};
use crate::error::Error;
use crate::manifest::KeyBound;
use crate::memtable::MemTable;
use crate::sstable;
use crate::wal::{Decoded, Op, RecoverState, Replay, WalWriter};
use core::cmp::Ordering;

/// Loads the log into the memtable while it fits, and counts it.
pub(super) struct LogLoad<
    'a,
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    table: &'a mut MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    fits: bool,
    count: LogCount,
}

/// How many records of each kind the log holds.
#[derive(Debug, Clone, Copy)]
pub(super) struct LogCount {
    points: u64,
    rdels: u64,
}

impl<'a, const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    LogLoad<'a, CAP, ARENA, KEY_MAX, VAL_MAX>
{
    pub(super) const fn new(table: &'a mut MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>) -> Self {
        Self {
            table,
            fits: true,
            count: LogCount {
                points: 0,
                rdels: 0,
            },
        }
    }

    /// `None` when the memtable holds the whole log; else what the log
    /// holds.
    pub(super) const fn overflow(&self) -> Option<LogCount> {
        if self.fits { None } else { Some(self.count) }
    }
}

impl<const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize> Replay
    for LogLoad<'_, CAP, ARENA, KEY_MAX, VAL_MAX>
{
    fn record<E>(&mut self, rec: &Decoded<'_>) -> Result<(), Error<E>> {
        if rec.op == Op::RangeDelete {
            self.count.rdels += 1;
        } else {
            self.count.points += 1;
        }
        if self.fits {
            match self.table.record::<E>(rec) {
                Err(Error::TableFull | Error::ArenaFull) => self.fits = false,
                r => return r,
            }
        }
        Ok(())
    }
}

/// A place in table order: key ascending, then sequence number descending.
#[derive(Clone, Copy)]
struct Place<const KEY_MAX: usize> {
    key: KeyBound<KEY_MAX>,
    seq: u64,
}

impl<const KEY_MAX: usize> Place<KEY_MAX> {
    fn of<E>(key: &[u8], seq: u64) -> Result<Self, Error<E>> {
        let key = KeyBound::from_slice(key).ok_or(Error::KeyTooLarge {
            len: key.len(),
            max: KEY_MAX,
        })?;
        Ok(Self { key, seq })
    }

    /// Where the record `(key, seq)` stands relative to this place.
    fn cmp_record(&self, key: &[u8], seq: u64) -> Ordering {
        key.cmp(self.key.as_slice()).then(self.seq.cmp(&seq))
    }
}

/// One pass: keeps the records of one kind that come first in table order
/// after `after`, as many as the memtable holds.
struct Window<'a, const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize>
{
    table: &'a mut MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    /// Range tombstones, or everything else.
    rdels: bool,
    /// The last record earlier passes wrote.
    after: Option<Place<KEY_MAX>>,
    /// The first record that did not fit: from here on, a later pass.
    until: Option<Place<KEY_MAX>>,
}

impl<const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize> Replay
    for Window<'_, CAP, ARENA, KEY_MAX, VAL_MAX>
{
    fn record<E>(&mut self, rec: &Decoded<'_>) -> Result<(), Error<E>> {
        let past = |p: &Place<KEY_MAX>| p.cmp_record(rec.key, rec.seq);
        if (rec.op == Op::RangeDelete) != self.rdels
            || self.after.as_ref().is_some_and(|p| past(p).is_le())
            || self.until.as_ref().is_some_and(|p| past(p).is_ge())
        {
            return Ok(());
        }
        loop {
            let full = match self.table.record::<E>(rec) {
                Err(e @ (Error::TableFull | Error::ArenaFull)) => e,
                r => return r,
            };
            // Make room by leaving the last record in order to a later
            // pass: this one, or the last one held.
            let Some(last) = self.table.last() else {
                // Too large for the memtable even when empty.
                return Err(full);
            };
            let last = Place::of::<E>(last.key, last.seq)?;
            if last.cmp_record(rec.key, rec.seq).is_gt() {
                self.until = Some(Place::of::<E>(rec.key, rec.seq)?);
                return Ok(());
            }
            self.until = Some(last);
            self.table.evict_last();
        }
    }
}

/// The range-tombstone section [`LogPasses::write_rdels`] wrote.
struct RdelSection<const KEY_MAX: usize> {
    blocks: u32,
    count: u64,
    first: KeyBound<KEY_MAX>,
    max_end: KeyBound<KEY_MAX>,
    max_seq: u64,
    min_seq: u64,
}

impl<const KEY_MAX: usize> RdelSection<KEY_MAX> {
    const EMPTY: Self = Self {
        blocks: 0,
        count: 0,
        first: KeyBound::EMPTY,
        max_end: KeyBound::EMPTY,
        max_seq: 0,
        min_seq: u64::MAX,
    };
}

/// The log being read again, one memtable's worth at a time.
struct LogPasses<
    'a,
    D: BlockDevice,
    const BLOCK: usize,
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    wal: &'a mut WalWriter<D, BLOCK>,
    table: &'a mut MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    /// The first block of the log, and the flush floor.
    from: u64,
    floor: u64,
    /// What the first replay of the log found.
    seen: &'a RecoverState,
}

impl<
    D: BlockDevice,
    const BLOCK: usize,
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> LogPasses<'_, D, BLOCK, CAP, ARENA, KEY_MAX, VAL_MAX>
{
    /// Fills the memtable with the next records of one kind in table
    /// order, after `after`. Returns the place the next pass goes on
    /// after, or `None` when these were the last.
    ///
    /// A pass must find what the first replay found: a glitch on the bus
    /// can cut one replay short (ADR-0061), and a table written from it
    /// would lose the rest of the log.
    async fn load(
        &mut self,
        rdels: bool,
        after: Option<Place<KEY_MAX>>,
    ) -> Result<Option<Place<KEY_MAX>>, Error<D::Error>> {
        for _ in 0..RECOVERY_READS {
            self.table.clear();
            let mut window = Window {
                table: &mut *self.table,
                rdels,
                after,
                until: None,
            };
            let got = self.wal.replay(&mut window, self.from, self.floor).await?;
            let more = window.until.is_some();
            if (got.records, got.max_seq, got.blocks_used)
                == (self.seen.records, self.seen.max_seq, self.seen.blocks_used)
            {
                return match self.table.last() {
                    Some(last) if more => Place::of(last.key, last.seq).map(Some),
                    _ => Ok(None),
                };
            }
        }
        Err(Error::CorruptWal { offset: self.from })
    }

    /// Writes every range tombstone of the log as a table section of at
    /// most `limit` blocks at `base`, through the block buffer `buf`.
    async fn write_rdels(
        &mut self,
        base: u64,
        limit: u32,
        buf: &mut [u8; BLOCK],
        out: &mut RdelSection<KEY_MAX>,
    ) -> Result<(), Error<D::Error>> {
        let bound = |key: &[u8]| KeyBound::from_slice(key).ok_or(Error::EmptyKey);
        let mut w = sstable::RdelWriter::<BLOCK>::new(base, buf).with_block_limit(limit);
        let mut pass = Some(None);
        while let Some(after) = pass {
            pass = self.load(true, after).await?.map(Some);
            for e in self.table.iter() {
                out.count += 1;
                out.first = out.first.min(bound(e.key)?);
                out.max_end = out.max_end.max(bound(e.val)?);
                out.max_seq = out.max_seq.max(e.seq);
                out.min_seq = out.min_seq.min(e.seq);
                let entry = sstable::RdelEntry {
                    start: e.key,
                    end: e.val,
                    seq: e.seq,
                };
                w.push(self.wal.device_mut(), entry).await?;
            }
        }
        out.blocks = w.finish(self.wal.device_mut()).await?;
        Ok(())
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
    /// Writes a log the memtable cannot hold into one level-0 table and
    /// moves `wal_head` past it, in one manifest commit: what
    /// [`flush`](Db::flush) does. `count` and `seen` are what the first
    /// replay found. Leaves the memtable empty. Until the commit lands the
    /// log is untouched, and the next open starts over.
    ///
    /// The table fits a slot: it is the one the build that wrote the log
    /// would have flushed, and the memtable sizes do not move the layout.
    /// It is stored raw also when the config compresses level 0: the
    /// block the compressor would stage in is the writer's data block
    /// here, so that `open()` holds none of its own (ADR-0054).
    pub(super) async fn flush_log(
        &mut self,
        count: &LogCount,
        seen: &RecoverState,
    ) -> Result<(), Error<D::Error>> {
        // As in `flush`: room first, before any I/O.
        let slot = if self.manifest.l0_is_full() {
            Err(self.no_room())
        } else {
            self.free_slot_for(1)
        };
        self.awaits_room = matches!(slot, Err(Error::NeedsCompaction));
        let slot = slot?;
        let base = self.slots.slot_base(slot);
        let k = sstable::TableWriter::<BLOCK, BLOOM_BYTES, KEY_MAX>::probes_for(count.points);
        let bloom = sstable::BloomShape::for_entries(BLOOM_BYTES, BLOCK, count.points);
        // Blocks for the data and range-tombstone sections together.
        let room = self
            .slots
            .slot_blocks()
            .checked_sub(u64::from(bloom.blocks) + 2)
            .ok_or(Error::TableTooLarge)?;
        let mut log = LogPasses {
            from: self.manifest.wal_head(),
            floor: self.manifest.flushed_seq(),
            wal: &mut self.wal,
            table: &mut self.table,
            seen,
        };
        let mut w = sstable::TableWriter::<BLOCK, BLOOM_BYTES, KEY_MAX, _, _>::with_buffers(
            base,
            k,
            self.get_scratch.get_mut(),
            self.decomp_scratch.get_mut(),
        )
        .with_block_limit(room);
        // `Some(after)` while a pass is due.
        let mut pass = (count.points > 0).then_some(None);
        while let Some(after) = pass {
            pass = log.load(false, after).await?.map(Some);
            for e in log.table.iter().map(sstable::SstEntry::from) {
                w.push(log.wal.device_mut(), e, None).await?;
            }
        }
        let data_blocks = w.seal_data(log.wal.device_mut(), None).await?;
        // The range tombstones, through the writer's idle data block.
        let rdel_room = u32::try_from(room - data_blocks).unwrap_or(u32::MAX);
        let rdel_base = base.checked_add(data_blocks).ok_or(Error::TableTooLarge)?;
        let mut rdels = RdelSection::EMPTY;
        if count.rdels > 0 {
            log.write_rdels(rdel_base, rdel_room, w.spare_block(), &mut rdels)
                .await?;
        }
        let done = w
            .finish_meta(log.wal.device_mut(), rdels.blocks, rdels.min_seq)
            .await?;
        if (done.entry_count, rdels.count) != (count.points, count.rdels) {
            // Every pass found the whole log, so every record was written
            // once; a table that says otherwise must not be committed.
            return Err(Error::CorruptWal { offset: log.from });
        }
        let id = self.manifest.next_table_id();
        let total = data_blocks
            .saturating_add(u64::from(rdels.blocks))
            .saturating_add(u64::from(bloom.blocks) + 2);
        let tref = Self::flush_tref(
            self.cfg.node_id,
            id,
            base,
            total,
            (bloom, k),
            &sstable::TablePlan {
                data_blocks,
                entry_count: done.entry_count,
                max_seq: done.max_seq,
                min_seq: done.min_seq,
                first_key: done.first_key,
                last_key: done.last_key,
            },
            &sstable::RdelPlan {
                blocks: rdels.blocks,
                first: (rdels.count > 0).then_some(rdels.first.as_slice()),
                max_end: (rdels.count > 0).then_some(rdels.max_end.as_slice()),
                max_seq: rdels.max_seq,
                min_seq: rdels.min_seq,
            },
        )?;
        let (edit, wrap) = self.flush_edit(tref)?;
        self.commit_manifest(&edit).await?;
        self.flush_landed(slot, wrap);
        Ok(())
    }
}
