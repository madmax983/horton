//! Fixed-capacity sorted memtable over a bump arena.
//!
//! Entries are kept in arrival order, and a sorted view of their
//! positions orders them by key bytes, with sequence numbers descending
//! within each key's run (ADR-0026: an insert shifts 4-byte positions,
//! not the entries). Key/value bytes live in a single bump-allocated
//! arena. Every mutation adds a fresh entry — nothing is ever replaced
//! in place — so a key's run holds its full version history newest-first.
//! Snapshot reads need those older versions; the live view simply takes
//! the run's first entry. Flush drains the runs into an `SSTable` in
//! order, preserving the per-key sequence ordering the read paths rely
//! on.

use crate::error::Error;
use crate::manifest::KeyBound;

/// One entry. `key_off`/`val_off` are byte offsets into the arena.
#[derive(Debug, Clone, Copy)]
struct Slot {
    key_off: u32,
    key_len: u16,
    val_off: u32,
    val_len: u16,
    seq: u64,
    tombstone: bool,
    /// True for a range tombstone: `key` is the inclusive start, the
    /// value bytes hold the exclusive end.
    range_del: bool,
    /// Absolute expiry tick for TTL puts; 0 = no expiry.
    expire_at: u64,
}

impl Slot {
    const EMPTY: Self = Self {
        key_off: 0,
        key_len: 0,
        val_off: 0,
        val_len: 0,
        seq: 0,
        tombstone: false,
        range_del: false,
        expire_at: 0,
    };
}

/// What [`MemTable::get`] returns for a slot.
#[derive(Debug, Clone, Copy)]
pub struct Lookup<'a> {
    /// The stored value bytes (empty for tombstones).
    pub val: &'a [u8],
    /// Sequence number of the mutation that wrote this entry.
    pub seq: u64,
    /// True when this entry is a deletion marker.
    pub tombstone: bool,
    /// Absolute expiry tick; 0 = no expiry. Reads suppress the value when
    /// `expire_at <= now`.
    pub expire_at: u64,
}

/// One memtable entry, borrowed. Yielded by [`MemTable::iter`] in
/// key-ascending, sequence-descending order.
#[derive(Debug, Clone, Copy)]
pub struct Entry<
    'a,
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    /// Key bytes.
    pub key: &'a [u8],
    /// Value bytes (empty for tombstones; the range end for range
    /// tombstones).
    pub val: &'a [u8],
    /// Sequence number of the mutation that wrote this entry.
    pub seq: u64,
    /// True when this entry is a deletion marker.
    pub tombstone: bool,
    /// True for a range tombstone: `key` is the inclusive start, `val` the
    /// exclusive end.
    pub range_del: bool,
    /// Absolute expiry tick; 0 = no expiry.
    pub expire_at: u64,
}

/// Key-ascending, sequence-descending iterator over memtable entries.
#[derive(Debug, Clone)]
pub struct Iter<
    'a,
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    table: &'a MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>,
    idx: usize,
}

impl<'a, const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize> Iterator
    for Iter<'a, CAP, ARENA, KEY_MAX, VAL_MAX>
{
    type Item = Entry<'a, CAP, ARENA, KEY_MAX, VAL_MAX>;

    fn next(&mut self) -> Option<Self::Item> {
        let slot = self.table.sorted(self.idx)?;
        self.idx += 1;
        let koff = slot.key_off as usize;
        let kl = usize::from(slot.key_len);
        let voff = slot.val_off as usize;
        let vl = usize::from(slot.val_len);
        Some(Entry {
            key: &self.table.arena[koff..koff + kl],
            val: &self.table.arena[voff..voff + vl],
            seq: slot.seq,
            tombstone: slot.tombstone,
            range_del: slot.range_del,
            expire_at: slot.expire_at,
        })
    }
}

/// Sorted in-memory table. Every mutation adds a new entry, placed in the
/// sorted view at its key's run start, so each key's versions are
/// ordered newest-first.
///
/// Sequence numbers are assigned in increasing order by the owner, which
/// is what keeps the runs descending.
#[derive(Debug, Clone)]
pub struct MemTable<
    const CAP: usize,
    const ARENA: usize,
    const KEY_MAX: usize,
    const VAL_MAX: usize,
> {
    /// Entries in the order they were added: an entry never moves once
    /// written, so an insert writes one slot and moves none.
    slots: [Slot; CAP],
    /// The sorted view: `order[i]` is the slot of the `i`th entry in
    /// key-ascending, sequence-descending order. An insert into the
    /// middle shifts these 4-byte positions, not the 32-byte slots, which
    /// was the cost of a random insert into a large table (ADR-0026).
    order: [u32; CAP],
    len: usize,
    arena: [u8; ARENA],
    arena_len: usize,
    max_seq: u64,
    /// Range tombstones among the slots. Most memtables hold none, and
    /// then a point read's covering-tombstone search has nothing to do.
    range_dels: usize,
}

/// Insertion plan computed by [`MemTable::plan`].
#[derive(Debug, Clone, Copy)]
struct Plan {
    /// Sorted insertion position: the key's run start, or the lower bound
    /// for a new key.
    pos: usize,
    key_off: u32,
    key_len: u16,
    val_off: u32,
    val_len: u16,
}

/// The slot contents [`MemTable::apply`] writes beyond the [`Plan`]
/// offsets: key/value bytes plus the per-version metadata. Bundled so the
/// apply call stays under the argument-count lint.
#[derive(Clone, Copy)]
struct Apply<'a> {
    key: &'a [u8],
    val: &'a [u8],
    seq: u64,
    tombstone: bool,
    range_del: bool,
    expire_at: u64,
}

impl<const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize> Default
    for MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>
{
    /// An empty table.
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>
{
    const ASSERT_CAP: () = assert!(CAP >= 1, "CAP must be at least 1");
    // The sorted view holds slot positions as `u32`.
    const ASSERT_CAP_U32: () = assert!(CAP <= u32::MAX as usize, "CAP must fit in u32");
    const ASSERT_ARENA_FITS: () =
        assert!(ARENA <= u32::MAX as usize, "ARENA must fit in u32 offsets");
    const ASSERT_KEY: () = assert!(
        KEY_MAX >= 1 && KEY_MAX <= 0xFFFF,
        "KEY_MAX must be within 1..=0xFFFF"
    );
    const ASSERT_VAL: () = assert!(VAL_MAX <= 0xFFFF, "VAL_MAX must fit in u16");

    /// Creates an empty table. Everything is caller-owned; this just zeroes it.
    #[must_use]
    pub const fn new() -> Self {
        // Associated consts are lazy: referencing them here forces the
        // parameter checks to be evaluated for every instantiation.
        let () = Self::ASSERT_CAP;
        let () = Self::ASSERT_CAP_U32;
        let () = Self::ASSERT_ARENA_FITS;
        let () = Self::ASSERT_KEY;
        let () = Self::ASSERT_VAL;
        Self {
            slots: [Slot::EMPTY; CAP],
            order: [0; CAP],
            len: 0,
            arena: [0u8; ARENA],
            arena_len: 0,
            max_seq: 0,
            range_dels: 0,
        }
    }

    /// Number of slots in use.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// True when no slots are in use.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Arena bytes in use.
    #[must_use]
    pub const fn arena_len(&self) -> usize {
        self.arena_len
    }

    /// Lowest sequence number held (`u64::MAX` when empty). Linear in the
    /// slot count; compaction calls it once per job.
    #[must_use]
    pub fn min_seq(&self) -> u64 {
        self.slots[..self.len]
            .iter()
            .map(|slot| slot.seq)
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Highest sequence number ever inserted (also updated on replay).
    #[must_use]
    pub const fn max_seq(&self) -> u64 {
        self.max_seq
    }

    /// Resets the table to empty. Stale bytes are left in place but unreachable.
    pub const fn clear(&mut self) {
        self.len = 0;
        self.arena_len = 0;
        self.max_seq = 0;
        self.range_dels = 0;
    }

    /// The entry at sorted position `i`, or `None` past the end.
    fn sorted(&self, i: usize) -> Option<&Slot> {
        let at = *self.order[..self.len].get(i)?;
        self.slots.get(at as usize)
    }

    /// The entries at sorted positions `range`, in order.
    fn sorted_range(&self, range: core::ops::Range<usize>) -> impl Iterator<Item = &Slot> {
        self.order[range]
            .iter()
            .filter_map(|&at| self.slots.get(at as usize))
    }

    fn slot_key(&self, slot: &Slot) -> &[u8] {
        let off = slot.key_off as usize;
        let len = usize::from(slot.key_len);
        &self.arena[off..off + len]
    }

    /// Locates `key`'s run: `Ok(start)` with the run's first slot when the
    /// key is present, `Err(pos)` with the sorted insertion point when it
    /// is absent.
    fn find_run(&self, key: &[u8]) -> Result<usize, usize> {
        let mut pos = self.order[..self.len]
            .binary_search_by(|&at| self.slot_key(&self.slots[at as usize]).cmp(key))?;
        while pos > 0
            && self
                .sorted(pos - 1)
                .is_some_and(|s| self.slot_key(s) == key)
        {
            pos -= 1;
        }
        Ok(pos)
    }

    /// Decides how an insert would proceed, without mutating anything. The
    /// new version always goes at the key's run start, keeping versions
    /// newest-first (the owner assigns increasing sequence numbers).
    fn plan<E>(&self, key: &[u8], val: &[u8], tombstone: bool) -> Result<Plan, Error<E>> {
        if key.is_empty() {
            return Err(Error::EmptyKey);
        }
        let key_len = u16::try_from(key.len()).map_err(|_| Error::KeyTooLarge {
            len: key.len(),
            max: KEY_MAX,
        })?;
        if key.len() > KEY_MAX {
            return Err(Error::KeyTooLarge {
                len: key.len(),
                max: KEY_MAX,
            });
        }
        let vlen = if tombstone { 0 } else { val.len() };
        let val_len = u16::try_from(vlen).map_err(|_| Error::ValueTooLarge {
            len: vlen,
            max: VAL_MAX,
        })?;
        if vlen > VAL_MAX {
            return Err(Error::ValueTooLarge {
                len: vlen,
                max: VAL_MAX,
            });
        }

        let pos = match self.find_run(key) {
            Ok(start) => start,
            Err(pos) => pos,
        };
        if self.len >= CAP {
            return Err(Error::TableFull);
        }
        let need = key.len() + vlen;
        if self.arena_len + need > ARENA {
            return Err(Error::ArenaFull);
        }
        let key_off = u32::try_from(self.arena_len).map_err(|_| Error::ArenaFull)?;
        let val_off = key_off
            .checked_add(u32::from(key_len))
            .ok_or(Error::ArenaFull)?;
        Ok(Plan {
            pos,
            key_off,
            key_len,
            val_off,
            val_len,
        })
    }

    /// Validates a range-tombstone insert: both bounds are non-empty keys
    /// within `KEY_MAX`, with `start < end`.
    fn plan_range_del<E>(&self, start: &[u8], end: &[u8]) -> Result<Plan, Error<E>> {
        for bound in [start, end] {
            if bound.is_empty() {
                return Err(Error::EmptyKey);
            }
            if bound.len() > KEY_MAX {
                return Err(Error::KeyTooLarge {
                    len: bound.len(),
                    max: KEY_MAX,
                });
            }
        }
        if start >= end {
            // Empty or inverted range: nothing to shadow. The Db API
            // no-ops these before the WAL; this arm is belt-and-braces
            // for direct memtable users.
            return Err(Error::EmptyKey);
        }
        let pos = match self.find_run(start) {
            Ok(run) => run,
            Err(pos) => pos,
        };
        if self.len >= CAP {
            return Err(Error::TableFull);
        }
        let need = start.len() + end.len();
        if self.arena_len + need > ARENA {
            return Err(Error::ArenaFull);
        }
        let key_off = u32::try_from(self.arena_len).map_err(|_| Error::ArenaFull)?;
        let key_len = u16::try_from(start.len()).map_err(|_| Error::KeyTooLarge {
            len: start.len(),
            max: KEY_MAX,
        })?;
        let val_off = key_off
            .checked_add(u32::from(key_len))
            .ok_or(Error::ArenaFull)?;
        let val_len = u16::try_from(end.len()).map_err(|_| Error::KeyTooLarge {
            len: end.len(),
            max: KEY_MAX,
        })?;
        Ok(Plan {
            pos,
            key_off,
            key_len,
            val_off,
            val_len,
        })
    }

    fn apply(&mut self, plan: Plan, a: Apply<'_>) {
        let Plan {
            pos,
            key_off,
            key_len,
            val_off,
            val_len,
        } = plan;
        let kl = usize::from(key_len);
        let vl = usize::from(val_len);
        let koff = key_off as usize;
        let voff = val_off as usize;
        self.arena[koff..koff + kl].copy_from_slice(&a.key[..kl]);
        self.arena[voff..voff + vl].copy_from_slice(&a.val[..vl]);
        self.arena_len = voff + vl;
        // The new entry takes the next free slot; only the sorted view
        // makes room at `pos`. `len < CAP` (checked by `plan`), and
        // `ASSERT_CAP_U32` keeps `CAP` within `u32`: the cast is exact.
        let at = self.len;
        self.order.copy_within(pos..self.len, pos + 1);
        #[allow(clippy::cast_possible_truncation)]
        let at32 = at as u32;
        self.order[pos] = at32;
        self.slots[at] = Slot {
            key_off,
            key_len,
            val_off,
            val_len,
            seq: a.seq,
            tombstone: a.tombstone,
            range_del: a.range_del,
            expire_at: a.expire_at,
        };
        self.len += 1;
        self.range_dels += usize::from(a.range_del);
        if a.seq > self.max_seq {
            self.max_seq = a.seq;
        }
    }

    /// The entry last in key-ascending, sequence-descending order.
    pub(crate) fn last(&self) -> Option<Entry<'_, CAP, ARENA, KEY_MAX, VAL_MAX>> {
        let idx = self.len.checked_sub(1)?;
        Iter { table: self, idx }.next()
    }

    /// Removes the entry last in key-ascending, sequence-descending order
    /// and gives its slot and arena bytes back. A no-op on an empty table.
    ///
    /// Entries lie in the arena in arrival order with no gaps, so closing
    /// the gap moves what arrived later down by the entry's size.
    pub(crate) fn evict_last(&mut self) {
        let Some(&at32) = self.order[..self.len].last() else {
            return;
        };
        let at = at32 as usize;
        let gone = self.slots[at];
        let size = u32::from(gone.key_len) + u32::from(gone.val_len);
        let start = gone.key_off as usize;
        let end = start + size as usize;
        self.arena.copy_within(end..self.arena_len, start);
        self.arena_len -= end - start;
        self.slots.copy_within(at + 1..self.len, at);
        self.len -= 1;
        self.range_dels -= usize::from(gone.range_del);
        for slot in &mut self.slots[at..self.len] {
            slot.key_off -= size;
            slot.val_off -= size;
        }
        for pos in &mut self.order[..self.len] {
            if *pos > at32 {
                *pos -= 1;
            }
        }
    }

    /// Validates an insert (sizes and capacity) without mutating the table.
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::ValueTooLarge`],
    /// [`Error::TableFull`], or [`Error::ArenaFull`].
    pub fn check_insert<E>(&self, key: &[u8], val: &[u8], tombstone: bool) -> Result<(), Error<E>> {
        let _plan = self.plan(key, val, tombstone)?;
        Ok(())
    }

    /// Appends `key`'s new version. Tombstone entries store no value bytes.
    /// The caller must assign increasing sequence numbers; the run stays
    /// newest-first only then.
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::ValueTooLarge`],
    /// [`Error::TableFull`], or [`Error::ArenaFull`].
    pub fn insert<E>(
        &mut self,
        key: &[u8],
        val: &[u8],
        seq: u64,
        tombstone: bool,
    ) -> Result<(), Error<E>> {
        let plan = self.plan(key, val, tombstone)?;
        self.apply(
            plan,
            Apply {
                key,
                val,
                seq,
                tombstone,
                range_del: false,
                expire_at: 0,
            },
        );
        Ok(())
    }

    /// Appends `key`'s new version with an absolute expiry tick
    /// (`expire_at == 0` means no expiry). Same ordering contract as
    /// [`insert`](MemTable::insert).
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::ValueTooLarge`],
    /// [`Error::TableFull`], or [`Error::ArenaFull`].
    pub fn insert_ttl<E>(
        &mut self,
        key: &[u8],
        val: &[u8],
        seq: u64,
        expire_at: u64,
    ) -> Result<(), Error<E>> {
        let plan = self.plan(key, val, false)?;
        self.apply(
            plan,
            Apply {
                key,
                val,
                seq,
                tombstone: false,
                range_del: false,
                expire_at,
            },
        );
        Ok(())
    }

    /// Appends a range tombstone `[start, end)`. The slot sorts by `start`
    /// and stores `end` in the value bytes; it is invisible to
    /// [`get_at`](MemTable::get_at) and counted by
    /// [`max_covering_rdel`](MemTable::max_covering_rdel). The caller must
    /// pass `start < end` (the [`Db`](crate::Db) API no-ops empty ranges
    /// before the WAL, so recovery never replays one either).
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::TableFull`],
    /// or [`Error::ArenaFull`].
    pub fn insert_range_del<E>(
        &mut self,
        start: &[u8],
        end: &[u8],
        seq: u64,
    ) -> Result<(), Error<E>> {
        let plan = self.plan_range_del(start, end)?;
        self.apply(
            plan,
            Apply {
                key: start,
                val: end,
                seq,
                tombstone: true,
                range_del: true,
                expire_at: 0,
            },
        );
        Ok(())
    }

    /// Validates a range-tombstone insert (both bounds are keys) without
    /// mutating the table.
    ///
    /// # Errors
    ///
    /// [`Error::EmptyKey`], [`Error::KeyTooLarge`], [`Error::TableFull`],
    /// or [`Error::ArenaFull`].
    pub fn check_insert_range_del<E>(&self, start: &[u8], end: &[u8]) -> Result<(), Error<E>> {
        let _plan = self.plan_range_del(start, end)?;
        Ok(())
    }

    /// Looks up `key`, returning the newest entry, if any.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Lookup<'_>> {
        self.get_at(key, u64::MAX)
    }

    /// Looks up `key` as of `max_seq`: the newest version with
    /// `seq <= max_seq`, if any. `u64::MAX` is the live view.
    #[must_use]
    pub fn get_at(&self, key: &[u8], max_seq: u64) -> Option<Lookup<'_>> {
        let mut idx = self.find_run(key).ok()?;
        while idx < self.len {
            let Some(slot) = self.sorted(idx) else {
                break;
            };
            if self.slot_key(slot) != key {
                break;
            }
            // Range tombstones sort by their start key but are not
            // versions of `key`: skip them in the run walk.
            if slot.range_del {
                idx += 1;
                continue;
            }
            if slot.seq <= max_seq {
                let voff = slot.val_off as usize;
                let vl = usize::from(slot.val_len);
                return Some(Lookup {
                    val: &self.arena[voff..voff + vl],
                    seq: slot.seq,
                    tombstone: slot.tombstone,
                    expire_at: slot.expire_at,
                });
            }
            idx += 1;
        }
        None
    }

    /// Highest sequence number at or below `max_seq` of a range tombstone
    /// covering `key` (`start <= key < end`), or `None` when no live
    /// tombstone covers it. Linear in the slot count: range tombstones are
    /// rare, and point lookups already paid the binary search.
    #[must_use]
    pub fn max_covering_rdel(&self, key: &[u8], max_seq: u64) -> Option<u64> {
        // Every point read asks this. Without the count it walks every
        // slot to learn that none is a range tombstone.
        if self.range_dels == 0 {
            return None;
        }
        let mut best: Option<u64> = None;
        for slot in &self.slots[..self.len] {
            if !slot.range_del || slot.seq > max_seq {
                continue;
            }
            let koff = slot.key_off as usize;
            let kl = usize::from(slot.key_len);
            let voff = slot.val_off as usize;
            let vl = usize::from(slot.val_len);
            let start = &self.arena[koff..koff + kl];
            let end = &self.arena[voff..voff + vl];
            if start <= key && key < end && best.is_none_or(|b| slot.seq > b) {
                best = Some(slot.seq);
            }
        }
        best
    }

    /// Iterates entries in key-ascending, sequence-descending order. Used
    /// by flush to drain the table into an `SSTable`.
    #[must_use]
    pub const fn iter(&self) -> Iter<'_, CAP, ARENA, KEY_MAX, VAL_MAX> {
        Iter {
            table: self,
            idx: 0,
        }
    }

    /// Number of slots. The scan iterator walks them by sorted position
    /// ([`slot_view`](Self::slot_view)); the borrow
    /// on the database (not documentation) is what keeps those indices
    /// valid for the scan's lifetime.
    #[must_use]
    pub(crate) const fn slot_len(&self) -> usize {
        self.len
    }

    /// The entry at `idx`, or `None` for out-of-range indices.
    #[must_use]
    pub(crate) fn slot_view(&self, idx: usize) -> Option<SlotView<'_>> {
        let slot = self.sorted(idx)?;
        let koff = slot.key_off as usize;
        let kl = usize::from(slot.key_len);
        let voff = slot.val_off as usize;
        let vl = usize::from(slot.val_len);
        Some(SlotView {
            key: &self.arena[koff..koff + kl],
            val: &self.arena[voff..voff + vl],
            seq: slot.seq,
            tombstone: slot.tombstone,
            range_del: slot.range_del,
            expire_at: slot.expire_at,
        })
    }

    /// First slot index whose key is `>= key`: a key's run start when the
    /// key is present, the sorted insertion point when it is absent.
    #[must_use]
    pub(crate) fn lower_bound(&self, key: &[u8]) -> usize {
        match self.find_run(key) {
            Ok(start) => start,
            Err(pos) => pos,
        }
    }

    /// Appends a copy of `slot`, a slot of `src`, after every slot this
    /// table holds. The caller copies slots in `src`'s order, so the
    /// copy stays sorted without a search. `Err` when it does not fit.
    fn push_copy<E, const C2: usize, const A2: usize>(
        &mut self,
        src: &MemTable<C2, A2, KEY_MAX, VAL_MAX>,
        slot: &Slot,
    ) -> Result<(), Error<E>> {
        if self.len >= CAP {
            return Err(Error::TableFull);
        }
        let (kl, vl) = (usize::from(slot.key_len), usize::from(slot.val_len));
        let (koff, voff) = (slot.key_off as usize, slot.val_off as usize);
        let at = self.arena_len;
        let dst = self
            .arena
            .get_mut(at..at + kl + vl)
            .ok_or(Error::ArenaFull)?;
        dst[..kl].copy_from_slice(&src.arena[koff..koff + kl]);
        dst[kl..].copy_from_slice(&src.arena[voff..voff + vl]);
        let key_off = u32::try_from(at).map_err(|_| Error::ArenaFull)?;
        // Appended at the end of the sorted view as well: the caller
        // copies in order. `ASSERT_CAP_U32` keeps the cast exact.
        #[allow(clippy::cast_possible_truncation)]
        let pos32 = self.len as u32;
        self.order[self.len] = pos32;
        self.slots[self.len] = Slot {
            key_off,
            val_off: key_off + u32::from(slot.key_len),
            ..*slot
        };
        self.len += 1;
        self.arena_len = at + kl + vl;
        self.range_dels += usize::from(slot.range_del);
        if slot.seq > self.max_seq {
            self.max_seq = slot.seq;
        }
        Ok(())
    }

    /// Forgets every slot from index `len` on (the bytes from `arena_len`
    /// on with them): undoes the [`push_copy`](Self::push_copy)s since
    /// those marks were taken.
    fn truncate_copy(&mut self, len: usize, arena_len: usize) {
        // A table built by `push_copy` alone has its sorted view in slot
        // order, so the dropped entries are the last slots as well, and
        // the slots below `len` stay exactly the live ones.
        debug_assert!(
            self.order[..self.len]
                .iter()
                .enumerate()
                .all(|(i, &at)| at as usize == i)
        );
        let dropped = self
            .sorted_range(len..self.len)
            .filter(|s| s.range_del)
            .count();
        self.range_dels -= dropped;
        self.len = len;
        self.arena_len = arena_len;
    }

    /// Copies into `out` the part of this table that a forward scan of
    /// `[start, end)` reads first: at most `max_keys` keys, in order from
    /// `start`, each with all its versions, and every range tombstone
    /// that can cover them. `out` is cleared first. This is how a
    /// detached scan ([`Scan::detached`](crate::Scan::detached)) takes
    /// its share of the memtable: a page at a time, so the copy made
    /// while the owner waits stays small.
    ///
    /// Returns the **horizon**: the first key at or after `start` that
    /// was *not* copied, or `None` when the copy reaches `end` (or the
    /// end of the table). `out` is exact for keys below the horizon and
    /// knows nothing at or above it, so a scan over `out` must stop
    /// there: pass the horizon as the scan's `end`, and start the next
    /// page from it.
    ///
    /// The copy stops early, at a key boundary, when `out` is full.
    ///
    /// # Errors
    ///
    /// [`Error::TableFull`] or [`Error::ArenaFull`] when `out` cannot
    /// hold even the first key with the range tombstones before it: the
    /// page could make no progress.
    pub fn copy_range<E, const C2: usize, const A2: usize>(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        max_keys: usize,
        out: &mut MemTable<C2, A2, KEY_MAX, VAL_MAX>,
    ) -> Result<Option<KeyBound<KEY_MAX>>, Error<E>> {
        out.clear();
        let lo = self.lower_bound(start);
        // A range tombstone that starts below `start` can still cover
        // keys of the range.
        for slot in self.sorted_range(0..lo).filter(|s| s.range_del) {
            out.push_copy(self, slot)?;
        }
        let mut keys = 0usize;
        let mut run: Option<&[u8]> = None;
        let mut mark = (out.len, out.arena_len);
        for slot in self.sorted_range(lo..self.len) {
            let key = self.slot_key(slot);
            if end.is_some_and(|e| key >= e) {
                break;
            }
            if run != Some(key) {
                // A new key: the copy may stop here, never inside a key.
                if keys >= max_keys.max(1) {
                    return Ok(KeyBound::from_slice(key));
                }
                keys += 1;
                run = Some(key);
                mark = (out.len, out.arena_len);
            }
            if let Err(full) = out.push_copy(self, slot) {
                // Give the whole key up, and stop before it.
                out.truncate_copy(mark.0, mark.1);
                return if keys <= 1 {
                    Err(full)
                } else {
                    Ok(KeyBound::from_slice(key))
                };
            }
        }
        Ok(None)
    }

    /// The reverse of [`copy_range`](Self::copy_range), for a reverse
    /// scan that starts at the greatest key at or below `from` (an empty
    /// `from`: the last key) and stops above the exclusive bound
    /// `lower`: copies the at most `max_keys` greatest keys of that
    /// range, each with all its versions, and every range tombstone that
    /// can cover them. `out` is cleared first.
    ///
    /// Returns the horizon: the greatest key of the range that was *not*
    /// copied, or `None` when the copy reaches `lower` (or the start of
    /// the table). `out` is exact for keys above the horizon: pass the
    /// horizon as the reverse scan's `lower`, and start the next page
    /// from it.
    ///
    /// # Errors
    ///
    /// [`Error::TableFull`] or [`Error::ArenaFull`] when `out` cannot
    /// hold the `max_keys` keys: unlike the forward copy, this one
    /// cannot stop early, because the keys it would leave out are the
    /// ones the scan reads first. Ask for fewer keys.
    pub fn copy_range_rev<E, const C2: usize, const A2: usize>(
        &self,
        from: &[u8],
        lower: Option<&[u8]>,
        max_keys: usize,
        out: &mut MemTable<C2, A2, KEY_MAX, VAL_MAX>,
    ) -> Result<Option<KeyBound<KEY_MAX>>, Error<E>> {
        out.clear();
        // One past the last slot whose key is at or below `from`.
        let mut hi = self.len;
        if !from.is_empty() {
            hi = self.lower_bound(from);
            while self.sorted(hi).is_some_and(|s| self.slot_key(s) == from) {
                hi += 1;
            }
        }
        // Walk down over whole keys.
        let mut lo = hi;
        let mut keys = 0usize;
        let mut run: Option<&[u8]> = None;
        let mut horizon = None;
        while lo > 0 {
            let Some(slot) = self.sorted(lo - 1) else {
                break;
            };
            let key = self.slot_key(slot);
            if lower.is_some_and(|l| key <= l) {
                break;
            }
            if run != Some(key) {
                if keys >= max_keys.max(1) {
                    horizon = KeyBound::from_slice(key);
                    break;
                }
                keys += 1;
                run = Some(key);
            }
            lo -= 1;
        }
        // Range tombstones that start below the copied keys can cover
        // them; ones that start above `from` cannot.
        for slot in self.sorted_range(0..lo).filter(|s| s.range_del) {
            out.push_copy(self, slot)?;
        }
        for slot in self.sorted_range(lo..hi) {
            out.push_copy(self, slot)?;
        }
        Ok(horizon)
    }
}

/// Crate-internal view of one memtable slot, for the scan iterator.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotView<'a> {
    /// Key bytes.
    pub key: &'a [u8],
    /// Value bytes (empty for tombstones).
    pub val: &'a [u8],
    /// Sequence number of the mutation that wrote this entry.
    pub seq: u64,
    /// True when this entry is a deletion marker.
    pub tombstone: bool,
    /// True for a range tombstone (scan iterators skip these).
    pub range_del: bool,
    /// Absolute expiry tick; 0 = no expiry.
    pub expire_at: u64,
}

impl<'a, const CAP: usize, const ARENA: usize, const KEY_MAX: usize, const VAL_MAX: usize>
    IntoIterator for &'a MemTable<CAP, ARENA, KEY_MAX, VAL_MAX>
{
    type Item = Entry<'a, CAP, ARENA, KEY_MAX, VAL_MAX>;
    type IntoIter = Iter<'a, CAP, ARENA, KEY_MAX, VAL_MAX>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
