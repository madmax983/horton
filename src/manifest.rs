//! Crash-safe root pointer: the manifest.
//!
//! The manifest is stored as whole *copies*, two or more (see
//! [`ManifestLayout`]); each commit bumps `seq` and writes copy
//! `seq % copies`, then flushes the device. A copy is a run of blocks —
//! as many as the worst-case manifest needs ([`Manifest::max_blocks`]),
//! of which a commit writes only those its current contents fill. Every
//! block carries the commit's `seq` and its own CRC, so recovery accepts a
//! copy only when all of its blocks are intact *and* agree on `seq`: a
//! commit torn anywhere across its blocks leaves its copy invalid, and the
//! previous commit's copy wins.
//!
//! Block layout (all little-endian):
//!
//! ```text
//! magic: u64 = "hrtman12" | seq: u64 | index: u16 | count: u16
//!     | len: u32 | body[len] | crc32: u32
//! ```
//!
//! `crc32` covers `magic` through the end of the block's body chunk; the
//! rest of the block is zero padding. Every block but the last of a copy
//! carries a full chunk of `BLOCK - 28` body bytes. The body, concatenated
//! across the copy's `count` blocks, is:
//!
//! ```text
//! wal_head: u64 | next_table_id: u32 | flushed_seq: u64 | seq_high: u64
//!     | layout: u32
//! per level: count: u32 | count * tableref
//! tableref: id: u32 | first_block: u64 | block_count: u32
//!           | fk_len: u16 | fk_bytes[fk_len]
//!           | lk_len: u16 | lk_bytes[lk_len]
//!           | max_seq: u64 | min_seq: u64 | entry_count: u32 | rdel_blocks: u32
//!           | bloom_blocks: u16 | bloom_k: u8 | bloom_len: u32
//!           | node_id: u32 | seal_wall: u64
//! ```
//!
//! `layout` is the digest of the [`Db`](crate::Db)'s layout, which
//! [`Db::open`](crate::Db::open) compares with its own
//! ([`Error::LayoutChanged`], ADR-0086). A manifest committed without a
//! `Db` has no digest: it keeps the previous format, "hrtman11", whose
//! `u32` there is the level count. Both are read.

use core::future::{Future, poll_fn};

use crate::crc::crc32;
use crate::device::{BlockDevice, RECOVERY_READS};
use crate::error::Error;

/// Magic of a manifest block that carries a layout digest, as every one a
/// [`Db`](crate::Db) writes does: ASCII "hrtman12".
///
/// The magic changes whenever the layout changes (pre-1.0 format policy:
/// no compatibility across minor versions). "hrtman01" was the v0.4.0
/// layout with fixed `KEY_MAX` key bounds; "hrtman02" was the v0.4.1
/// layout with length-prefixed key bounds; "hrtman03" is the v0.15 layout
/// with the per-table `rdel_blocks` count; "hrtman04" added the persisted
/// sequence floors `flushed_seq` and `seq_high`; "hrtman05" (v0.17) spreads
/// a copy over as many blocks as it needs; "hrtman06" adds the per-table
/// replica-merge origin (`node_id`, `seal_wall`); "hrtman07" was an
/// unreleased v0.20 layout naming tables in the `hrtsst03` format;
/// "hrtman08" was a second unreleased v0.20 layout with a per-table
/// `bloom_blocks` count; "hrtman09" (v0.20) records each table's bloom
/// section in full (`bloom_blocks`, `bloom_k`, `bloom_len`), so a reader
/// needs nothing from a table's footer, and names tables in the
/// `hrtsst04` format, so an image whose tables carry an older bloom
/// filter is rejected when it is opened, not at its first read.
/// "hrtman10" (v0.20) is the same layout over a WAL whose atomic groups
/// may span blocks ([`SPAN`](crate::wal::SPAN), ADR-0029): an older
/// reader takes a `SPAN` or `CONT` record for a torn tail, so it would
/// drop a spanning group and every write after it and write over them;
/// it must not open the image, and this one must not open an older
/// image's. "hrtman11" (v0.20) names tables in the `hrtsst05` format,
/// whose index blocks end in a trailer of restart offsets (ADR-0034): a
/// `Db` reads no footer, so the manifest's magic is what keeps an image
/// of `hrtsst04` tables from being searched by the new rule. "hrtman12"
/// (v0.23) replaces the level count by the layout digest (ADR-0086) and
/// changes nothing else, so "hrtman11" is still read: a v0.20 to v0.22
/// image opens, and older builds refuse it once it holds a "hrtman12"
/// copy. Any other magic decodes as [`Error::CorruptManifest`] — old
/// bytes are rejected, never misparsed.
pub const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"hrtman12");

/// Magic of a manifest block without a layout digest (v0.20 to v0.22, and
/// a manifest committed without a [`Db`](crate::Db)).
const PLAIN_MAGIC: u64 = u64::from_le_bytes(*b"hrtman11");

/// Body offset of the layout digest, or of a plain manifest's level
/// count: after `wal_head`, `next_table_id`, `flushed_seq` and `seq_high`.
const LAYOUT_AT: usize = 8 + 4 + 8 + 8;

/// The smallest block size horton supports (README), and so the finest
/// step at which a copy of another layout can start.
const MIN_BLOCK: usize = 512;

/// Bytes of block header before a body chunk: magic, seq, index, count,
/// len.
const BLOCK_HEADER: usize = 24;

/// Bytes of a block's trailing CRC32.
const BLOCK_CRC: usize = 4;

/// Framing bytes per manifest block (header plus CRC): a block carries
/// `BLOCK - BLOCK_FRAME` body bytes.
pub(crate) const BLOCK_FRAME: usize = BLOCK_HEADER + BLOCK_CRC;

/// Where the manifest's copies live. Each copy is a run of
/// [`Manifest::max_blocks`] blocks; commits rotate through the copies, so
/// every copy's blocks are erased once per `copies` commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestLayout {
    first: u64,
    second: u64,
    /// Ring copies; 0 for the two-copy pair at `first` and `second`.
    ring: u32,
    /// Digest of the whole database layout, which commits store and
    /// recovery compares; `None` for a manifest used without a `Db`.
    digest: Option<u32>,
}

impl ManifestLayout {
    /// Two copies, starting at blocks `a` and `b` (the classic
    /// double-buffered pair; copy `seq % 2` is written).
    #[must_use]
    pub const fn pair(a: u64, b: u64) -> Self {
        Self {
            first: a,
            second: b,
            ring: 0,
            digest: None,
        }
    }

    /// `copies` copies back to back from block `start`: copy `k` starts at
    /// `start + k * max_blocks`. More copies spread the manifest's erase
    /// wear — on NOR flash the manifest is otherwise the first region to
    /// wear out. Fewer than two copies are treated as two.
    #[must_use]
    pub const fn ring(start: u64, copies: u32) -> Self {
        Self {
            first: start,
            second: 0,
            ring: if copies < 2 { 2 } else { copies },
            digest: None,
        }
    }

    /// This layout with the digest of the database layout it is part of.
    pub(crate) const fn with_digest(mut self, digest: u32) -> Self {
        self.digest = Some(digest);
        self
    }

    /// Number of copies.
    #[must_use]
    pub const fn copies(&self) -> u32 {
        if self.ring == 0 { 2 } else { self.ring }
    }

    /// First block of copy `k`, for copies of `stride` blocks.
    #[must_use]
    pub const fn copy_start(&self, k: u32, stride: u64) -> u64 {
        if self.ring == 0 {
            if k.is_multiple_of(2) {
                self.first
            } else {
                self.second
            }
        } else {
            self.first + (k % self.ring) as u64 * stride
        }
    }
}

/// Fixed-size key bound: `len` significant bytes of `bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyBound<const KEY_MAX: usize> {
    /// Significant bytes.
    pub len: u16,
    /// Key bytes, `len` of them significant.
    pub bytes: [u8; KEY_MAX],
}

impl<const KEY_MAX: usize> KeyBound<KEY_MAX> {
    /// An empty bound.
    pub const EMPTY: Self = Self {
        len: 0,
        bytes: [0u8; KEY_MAX],
    };

    /// Copies `key` into a bound; `None` when `key` exceeds `KEY_MAX`.
    #[must_use]
    pub fn from_slice(key: &[u8]) -> Option<Self> {
        if key.len() > KEY_MAX {
            return None;
        }
        let mut bytes = [0u8; KEY_MAX];
        bytes[..key.len()].copy_from_slice(key);
        // `Db` upholds `KEY_MAX <= 0xFFFF` with const asserts, so this only
        // fails for direct misuse with a larger `KEY_MAX`.
        let len = u16::try_from(key.len()).ok()?;
        Some(Self { len, bytes })
    }

    /// The significant bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }

    /// The lesser bound; [`KeyBound::EMPTY`] (len 0) loses to any real key.
    /// Used to fold range-tombstone bounds into a table's key range.
    #[must_use]
    pub fn min(self, other: Self) -> Self {
        if self.len == 0 {
            return other;
        }
        if other.len == 0 {
            return self;
        }
        if other.as_slice() < self.as_slice() {
            other
        } else {
            self
        }
    }

    /// The greater bound; [`KeyBound::EMPTY`] loses to any real key.
    #[must_use]
    pub fn max(self, other: Self) -> Self {
        if self.len == 0 {
            return other;
        }
        if other.len == 0 {
            return self;
        }
        if other.as_slice() > self.as_slice() {
            other
        } else {
            self
        }
    }

    /// The smallest key bound strictly after this one with no key of at
    /// most `KEY_MAX` bytes in between: every key `k` satisfies
    /// `k <= self` exactly when `k < successor`. `None` when this is the
    /// greatest possible key (`KEY_MAX` bytes of `0xFF`), or empty.
    ///
    /// Compaction splits its output at key boundaries and clips range
    /// tombstones to `[.., successor(last key))`, so each output's range
    /// ends exactly at its last key and the next output starts strictly
    /// after it — the outputs stay disjoint.
    #[must_use]
    pub fn successor(&self) -> Option<Self> {
        let len = usize::from(self.len);
        if len == 0 {
            return None;
        }
        let mut next = *self;
        if len < KEY_MAX {
            // `k || 0x00` is the immediate successor: nothing sorts between
            // a key and itself extended by a zero byte.
            next.bytes[len] = 0;
            next.len += 1;
            return Some(next);
        }
        // A full-length key has no longer extension: increment the last
        // byte that is not 0xFF and drop everything after it.
        let mut i = len;
        while i > 0 {
            i -= 1;
            if next.bytes[i] != 0xFF {
                next.bytes[i] += 1;
                next.bytes[i + 1..].fill(0);
                // `i < len <= 0xFFFF`: the narrowing is exact.
                next.len = u16::try_from(i + 1).ok()?;
                return Some(next);
            }
        }
        None
    }
}

/// One `SSTable` placement record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableRef<const KEY_MAX: usize> {
    /// Table id, unique per database lifetime.
    pub id: u32,
    /// First block id of the table. On-device layout:
    /// `[data]* [rdel]* [bloom]+ [index] [footer]` — see
    /// [`data_first`](Self::data_first), [`rdel_first`](Self::rdel_first),
    /// [`bloom_first`](Self::bloom_first),
    /// [`index_block`](Self::index_block) and
    /// [`footer_block`](Self::footer_block). Every one of them follows
    /// from this record, so a reader finds a table's sections without
    /// reading its footer.
    pub first_block: u64,
    /// Total blocks: data blocks + rdel blocks + bloom blocks + index +
    /// footer.
    pub block_count: u32,
    /// Live lower bound: the smallest key the table answers for (includes
    /// range-tombstone bounds). Normally the table's smallest key; a
    /// compaction that has already moved the table's prefix into a newer
    /// output raises it past that prefix (see
    /// [`Manifest::narrow_table`]). Entries below it are dead: every
    /// reader skips them.
    pub first_key: KeyBound<KEY_MAX>,
    /// Largest key in the table (includes range-tombstone bounds; a
    /// tombstone's exclusive end is stored as-is, so `last_key` may name
    /// one past the last covered key — conservative for overlap checks,
    /// never unsound).
    pub last_key: KeyBound<KEY_MAX>,
    /// Highest sequence number in the table (includes range tombstones).
    pub max_seq: u64,
    /// Lowest sequence number in the table (includes range tombstones).
    /// Compaction drops a tombstone only when no table outside the job
    /// that overlaps it has `min_seq` at or below the tombstone's sequence
    /// — such a table could hold an older version the tombstone hides
    /// (an ingested table re-attached at L0, for instance).
    pub min_seq: u64,
    /// Key/value entries (including tombstones).
    pub entry_count: u32,
    /// Range-tombstone blocks, stored after the data blocks (see
    /// [`rdel_first`](Self::rdel_first)).
    pub rdel_blocks: u32,
    /// Bloom-filter blocks, stored after the range-tombstone blocks: at
    /// least 1 in a table horton wrote (see
    /// [`BloomShape`](crate::sstable::BloomShape)).
    pub bloom_blocks: u16,
    /// Bloom probes per key, as the table's writer set them. `0` means
    /// the record does not describe the filter (a hand-built record, for
    /// one): a reader then skips the filter and goes to the index. It
    /// never guesses.
    pub bloom_k: u8,
    /// Bytes of bloom filter in those blocks. Meaningful when `bloom_k`
    /// is not 0.
    pub bloom_len: u32,
    /// Origin node of the table's versions: the primary that sealed it
    /// (`0` = unstamped — a legacy table, or one the host has not stamped
    /// yet). Replicas order same-key versions across primaries by
    /// (`seal_wall`, `node_id`); see the `version` module.
    ///
    /// [`MIXED_NODE`] marks a mixed table, which holds versions of several
    /// nodes and names the origin of each beside it (ADR-0092).
    pub node_id: u32,
    /// Wall-clock (seconds) the host observed when this table sealed:
    /// the replica LWW merge's recency half. `0` = unstamped (sorts below
    /// every stamped table). A compaction output inherits the maximum
    /// over its inputs, and a later stamp of one of them raises it; a
    /// flush starts at `0` until the host stamps it (see
    /// `Db::stamp_table`). In a mixed table it is the greatest wall any
    /// of its versions may name.
    pub seal_wall: u64,
}

/// The [`node_id`](TableRef::node_id) of a mixed table: one that holds
/// versions of several nodes, each beside its own origin (ADR-0092). No
/// node may have this id.
///
/// Among the tables of a level a mixed table counts as this node's: the
/// mixed tables of a level below level 0 are disjoint and in key order,
/// and any other node's table may lie over them (ADR-0067).
pub const MIXED_NODE: u32 = u32::MAX;

impl<const KEY_MAX: usize> TableRef<KEY_MAX> {
    /// Whether this table's sequence range meets `(min, max)`, that of
    /// another table of its node. If it does not, the two share no
    /// version. A node's flushes have disjoint ranges, so only a
    /// compaction output can meet a flushed table's; it then holds a
    /// version sealed no earlier than the flush, so its true wall is no
    /// lower than the flush's (ADR-0076).
    pub(crate) const fn may_share_versions(&self, (min, max): (u64, u64)) -> bool {
        self.min_seq <= max && min <= self.max_seq
    }

    /// Whether this is a mixed table (see [`MIXED_NODE`]).
    #[must_use]
    pub const fn is_mixed(&self) -> bool {
        self.node_id == MIXED_NODE
    }

    /// An empty (zero) reference, used for array initialization.
    /// Unstamped: `node_id` 0 sorts every comparison into the legacy
    /// sequence-number rule (see the `version` module).
    pub const EMPTY: Self = Self {
        id: 0,
        first_block: 0,
        block_count: 0,
        first_key: KeyBound::EMPTY,
        last_key: KeyBound::EMPTY,
        max_seq: 0,
        min_seq: 0,
        entry_count: 0,
        rdel_blocks: 0,
        bloom_blocks: 0,
        bloom_k: 0,
        bloom_len: 0,
        node_id: 0,
        seal_wall: 0,
    };

    /// Data blocks: `block_count - rdel_blocks - bloom_blocks - 2` (index
    /// and footer), or `None` for a malformed ref.
    #[must_use]
    pub const fn data_blocks(&self) -> Option<u64> {
        let total = self.block_count as u64;
        let tail = self.rdel_blocks as u64 + self.bloom_blocks as u64 + 2;
        total.checked_sub(tail)
    }

    /// First data block: the table starts with its data section.
    #[must_use]
    pub const fn data_first(&self) -> u64 {
        self.first_block
    }

    /// First range-tombstone block: right after the data section, or
    /// `None` for a malformed ref.
    #[must_use]
    pub const fn rdel_first(&self) -> Option<u64> {
        match self.data_blocks() {
            Some(d) => self.first_block.checked_add(d),
            None => None,
        }
    }

    /// First bloom block: right after the range-tombstone section, or
    /// `None` for a malformed ref.
    #[must_use]
    pub const fn bloom_first(&self) -> Option<u64> {
        match self.rdel_first() {
            Some(r) => r.checked_add(self.rdel_blocks as u64),
            None => None,
        }
    }

    /// The index block: the one before the footer, right after the bloom
    /// section, or `None` for a malformed ref.
    #[must_use]
    pub const fn index_block(&self) -> Option<u64> {
        match self.bloom_first() {
            Some(b) => b.checked_add(self.bloom_blocks as u64),
            None => None,
        }
    }

    /// The footer: the table's last block, or `None` for a malformed ref.
    #[must_use]
    pub const fn footer_block(&self) -> Option<u64> {
        match self.first_block.checked_add(self.block_count as u64) {
            Some(end) => end.checked_sub(1),
            None => None,
        }
    }

    /// One past the last block id of the table.
    #[must_use]
    pub const fn end_block(&self) -> u64 {
        self.first_block + self.block_count as u64
    }

    /// True when `key` lies within the table's key bounds (inclusive).
    ///
    /// Exact: every *live* key in the table is within
    /// `[first_key, last_key]`, so a key outside the bounds is definitely
    /// absent (or dead) and the table can be skipped without any I/O.
    #[must_use]
    pub fn covers(&self, key: &[u8]) -> bool {
        self.first_key.as_slice() <= key && key <= self.last_key.as_slice()
    }
}

/// The manifest: sequence, WAL head, table-id counter, the persisted
/// sequence floors, and every level's tables.
///
/// Levels share one pool of `LEVELS * TABLES` table refs
/// ([`CAPACITY`](Self::CAPACITY)): level 0 holds at most `TABLES` (flush
/// output, oldest first), and deeper levels take any share of the rest,
/// kept sorted by first key (disjoint runs). A full pool — not a full
/// level — is what limits the tree. Each level's refs are contiguous in
/// the pool, so [`level`](Self::level) is a plain slice.
///
#[derive(Debug, Clone, Copy)]
pub struct Manifest<const LEVELS: usize, const TABLES: usize, const KEY_MAX: usize> {
    seq: u64,
    wal_head: u64,
    next_table_id: u32,
    /// Highest sequence number that has left the WAL: every record with
    /// `seq <= flushed_seq` is in a table or behind `wal_head`. Recovery
    /// skips WAL records at or below it (stale pre-wrap blocks). Raised
    /// only by flush — never derived from live tables, which can shrink.
    flushed_seq: u64,
    /// Highest sequence number ever issued as of the last commit.
    /// Recovery resumes the counter at or above it, so sequence numbers
    /// are never reused even after compaction or archival removes the
    /// tables that held them.
    seq_high: u64,
    /// The table-ref pool, viewed flat: level 0's refs, then level 1's,
    /// and so on.
    pool: [[TableRef<KEY_MAX>; TABLES]; LEVELS],
    /// Live refs per level.
    counts: [usize; LEVELS],
}

impl<const LEVELS: usize, const TABLES: usize, const KEY_MAX: usize>
    Manifest<LEVELS, TABLES, KEY_MAX>
{
    /// A fresh (empty) manifest. `wal_head` is set by the caller on first open.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            seq: 0,
            wal_head: 0,
            next_table_id: 0,
            flushed_seq: 0,
            seq_high: 0,
            pool: [[TableRef::EMPTY; TABLES]; LEVELS],
            counts: [0; LEVELS],
        }
    }

    /// Table refs the pool holds across all levels.
    pub const CAPACITY: usize = LEVELS * TABLES;

    const fn flat(&self) -> &[TableRef<KEY_MAX>] {
        self.pool.as_flattened()
    }

    const fn flat_mut(&mut self) -> &mut [TableRef<KEY_MAX>] {
        self.pool.as_flattened_mut()
    }

    /// Pool index where level `level`'s refs begin.
    fn start(&self, level: usize) -> usize {
        self.counts[..level].iter().sum()
    }

    /// Live refs across all levels.
    fn live(&self) -> usize {
        self.counts.iter().sum()
    }

    /// Every live table ref, level by level.
    #[must_use]
    pub fn tables(&self) -> &[TableRef<KEY_MAX>] {
        &self.flat()[..self.live()]
    }

    /// Whether versions of more than one node may be live: tables of two
    /// nodes, or a mixed one. Only then can a key have versions of several
    /// nodes, which a read merges node by node (ADR-0094).
    pub(crate) fn has_several_nodes(&self) -> bool {
        let mut tables = self.tables().iter();
        tables
            .next()
            .is_some_and(|first| first.is_mixed() || tables.any(|t| t.node_id != first.node_id))
    }

    /// The mixed tables that cover `key`, all but `exclude`.
    pub(crate) fn mixed_over<'a>(
        &'a self,
        key: &'a [u8],
        exclude: Option<u32>,
    ) -> impl Iterator<Item = &'a TableRef<KEY_MAX>> {
        self.tables()
            .iter()
            .filter(move |t| t.is_mixed() && Some(t.id) != exclude && t.covers(key))
    }

    /// The first node after `after`, in id order, with a table of its own
    /// that covers `key` (mixed tables are not counted), and the greatest wall of its tables there: nothing
    /// the node holds for `key` in them ranks above it. The table
    /// `exclude` is left out. Repeated from `None`, this visits every
    /// such node once.
    pub(crate) fn next_node_over(
        &self,
        key: &[u8],
        after: Option<u32>,
        exclude: Option<u32>,
    ) -> Option<(u32, u64)> {
        let mut next: Option<(u32, u64)> = None;
        for t in self.tables() {
            if t.is_mixed()
                || after.is_some_and(|a| t.node_id <= a)
                || next.is_some_and(|(n, _)| t.node_id > n)
                || Some(t.id) == exclude
                || !t.covers(key)
            {
                continue;
            }
            next = match next {
                Some((n, wall)) if n == t.node_id => Some((n, wall.max(t.seal_wall))),
                _ => Some((t.node_id, t.seal_wall)),
            };
        }
        next
    }

    /// Whether the tables that cover `key` may hold versions of it of more
    /// than one node. A mixed table holds one node's versions of a key, so
    /// one alone does not.
    pub(crate) fn several_nodes_over(&self, key: &[u8], exclude: Option<u32>) -> bool {
        if !self.has_several_nodes() {
            return false;
        }
        let mixed = self.mixed_over(key, exclude).take(2).count();
        let first = self.next_node_over(key, None, exclude);
        mixed > 1
            || first.is_some_and(|(n, _)| {
                mixed > 0 || self.next_node_over(key, Some(n), exclude).is_some()
            })
    }

    /// Pool entries still free.
    #[must_use]
    pub fn free_refs(&self) -> usize {
        Self::CAPACITY - self.live()
    }

    /// Inserts `tref` into `level` at pool index `pos`, shifting every
    /// later level's refs up by one.
    fn insert_at<E>(
        &mut self,
        pos: usize,
        level: usize,
        tref: TableRef<KEY_MAX>,
    ) -> Result<(), Error<E>> {
        let used = self.live();
        if used >= Self::CAPACITY {
            return Err(Error::ManifestFull);
        }
        let flat = self.flat_mut();
        flat.copy_within(pos..used, pos + 1);
        flat[pos] = tref;
        self.counts[level] += 1;
        Ok(())
    }

    /// Manifest sequence number: the next commit takes the one after it.
    /// Bumped per commit, and by whole rounds of the copies when recovery
    /// finds that a torn commit used the next one.
    #[must_use]
    pub const fn seq(&self) -> u64 {
        self.seq
    }

    /// First WAL block still needed for recovery.
    #[must_use]
    pub const fn wal_head(&self) -> u64 {
        self.wal_head
    }

    /// Sets the WAL head (advanced past flushed WAL blocks on flush).
    pub const fn set_wal_head(&mut self, head: u64) {
        self.wal_head = head;
    }

    /// Highest sequence number that has left the WAL (see the field docs):
    /// the WAL replay floor.
    #[must_use]
    pub const fn flushed_seq(&self) -> u64 {
        self.flushed_seq
    }

    /// Highest sequence number issued as of the last commit: the floor the
    /// sequence counter resumes from.
    #[must_use]
    pub const fn seq_high(&self) -> u64 {
        self.seq_high
    }

    /// Records a flush: every mutation with `seq <= seq` has left the WAL.
    /// Monotone — a lower value never lowers either floor.
    pub const fn note_flushed(&mut self, seq: u64) {
        if seq > self.flushed_seq {
            self.flushed_seq = seq;
        }
        self.raise_seq_high(seq);
    }

    /// Raises the persisted sequence high-water mark. Monotone.
    pub const fn raise_seq_high(&mut self, seq: u64) {
        if seq > self.seq_high {
            self.seq_high = seq;
        }
    }

    /// Next table id to assign.
    #[must_use]
    pub const fn next_table_id(&self) -> u32 {
        self.next_table_id
    }

    /// Advances the table-id counter.
    ///
    /// # Errors
    ///
    /// [`Error::CounterExhausted`] on counter overflow (unreachable in
    /// practice).
    pub fn bump_table_id<E>(&mut self) -> Result<(), Error<E>> {
        self.next_table_id = self
            .next_table_id
            .checked_add(1)
            .ok_or(Error::CounterExhausted)?;
        Ok(())
    }

    /// Allocates the next table id, returning it.
    ///
    /// # Errors
    ///
    /// [`Error::CounterExhausted`] on counter overflow (unreachable in
    /// practice).
    pub fn alloc_table_id<E>(&mut self) -> Result<u32, Error<E>> {
        let id = self.next_table_id;
        self.bump_table_id()?;
        Ok(id)
    }

    /// Raises the next-table-id floor to at least `floor`.
    ///
    /// Used when ingesting an externally-sealed table whose id may be
    /// above the local counter: future local tables must never collide
    /// with an ingested id. Idempotent and monotone — never lowers the
    /// counter.
    pub const fn advance_next_table_id(&mut self, floor: u32) {
        if floor > self.next_table_id {
            self.next_table_id = floor;
        }
    }

    /// Finds a live table by id, searching every level.
    #[must_use]
    pub fn find_table(&self, id: u32) -> Option<&TableRef<KEY_MAX>> {
        self.tables().iter().find(|t| t.id == id)
    }

    /// True when level 0 already holds `TABLES` tables: flush must wait
    /// for compaction to drain it.
    #[must_use]
    pub const fn l0_is_full(&self) -> bool {
        self.counts[0] >= TABLES
    }

    /// Appends a table ref to level 0 (flush output; oldest first).
    ///
    /// # Errors
    ///
    /// [`Error::ManifestFull`] when level 0 already holds `TABLES` tables
    /// or the pool is full.
    pub fn add_l0_table<E>(&mut self, tref: TableRef<KEY_MAX>) -> Result<(), Error<E>> {
        if self.counts[0] >= TABLES {
            return Err(Error::ManifestFull);
        }
        self.insert_at(self.counts[0], 0, tref)
    }

    /// Live table refs of level 0, oldest first.
    #[must_use]
    pub fn l0(&self) -> &[TableRef<KEY_MAX>] {
        &self.flat()[..self.counts[0]]
    }

    /// Live table refs of level `idx`, or `None` when `idx` is out of
    /// range. Level 0 holds overlapping flush output, oldest first; in a
    /// deeper level the tables of one node are disjoint and in key order,
    /// and tables of different nodes may overlap (ADR-0067).
    #[must_use]
    pub fn level(&self, idx: usize) -> Option<&[TableRef<KEY_MAX>]> {
        if idx >= LEVELS {
            return None;
        }
        let s = self.start(idx);
        Some(&self.flat()[s..s + self.counts[idx]])
    }

    /// Adds a table ref to `level`: appended to level 0, inserted into
    /// a deeper level in first-key order, searched only between its own
    /// node's neighbours (so always in key order among them). The caller keeps
    /// the key ranges of one node's tables in a deeper level disjoint
    /// (compaction's job selection does); other nodes' tables may
    /// overlap them (ADR-0067).
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] when `level` is out of range, or
    /// [`Error::ManifestFull`] when level 0 or the pool is full.
    pub fn add_table_to_level<E>(
        &mut self,
        level: usize,
        tref: TableRef<KEY_MAX>,
    ) -> Result<(), Error<E>> {
        if level >= LEVELS {
            return Err(Error::BadLevel { level });
        }
        if level == 0 {
            return self.add_l0_table(tref);
        }
        let s = self.start(level);
        let within = insert_position(
            self.flat()[s..s + self.counts[level]].iter().copied(),
            &tref,
        );
        self.insert_at(s + within, level, tref)
    }

    /// Removes the table with `id` from `level`, keeping the pool packed.
    /// Returns `true` when a table was removed.
    ///
    /// Removing a table that is not there is not an error — compaction
    /// replays its input set against the live manifest, and a missing input
    /// simply means there is nothing to remove.
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] when `level` is out of range.
    pub fn remove_table_from_level<E>(&mut self, level: usize, id: u32) -> Result<bool, Error<E>> {
        if level >= LEVELS {
            return Err(Error::BadLevel { level });
        }
        let s = self.start(level);
        let Some(pos) = self.flat()[s..s + self.counts[level]]
            .iter()
            .position(|t| t.id == id)
        else {
            return Ok(false);
        };
        let used = self.live();
        let flat = self.flat_mut();
        flat.copy_within(s + pos + 1..used, s + pos);
        flat[used - 1] = TableRef::EMPTY;
        self.counts[level] -= 1;
        Ok(true)
    }

    /// Raises the live lower bound of table `id` at `level` to `first`:
    /// every entry and range-tombstone piece below `first` becomes dead to
    /// all readers. Compaction commits its outputs a table at a time; once
    /// an output holding every input key up to some frontier is live, each
    /// input still straddling the frontier is narrowed past it, so the
    /// merged prefix is read only from the output. Returns `false` when
    /// the table is not at `level`.
    ///
    /// `first` must not exceed the table's `last_key` (the caller narrows
    /// only tables straddling the frontier), so a deeper level stays sorted
    /// and disjoint.
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] when `level` is out of range.
    pub fn narrow_table<E>(
        &mut self,
        level: usize,
        id: u32,
        first: KeyBound<KEY_MAX>,
    ) -> Result<bool, Error<E>> {
        if level >= LEVELS {
            return Err(Error::BadLevel { level });
        }
        let s = self.start(level);
        let n = self.counts[level];
        let Some(t) = self.flat_mut()[s..s + n].iter_mut().find(|t| t.id == id) else {
            return Ok(false);
        };
        debug_assert!(first.as_slice() <= t.last_key.as_slice());
        if first.as_slice() > t.first_key.as_slice() {
            t.first_key = first;
        }
        Ok(true)
    }

    /// Highest sequence number across all live tables (0 when empty).
    ///
    /// Derived, so it can *fall* when compaction or archival removes the
    /// tables holding the newest sequences. Never use it as a durable
    /// floor: that is what [`flushed_seq`](Self::flushed_seq) and
    /// [`seq_high`](Self::seq_high) are for.
    #[must_use]
    pub fn max_seq(&self) -> u64 {
        self.tables().iter().map(|t| t.max_seq).max().unwrap_or(0)
    }

    /// Body bytes a block carries: the block minus its header and CRC.
    const fn chunk<const BLOCK: usize>() -> usize {
        BLOCK - BLOCK_HEADER - BLOCK_CRC
    }

    /// The largest body any manifest of this shape can encode to: every
    /// pool entry in use, every key bound at `KEY_MAX` bytes.
    const MAX_BODY: usize = 8 + 4 + 8 + 8 + 4 + 4 * LEVELS + Self::CAPACITY * (63 + 2 * KEY_MAX);

    /// Blocks one copy of this manifest shape can need, at most: the size
    /// of every copy in a [`ManifestLayout`]. A compile-time function of
    /// `LEVELS`, `TABLES`, `KEY_MAX`, and `BLOCK`.
    #[must_use]
    pub const fn max_blocks<const BLOCK: usize>() -> u64 {
        Self::MAX_BODY.div_ceil(Self::chunk::<BLOCK>()) as u64
    }

    /// Body bytes this manifest encodes to.
    #[must_use]
    pub fn body_len(&self) -> usize {
        self.view_body_len(&ManifestEdit::EMPTY)
    }

    /// Blocks this manifest's copy occupies now.
    #[must_use]
    pub fn encoded_blocks<const BLOCK: usize>(&self) -> usize {
        Self::blocks_for::<BLOCK>(self.body_len())
    }

    /// Blocks a body of `len` bytes occupies.
    const fn blocks_for<const BLOCK: usize>(len: usize) -> usize {
        let n = len.div_ceil(Self::chunk::<BLOCK>());
        if n == 0 { 1 } else { n }
    }

    /// Body bytes of the manifest as `edit` would leave it.
    fn view_body_len(&self, edit: &ManifestEdit<KEY_MAX>) -> usize {
        let mut refs = 0;
        for li in 0..LEVELS {
            self.view_level(edit, li, |t| {
                refs += 63 + usize::from(t.first_key.len) + usize::from(t.last_key.len);
            });
        }
        8 + 4 + 8 + 8 + 4 + 4 * LEVELS + refs
    }

    /// Calls `f` on each ref of level `li` as `edit` would leave it, in
    /// order: removed refs skipped, narrowed refs with their new first
    /// key, the added ref (if it goes to `li`) appended to level 0 or
    /// inserted in first-key order — exactly what
    /// [`apply_edit`](Self::apply_edit) produces.
    fn view_level(
        &self,
        edit: &ManifestEdit<KEY_MAX>,
        li: usize,
        mut f: impl FnMut(&TableRef<KEY_MAX>),
    ) {
        let s = self.start(li);
        let mut pending = edit.added.filter(|(l, _)| *l == li).map(|(_, t)| t);
        // Where the added ref goes among the refs the edit leaves: the
        // rule `add_table_to_level` applies after the removals.
        let at = match pending {
            Some(a) if li > 0 => insert_position(
                (s..s + self.counts[li])
                    .filter(|&pos| !bit(edit.removed, pos))
                    .map(|pos| self.view_ref(edit, pos)),
                &a,
            ),
            _ => usize::MAX,
        };
        let mut kept = 0usize;
        for pos in s..s + self.counts[li] {
            if bit(edit.removed, pos) {
                continue;
            }
            let t = &self.view_ref(edit, pos);
            if li > 0
                && kept == at
                && let Some(a) = pending
            {
                f(&a);
                pending = None;
            }
            kept += 1;
            f(t);
        }
        if let Some(a) = pending {
            f(&a);
        }
    }

    /// The ref at pool position `pos` as `edit` would leave it: narrowed
    /// and stamped where the edit says so.
    fn view_ref(&self, edit: &ManifestEdit<KEY_MAX>, pos: usize) -> TableRef<KEY_MAX> {
        let mut t = self.flat()[pos];
        if bit(edit.narrowed, pos) {
            t.first_key = edit.narrow_to;
        }
        // A stamp rides along with whatever ref the position holds.
        if let Some(stamp) = &edit.stamped {
            stamp.apply(&mut t);
        }
        t
    }

    /// Writes the body of the manifest as `edit` would leave it to `w`,
    /// which keeps only the bytes of one block's chunk.
    /// `digest` takes the place of the level count when there is one.
    fn write_body(&self, edit: &ManifestEdit<KEY_MAX>, digest: Option<u32>, w: &mut Window<'_>) {
        w.u64(edit.wal_head.unwrap_or(self.wal_head));
        w.u32(self.next_table_id.max(edit.next_table_id));
        w.u64(self.flushed_seq.max(edit.flushed));
        w.u64(self.seq_high.max(edit.seq_high).max(edit.flushed));
        // `LEVELS` and each level's count are bounded by the pool, far
        // below `u32::MAX`.
        #[allow(clippy::cast_possible_truncation)]
        w.u32(digest.unwrap_or(LEVELS as u32));
        for li in 0..LEVELS {
            let mut n = 0u32;
            self.view_level(edit, li, |_| n += 1);
            w.u32(n);
            self.view_level(edit, li, |tref| {
                w.u32(tref.id);
                w.u64(tref.first_block);
                w.u32(tref.block_count);
                w.u16(tref.first_key.len);
                w.bytes(tref.first_key.as_slice());
                w.u16(tref.last_key.len);
                w.bytes(tref.last_key.as_slice());
                w.u64(tref.max_seq);
                w.u64(tref.min_seq);
                w.u32(tref.entry_count);
                w.u32(tref.rdel_blocks);
                w.u16(tref.bloom_blocks);
                w.u8(tref.bloom_k);
                w.u32(tref.bloom_len);
                w.u32(tref.node_id);
                w.u64(tref.seal_wall);
            });
        }
    }

    /// Encodes block `index` of this manifest's copy into `out`: header,
    /// the body's `index`-th chunk, CRC, zero padding. It carries no layout
    /// digest: only a [`Db`](crate::Db)'s commits do.
    ///
    /// # Errors
    ///
    /// [`Error::ManifestFull`] when `index` is past the copy's last block.
    pub fn encode_block<E, const BLOCK: usize>(
        &self,
        index: usize,
        out: &mut [u8; BLOCK],
    ) -> Result<(), Error<E>> {
        self.encode_view_block(&ManifestEdit::EMPTY, self.seq, None, index, out)
    }

    /// Encodes block `index` of the copy of this manifest as `edit` would
    /// leave it, stamped with `seq` and the layout `digest`.
    fn encode_view_block<E, const BLOCK: usize>(
        &self,
        edit: &ManifestEdit<KEY_MAX>,
        seq: u64,
        digest: Option<u32>,
        index: usize,
        out: &mut [u8; BLOCK],
    ) -> Result<(), Error<E>> {
        let chunk = Self::chunk::<BLOCK>();
        let body = self.view_body_len(edit);
        let count = Self::blocks_for::<BLOCK>(body);
        if index >= count {
            return Err(Error::ManifestFull);
        }
        let lo = index * chunk;
        let len = body.saturating_sub(lo).min(chunk);
        out.fill(0);
        {
            let mut w = Window {
                out: &mut out[BLOCK_HEADER..BLOCK_HEADER + len],
                pos: 0,
                lo,
            };
            self.write_body(edit, digest, &mut w);
        }
        let magic = if digest.is_some() {
            MANIFEST_MAGIC
        } else {
            PLAIN_MAGIC
        };
        out[0..8].copy_from_slice(&magic.to_le_bytes());
        out[8..16].copy_from_slice(&seq.to_le_bytes());
        let (i16, c16, l32) = (
            u16::try_from(index).map_err(|_| Error::ManifestFull)?,
            u16::try_from(count).map_err(|_| Error::ManifestFull)?,
            u32::try_from(len).map_err(|_| Error::ManifestFull)?,
        );
        out[16..18].copy_from_slice(&i16.to_le_bytes());
        out[18..20].copy_from_slice(&c16.to_le_bytes());
        out[20..24].copy_from_slice(&l32.to_le_bytes());
        let crc_end = BLOCK_HEADER + len;
        let crc = crc32(&out[..crc_end]);
        out[crc_end..crc_end + BLOCK_CRC].copy_from_slice(&crc.to_le_bytes());
        Ok(())
    }

    /// Serializes a manifest that fits one block into `out` (a one-block
    /// copy). Tools and tests use it; commits go through
    /// [`commit_to`](Self::commit_to), which spreads larger manifests over
    /// several blocks.
    ///
    /// # Errors
    ///
    /// [`Error::ManifestFull`] when the manifest needs more than one
    /// block.
    pub fn encode<E, const BLOCK: usize>(&self, out: &mut [u8; BLOCK]) -> Result<(), Error<E>> {
        if self.encoded_blocks::<BLOCK>() > 1 {
            return Err(Error::ManifestFull);
        }
        self.encode_block(0, out)
    }

    /// Decodes a one-block copy (the inverse of [`encode`](Self::encode)).
    /// Any structural problem yields [`Error::CorruptManifest`] — never a
    /// partial manifest.
    ///
    /// # Errors
    ///
    /// [`Error::CorruptManifest`] on any inconsistency, including a copy
    /// that spans more than one block.
    pub fn decode<E, const BLOCK: usize>(buf: &[u8; BLOCK]) -> Result<Self, Error<E>> {
        let head = check_block(buf).ok_or(Error::CorruptManifest)?;
        if head.index != 0 || head.count != 1 {
            return Err(Error::CorruptManifest);
        }
        let mut src = SliceSource {
            body: &buf[BLOCK_HEADER..BLOCK_HEADER + head.len],
        };
        // A slice source never waits: one poll runs the decode to the end.
        let decoded = {
            let mut fut = core::pin::pin!(Self::decode_body::<E, _>(&mut src, head.has_digest));
            let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
            match fut.as_mut().poll(&mut cx) {
                core::task::Poll::Ready(d) => d,
                core::task::Poll::Pending => Err(Error::CorruptManifest),
            }
        };
        let mut out = decoded?;
        if !src.body.is_empty() {
            return Err(Error::CorruptManifest);
        }
        out.seq = head.seq;
        Ok(out)
    }

    /// Parses a body from `src`: [`Error::CorruptManifest`] on any
    /// inconsistency. A body with a layout digest has no level count of
    /// its own: the digest covers it, and [`probe_copy`](Self::probe_copy)
    /// compared it.
    async fn decode_body<E, S: BodySource<E>>(
        src: &mut S,
        has_digest: bool,
    ) -> Result<Self, Error<E>> {
        let corrupt = || Error::CorruptManifest;
        let mut out = Self::new();
        out.wal_head = src.u64().await?;
        out.next_table_id = src.u32().await?;
        out.flushed_seq = src.u64().await?;
        out.seq_high = src.u64().await?;
        let levels = src.u32().await?;
        if !has_digest && usize::try_from(levels).map_err(|_| corrupt())? != LEVELS {
            return Err(corrupt());
        }
        let mut total = 0usize;
        for li in 0..LEVELS {
            let count = usize::try_from(src.u32().await?).map_err(|_| corrupt())?;
            // Level 0 is capped at TABLES; the whole tree at the pool.
            if (li == 0 && count > TABLES) || count > Self::CAPACITY - total {
                return Err(corrupt());
            }
            for i in 0..count {
                let t = Self::decode_tableref(src).await?;
                // A mixed table came with the digest: in an older image
                // the id is a node's, whose tables name no origins. Never
                // read one as the other (ADR-0092).
                if t.is_mixed() && (!has_digest || t.seal_wall == 0 || t.rdel_blocks != 0) {
                    return Err(corrupt());
                }
                out.flat_mut()[total + i] = t;
            }
            out.counts[li] = count;
            total += count;
        }
        Ok(out)
    }

    /// Decodes one table ref.
    async fn decode_tableref<E, S: BodySource<E>>(
        src: &mut S,
    ) -> Result<TableRef<KEY_MAX>, Error<E>> {
        Ok(TableRef {
            id: src.u32().await?,
            first_block: src.u64().await?,
            block_count: src.u32().await?,
            first_key: Self::decode_bound(src).await?,
            last_key: Self::decode_bound(src).await?,
            max_seq: src.u64().await?,
            min_seq: src.u64().await?,
            entry_count: src.u32().await?,
            rdel_blocks: src.u32().await?,
            bloom_blocks: src.u16().await?,
            bloom_k: src.u8().await?,
            bloom_len: src.u32().await?,
            node_id: src.u32().await?,
            seal_wall: src.u64().await?,
        })
    }

    /// Decodes one key bound.
    async fn decode_bound<E, S: BodySource<E>>(src: &mut S) -> Result<KeyBound<KEY_MAX>, Error<E>> {
        let len = src.u16().await?;
        let n = usize::from(len);
        if n > KEY_MAX {
            return Err(Error::CorruptManifest);
        }
        let mut bytes = [0u8; KEY_MAX];
        src.take(&mut bytes[..n]).await?;
        Ok(KeyBound { len, bytes })
    }

    /// Recovers the two-copy manifest at blocks `a` and `b`: shorthand for
    /// [`recover_from`](Self::recover_from) with [`ManifestLayout::pair`].
    ///
    /// # Errors
    ///
    /// As [`recover_from`](Self::recover_from).
    pub async fn recover<D: BlockDevice, const BLOCK: usize>(
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        a: u64,
        b: u64,
    ) -> Result<(Self, bool), Error<D::Error>> {
        Self::recover_from(device, scratch, ManifestLayout::pair(a, b)).await
    }

    /// Reads every copy and returns the newest intact one.
    ///
    /// A copy is intact when all of its blocks carry valid CRCs, the same
    /// `seq`, and a consistent index and count. Copies that were never
    /// written are blank — all zeros on a zeroed device, all `0xFF` on
    /// erased NOR flash. No intact copy but a blank one means a fresh
    /// device (`true`): either nothing was ever committed, or the *first*
    /// commit was torn, and then the WAL (whose head is still `wal_start`)
    /// replays everything — no data loss, the orphaned blocks are simply
    /// never referenced.
    ///
    /// An intact copy of another format version (`hrtman` and other
    /// digits) rejects the whole image; a copy torn inside its magic is
    /// merely corrupt.
    ///
    /// # Errors
    ///
    /// [`Error::CorruptManifest`] when no copy is intact or blank, or a
    /// copy is another format version's; [`Error::LayoutChanged`] when a
    /// [`Db`](crate::Db)'s layout does not match the digest in a copy; or
    /// [`Error::Device`] on I/O failure.
    pub async fn recover_from<D: BlockDevice, const BLOCK: usize>(
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(Self, bool), Error<D::Error>> {
        let stride = Self::max_blocks::<BLOCK>();
        let mut best: Option<(u64, u64, usize, bool)> = None;
        let mut blank = false;
        for k in 0..layout.copies() {
            let start = layout.copy_start(k, stride);
            // A copy that probes corrupt is probed again before recovery
            // falls back to an older one: a glitch on the bus fails one
            // read, a torn commit every read (ADR-0061). A foreign copy
            // is final at once: it carries a valid CRC over its own
            // magic, which a glitch cannot forge, and a later glitched
            // read must not demote it to corrupt beside a blank copy.
            let mut probe = Probe::Corrupt;
            for _ in 0..RECOVERY_READS {
                probe = Self::probe_copy(&*device, scratch, start, stride, layout.digest).await?;
                if !matches!(probe, Probe::Corrupt) {
                    break;
                }
            }
            match probe {
                Probe::Intact {
                    seq,
                    count,
                    has_digest,
                } => {
                    if best.is_none_or(|(s, ..)| seq > s) {
                        best = Some((seq, start, count, has_digest));
                    }
                }
                Probe::Blank => blank = true,
                Probe::Corrupt => {}
                // Another version's image: rejected, never read as a
                // fresh device beside a blank copy (its WAL would replay
                // over tables this version cannot see).
                Probe::Foreign => return Err(Error::CorruptManifest),
                Probe::OtherLayout => return Err(Error::LayoutChanged),
            }
        }
        let Some((seq, start, count, has_digest)) = best else {
            return if blank {
                Ok((Self::new(), true))
            } else {
                Err(Error::CorruptManifest)
            };
        };
        let mut src = BlockSource::<D, BLOCK> {
            device: &*device,
            scratch,
            start,
            count,
            next: 0,
            off: 0,
            len: 0,
        };
        let mut out = Self::decode_body(&mut src, has_digest).await?;
        if src.next != count || src.off != src.len {
            return Err(Error::CorruptManifest);
        }
        out.seq = seq;
        out.number_past_torn(&*device, scratch, layout).await?;
        Ok((out, false))
    }

    /// Makes the next commit's number higher than every number left in the
    /// copy it overwrites, by skipping whole rounds of the copies.
    ///
    /// A power cut inside a commit can leave any of its blocks there under
    /// the number after this manifest's. Reused, that number would let a
    /// second torn commit's blocks pass with them as one copy, as after a
    /// failed commit ([`recommit_after_failure`](Self::recommit_after_failure)).
    /// Costs a read of one copy.
    async fn number_past_torn<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(), Error<D::Error>> {
        let copies = u64::from(layout.copies());
        let stride = Self::max_blocks::<BLOCK>();
        let next = self.seq.saturating_add(1);
        // `next % copies < copies <= u32::MAX`: the narrowing is exact.
        #[allow(clippy::cast_possible_truncation)]
        let start = layout.copy_start((next % copies) as u32, stride);
        for id in start..start.saturating_add(stride) {
            // A glitch must not hide a number (ADR-0061).
            for _ in 0..RECOVERY_READS {
                read_block(device, id, scratch).await?;
                if let Some(head) = check_block(scratch) {
                    if head.seq > self.seq {
                        let rounds = (head.seq - self.seq).div_ceil(copies);
                        self.seq = rounds
                            .checked_mul(copies)
                            .and_then(|skip| self.seq.checked_add(skip))
                            .ok_or(Error::CounterExhausted)?;
                    }
                    break;
                }
                if is_blank(scratch) {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Checks one copy: blank, intact (with its `seq` and block count), or
    /// corrupt.
    async fn probe_copy<D: BlockDevice, const BLOCK: usize>(
        device: &D,
        scratch: &mut [u8; BLOCK],
        start: u64,
        stride: u64,
        digest: Option<u32>,
    ) -> Result<Probe, Error<D::Error>> {
        read_block(device, start, scratch).await?;
        if is_blank(scratch) {
            return Ok(Probe::Blank);
        }
        if is_foreign::<BLOCK>(scratch) {
            return Ok(Probe::Foreign);
        }
        let Some(head) = check_block(scratch) else {
            return Ok(Probe::Corrupt);
        };
        // Before anything the layout decides, such as how long a copy may
        // be. One intact block is proof: a torn write cannot forge it.
        if digest.is_some_and(|d| other_digest(scratch, d)) {
            return Ok(Probe::OtherLayout);
        }
        if head.index != 0 || head.count == 0 || head.count as u64 > stride {
            return Ok(Probe::Corrupt);
        }
        let chunk = Self::chunk::<BLOCK>();
        if head.count > 1 && head.len != chunk {
            return Ok(Probe::Corrupt);
        }
        for i in 1..head.count {
            read_block(device, start + i as u64, scratch).await?;
            let Some(h) = check_block(scratch) else {
                return Ok(Probe::Corrupt);
            };
            let last = i + 1 == head.count;
            if h.seq != head.seq
                || h.index != i
                || h.count != head.count
                || (!last && h.len != chunk)
            {
                return Ok(Probe::Corrupt);
            }
        }
        Ok(Probe::Intact {
            seq: head.seq,
            count: head.count,
            has_digest: head.has_digest,
        })
    }

    /// Whether a device on which [`recover_from`](Self::recover_from)
    /// found no manifest holds one of another layout after all, in the
    /// blocks of this layout's copies or in `wal`. Copy 0 usually shows it
    /// at once, being where every [`whole_device`](crate::Config::whole_device)
    /// layout keeps one; this is for a copy 0 that a power cut tore or left
    /// erased, or that was written in larger blocks. A blank copy 0 alone
    /// does not mean a device never opened, so the first open of one reads
    /// these regions too, once: it then writes the manifest that ends the
    /// search.
    pub(crate) async fn finds_other_layout<D: BlockDevice, const BLOCK: usize>(
        device: &D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
        wal: core::ops::Range<u64>,
    ) -> Result<bool, Error<D::Error>> {
        let Some(digest) = layout.digest else {
            return Ok(false);
        };
        let stride = Self::max_blocks::<BLOCK>();
        for k in 0..layout.copies() {
            let start = layout.copy_start(k, stride);
            for id in start..start.saturating_add(stride) {
                if holds_other_layout(device, id, scratch, digest).await? {
                    return Ok(true);
                }
            }
        }
        for id in wal {
            if holds_other_layout(device, id, scratch, digest).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Makes the first commit of a device that holds no manifest go to copy
    /// 0, which is where every layout looks first for a digest, under a
    /// number no torn first commit left there.
    pub(crate) async fn begin_at_copy_0<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(), Error<D::Error>> {
        // The next sequence number, `copies`, is copy 0's.
        self.seq = u64::from(layout.copies()) - 1;
        self.number_past_torn(device, scratch, layout).await
    }

    /// Commits to the two-copy manifest at blocks `a` and `b`: shorthand
    /// for [`commit_to`](Self::commit_to) with [`ManifestLayout::pair`].
    ///
    /// # Errors
    ///
    /// As [`commit_to`](Self::commit_to).
    pub async fn commit<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        a: u64,
        b: u64,
    ) -> Result<(), Error<D::Error>> {
        self.commit_to(device, scratch, ManifestLayout::pair(a, b))
            .await
    }

    /// Commits: writes copy `seq + 1` (of `copies`, round robin) block by
    /// block, flushes the device, then bumps `seq`. Only the blocks the
    /// manifest currently fills are written.
    ///
    /// # Errors
    ///
    /// [`Error::CounterExhausted`] when the sequence counter overflows, or
    /// [`Error::Device`] on I/O failure (`seq` is then unchanged).
    pub async fn commit_to<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(), Error<D::Error>> {
        self.commit_edit(&ManifestEdit::EMPTY, device, scratch, layout)
            .await
    }

    /// Commits the manifest as `edit` would leave it, then applies `edit`
    /// in memory — only once the commit has landed. A failed commit leaves
    /// this manifest exactly as it was, like committing an edited copy,
    /// but without the copy: the caller's future holds the small `edit`
    /// instead of a whole manifest.
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] or [`Error::ManifestFull`] when the edit does
    /// not fit (checked before any I/O); [`Error::CounterExhausted`] when
    /// the sequence counter overflows; [`Error::Device`] on I/O failure.
    pub async fn commit_edit<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        edit: &ManifestEdit<KEY_MAX>,
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(), Error<D::Error>> {
        self.check_edit(edit)?;
        let seq = self.seq.checked_add(1).ok_or(Error::CounterExhausted)?;
        let copies = u64::from(layout.copies());
        // `seq % copies < copies <= u32::MAX`: the narrowing is exact.
        #[allow(clippy::cast_possible_truncation)]
        let k = (seq % copies) as u32;
        let start = layout.copy_start(k, Self::max_blocks::<BLOCK>());
        let blocks = Self::blocks_for::<BLOCK>(self.view_body_len(edit));
        for i in 0..blocks {
            self.encode_view_block::<D::Error, BLOCK>(edit, seq, layout.digest, i, scratch)?;
            let id = start + i as u64;
            poll_fn(|cx| device.poll_write_block(cx, id, scratch))
                .await
                .map_err(Error::Device)?;
        }
        poll_fn(|cx| device.poll_flush(cx))
            .await
            .map_err(Error::Device)?;
        self.apply_checked(edit);
        self.seq = seq;
        Ok(())
    }

    /// Commits the manifest, unchanged, after a commit failed with a
    /// device error: to the copy that commit was writing, under a
    /// sequence number no earlier commit used.
    ///
    /// The failed commit may have landed some or all of its blocks there
    /// under `seq + 1`. A plain retry would reuse that number, and if it
    /// were torn, its blocks and the failed commit's would carry the same
    /// `seq` and `count` and pass as one copy. This skips `copies`
    /// numbers instead, which lands on the same copy: a torn rewrite then
    /// mixes blocks of two sequence numbers, which recovery rejects, and
    /// takes the previous copy (ADR-0058). The skip stays even if this
    /// commit fails too, so each attempt has a number of its own.
    ///
    /// # Errors
    ///
    /// [`Error::CounterExhausted`] when the sequence counter overflows;
    /// [`Error::Device`] on I/O failure.
    pub async fn recommit_after_failure<D: BlockDevice, const BLOCK: usize>(
        &mut self,
        device: &mut D,
        scratch: &mut [u8; BLOCK],
        layout: ManifestLayout,
    ) -> Result<(), Error<D::Error>> {
        self.seq = self
            .seq
            .checked_add(u64::from(layout.copies()))
            .ok_or(Error::CounterExhausted)?;
        self.commit_to(device, scratch, layout).await
    }

    /// Stages removing table `id` from `level` into `edit`. Returns
    /// `false` (and stages nothing) when the table is not there.
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] when `level` is out of range.
    pub fn stage_remove<E>(
        &self,
        edit: &mut ManifestEdit<KEY_MAX>,
        level: usize,
        id: u32,
    ) -> Result<bool, Error<E>> {
        let Some(pos) = self.position(level, id)? else {
            return Ok(false);
        };
        edit.removed |= 1 << pos;
        Ok(true)
    }

    /// Stages raising table `id`'s first key at `level` to `first` into
    /// `edit` (see [`narrow_table`](Self::narrow_table)). Every narrowing
    /// in one edit shares one new first key. Returns `false` when the
    /// table is not there.
    ///
    /// # Errors
    ///
    /// [`Error::BadLevel`] when `level` is out of range;
    /// [`Error::ManifestFull`] when `edit` already narrows to a different
    /// key.
    pub fn stage_narrow<E>(
        &self,
        edit: &mut ManifestEdit<KEY_MAX>,
        level: usize,
        id: u32,
        first: KeyBound<KEY_MAX>,
    ) -> Result<bool, Error<E>> {
        let Some(pos) = self.position(level, id)? else {
            return Ok(false);
        };
        if edit.narrowed != 0 && edit.narrow_to != first {
            return Err(Error::ManifestFull);
        }
        edit.narrowed |= 1 << pos;
        edit.narrow_to = first;
        Ok(true)
    }

    /// Stages stamping table `id`'s replica-merge origin
    /// (`node_id`, `seal_wall`) into `edit` — the host-driven post-seal
    /// timestamp (see `Db::stamp_table`). The stamp is
    /// position-preserving: the table keeps its level and slot. Returns
    /// `false` (and stages nothing) when the table is not there.
    ///
    /// Filling in the wall of a table that already has its node also
    /// raises, to at least `seal_wall`, the wall of each table of that
    /// node whose sequence range meets the table's: a compaction output
    /// may hold versions copied out of it before the stamp (issue #135,
    /// ADR-0076).
    ///
    /// # Errors
    ///
    /// [`Error::ManifestFull`] when the edit already stamps a table.
    pub fn stage_stamp<E>(
        &self,
        edit: &mut ManifestEdit<KEY_MAX>,
        id: u32,
        node_id: u32,
        seal_wall: u64,
    ) -> Result<bool, Error<E>> {
        let Some(t) = self.find_table(id) else {
            return Ok(false);
        };
        if edit.stamped.is_some() {
            return Err(Error::ManifestFull);
        }
        edit.stamped = Some(Stamp {
            id,
            node_id,
            seal_wall,
            spread: (t.node_id == node_id).then_some((t.min_seq, t.max_seq)),
        });
        Ok(true)
    }

    /// Pool position of table `id` at `level`.
    fn position<E>(&self, level: usize, id: u32) -> Result<Option<usize>, Error<E>> {
        const {
            assert!(
                LEVELS * TABLES <= 64,
                "manifest edits address pool positions in a 64-bit mask"
            );
        }
        if level >= LEVELS {
            return Err(Error::BadLevel { level });
        }
        let s = self.start(level);
        Ok(self.flat()[s..s + self.counts[level]]
            .iter()
            .position(|t| t.id == id)
            .map(|p| s + p))
    }

    /// Checks that `edit` fits this manifest: its positions are live, its
    /// added ref's level exists and has room, and the pool has room.
    fn check_edit<E>(&self, edit: &ManifestEdit<KEY_MAX>) -> Result<(), Error<E>> {
        let live = self.live();
        let live_mask = if live >= 64 {
            u64::MAX
        } else {
            (1u64 << live) - 1
        };
        if (edit.removed | edit.narrowed) & !live_mask != 0 {
            return Err(Error::ManifestFull);
        }
        if let Some((level, _)) = edit.added {
            if level >= LEVELS {
                return Err(Error::BadLevel { level });
            }
            let removed = edit.removed.count_ones() as usize;
            if live - removed >= Self::CAPACITY {
                return Err(Error::ManifestFull);
            }
            if level == 0 {
                let l0_mask = if self.counts[0] >= 64 {
                    u64::MAX
                } else {
                    (1u64 << self.counts[0]) - 1
                };
                let l0 = self.counts[0] - (edit.removed & l0_mask).count_ones() as usize;
                if l0 >= TABLES {
                    return Err(Error::ManifestFull);
                }
            }
        }
        Ok(())
    }

    /// Applies `edit` in memory, without committing it.
    ///
    /// # Errors
    ///
    /// As [`commit_edit`](Self::commit_edit)'s pre-I/O checks; the
    /// manifest is unchanged on error.
    pub fn apply_edit<E>(&mut self, edit: &ManifestEdit<KEY_MAX>) -> Result<(), Error<E>> {
        self.check_edit(edit)?;
        self.apply_checked(edit);
        Ok(())
    }

    /// Applies an edit that [`check_edit`](Self::check_edit) accepted:
    /// scalars, then narrowings, then removals (highest position first, so
    /// lower positions stay put), then the added ref — the order
    /// [`view_level`](Self::view_level) encodes.
    fn apply_checked(&mut self, edit: &ManifestEdit<KEY_MAX>) {
        if let Some(head) = edit.wal_head {
            self.wal_head = head;
        }
        self.note_flushed(edit.flushed);
        self.raise_seq_high(edit.seq_high);
        self.advance_next_table_id(edit.next_table_id);
        let live = self.live();
        let narrow_to = edit.narrow_to;
        // Stamps address tables by id (never reused), so they survive
        // position shifts and are position-preserving themselves.
        if let Some(stamp) = &edit.stamped {
            for t in &mut self.flat_mut()[..live] {
                stamp.apply(t);
            }
        }
        for (pos, t) in self.flat_mut()[..live].iter_mut().enumerate() {
            if bit(edit.narrowed, pos) {
                t.first_key = narrow_to;
            }
        }
        for pos in (0..live).rev() {
            if bit(edit.removed, pos) {
                let level = self.level_at(pos);
                let used = self.live();
                let flat = self.flat_mut();
                flat.copy_within(pos + 1..used, pos);
                flat[used - 1] = TableRef::EMPTY;
                self.counts[level] -= 1;
            }
        }
        if let Some((level, tref)) = edit.added {
            // Checked: the level exists and it and the pool have room.
            let added = self.add_table_to_level::<()>(level, tref);
            debug_assert!(added.is_ok(), "check_edit admitted an unfit add");
        }
    }

    /// Level of the live ref at pool position `pos`.
    fn level_at(&self, pos: usize) -> usize {
        let mut end = 0;
        for (li, &n) in self.counts.iter().enumerate() {
            end += n;
            if pos < end {
                return li;
            }
        }
        LEVELS - 1
    }
}

/// Where a table `new` goes among the tables of a deeper level, `level`
/// in order: before the first table whose first key is at or above
/// `new`'s, searched only between `new`'s neighbours of its own node —
/// after the last of its node's tables that starts below it, and no
/// later than the first that does not (ADR-0067).
///
/// A node's tables in a level are disjoint, so they stay in key order
/// whatever the other nodes' tables do. Those may overlap them, and a
/// narrowing (which raises a first key) can leave the level as a whole
/// out of first-key order; this rule never needs it to be in order. In
/// a level that is in first-key order (every single-node level is), it
/// is the first-key position.
pub(crate) fn insert_position<const KEY_MAX: usize>(
    level: impl Iterator<Item = TableRef<KEY_MAX>> + Clone,
    new: &TableRef<KEY_MAX>,
) -> usize {
    let below = |t: &TableRef<KEY_MAX>| t.first_key.as_slice() < new.first_key.as_slice();
    let mut lo = 0;
    let mut hi = None;
    let mut len = 0;
    for (i, t) in level.clone().enumerate() {
        len = i + 1;
        if hi.is_none() && t.node_id == new.node_id {
            if below(&t) {
                lo = i + 1;
            } else {
                hi = Some(i);
            }
        }
    }
    let hi = hi.unwrap_or(len);
    level
        .enumerate()
        .take(hi)
        .skip(lo)
        .find(|(_, t)| !below(t))
        .map_or(hi, |(i, _)| i)
}

/// True when bit `pos` of `mask` is set (`false` past bit 63).
const fn bit(mask: u64, pos: usize) -> bool {
    pos < 64 && (mask >> pos) & 1 == 1
}

/// A staged change to a [`Manifest`], committed with
/// [`Manifest::commit_edit`] without copying the manifest.
///
/// Scalar updates are monotone (`note_flushed`, `raise_seq_high`,
/// `advance_next_table_id`) or plain (`set_wal_head`). Table changes are
/// staged through the manifest ([`Manifest::stage_remove`],
/// [`Manifest::stage_narrow`]) — they address pool positions, so the
/// manifest must not change between staging and commit — plus at most
/// one [`add`](Self::add). They apply in the order narrow, remove, add.
#[derive(Debug, Clone, Copy)]
pub struct ManifestEdit<const KEY_MAX: usize> {
    wal_head: Option<u64>,
    flushed: u64,
    seq_high: u64,
    next_table_id: u32,
    /// Pool positions removed.
    removed: u64,
    /// Pool positions whose first key becomes `narrow_to`.
    narrowed: u64,
    narrow_to: KeyBound<KEY_MAX>,
    added: Option<(usize, TableRef<KEY_MAX>)>,
    /// Stamps a table's replica-merge origin.
    stamped: Option<Stamp>,
}

/// A staged origin stamp (see [`Manifest::stage_stamp`]).
#[derive(Debug, Clone, Copy)]
struct Stamp {
    id: u32,
    node_id: u32,
    seal_wall: u64,
    /// For a wall fill, the stamped table's `(min_seq, max_seq)`: the
    /// wall also covers the versions a compaction already copied out of
    /// it. `None` for a claim, which moves this one table to a node.
    spread: Option<(u64, u64)>,
}

impl Stamp {
    /// Applies the stamp to `t`: the stamped table takes the origin, and
    /// a table of its node that may hold some of its versions has its
    /// wall raised to the stamp's.
    fn apply<const KEY_MAX: usize>(&self, t: &mut TableRef<KEY_MAX>) {
        if t.id == self.id {
            t.node_id = self.node_id;
            t.seal_wall = self.seal_wall;
        } else if let Some(seqs) = self.spread
            && t.node_id == self.node_id
            && t.may_share_versions(seqs)
        {
            t.seal_wall = t.seal_wall.max(self.seal_wall);
        }
    }
}

impl<const KEY_MAX: usize> ManifestEdit<KEY_MAX> {
    /// The edit that changes nothing.
    pub const EMPTY: Self = Self {
        wal_head: None,
        flushed: 0,
        seq_high: 0,
        next_table_id: 0,
        removed: 0,
        narrowed: 0,
        narrow_to: KeyBound::EMPTY,
        added: None,
        stamped: None,
    };

    /// An empty edit.
    #[must_use]
    pub const fn new() -> Self {
        Self::EMPTY
    }

    /// Sets the WAL head (see [`Manifest::set_wal_head`]).
    pub const fn set_wal_head(&mut self, head: u64) {
        self.wal_head = Some(head);
    }

    /// Raises the flushed sequence and the high-water mark (see
    /// [`Manifest::note_flushed`]).
    pub const fn note_flushed(&mut self, seq: u64) {
        if seq > self.flushed {
            self.flushed = seq;
        }
    }

    /// Raises the sequence high-water mark (see
    /// [`Manifest::raise_seq_high`]).
    pub const fn raise_seq_high(&mut self, seq: u64) {
        if seq > self.seq_high {
            self.seq_high = seq;
        }
    }

    /// Raises the next table id to at least `floor` (see
    /// [`Manifest::advance_next_table_id`]).
    pub const fn advance_next_table_id(&mut self, floor: u32) {
        if floor > self.next_table_id {
            self.next_table_id = floor;
        }
    }

    /// Adds `tref` to `level`: appended to level 0, inserted in first-key
    /// order deeper (see [`Manifest::add_table_to_level`]).
    ///
    /// # Errors
    ///
    /// [`Error::ManifestFull`] when the edit already adds a table.
    pub const fn add<E>(&mut self, level: usize, tref: TableRef<KEY_MAX>) -> Result<(), Error<E>> {
        if self.added.is_some() {
            return Err(Error::ManifestFull);
        }
        self.added = Some((level, tref));
        Ok(())
    }
}

impl<const KEY_MAX: usize> Default for ManifestEdit<KEY_MAX> {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl<const LEVELS: usize, const TABLES: usize, const KEY_MAX: usize> Default
    for Manifest<LEVELS, TABLES, KEY_MAX>
{
    /// A fresh (empty) manifest; identical to [`Manifest::new`].
    fn default() -> Self {
        Self::new()
    }
}

/// What [`Manifest::probe_copy`] found.
enum Probe {
    /// Every block intact and agreeing.
    Intact {
        seq: u64,
        count: usize,
        has_digest: bool,
    },
    /// Never written.
    Blank,
    /// Written but not intact (torn or damaged).
    Corrupt,
    /// An intact manifest block of another format version (see
    /// [`is_foreign`]).
    Foreign,
    /// An intact first block whose layout digest is not this layout's.
    OtherLayout,
}

/// A manifest block's parsed header.
struct BlockHead {
    seq: u64,
    index: usize,
    count: usize,
    len: usize,
    /// The body has a layout digest in place of its level count.
    has_digest: bool,
}

/// Validates one manifest block — magic, chunk length, CRC — and returns
/// its header.
fn check_block(buf: &[u8]) -> Option<BlockHead> {
    check_block_of(buf, MANIFEST_MAGIC).or_else(|| check_block_of(buf, PLAIN_MAGIC))
}

/// Never written: zeros, or erased NOR flash.
fn is_blank(buf: &[u8]) -> bool {
    buf.iter().all(|&b| b == 0) || buf.iter().all(|&b| b == 0xFF)
}

/// Whether `buf`, an intact manifest block, is the first of a copy with a
/// layout digest other than `digest`.
fn other_digest(buf: &[u8], digest: u32) -> bool {
    let at = BLOCK_HEADER + LAYOUT_AT;
    buf.starts_with(&MANIFEST_MAGIC.to_le_bytes())
        && buf.get(16..18) == Some(&[0, 0])
        && buf
            .get(at..at + 4)
            .is_some_and(|stored| *stored != digest.to_le_bytes())
}

/// Whether `buf` begins a manifest copy of another layout: an intact first
/// block with another digest, or one cut short because it was written in
/// larger blocks. The latter has no CRC to check here, but its chunk is
/// longer than this block size ever writes. A torn block of this layout
/// never looks like that: its length is whole, or its high byte is still
/// the erased `0xFF`. A copy written in smaller blocks can also start
/// inside this one, at a multiple of [`MIN_BLOCK`].
fn starts_other_layout<const BLOCK: usize>(buf: &[u8; BLOCK], digest: u32) -> bool {
    let inside = |from: &[u8]| other_digest(from, digest) && check_block(from).is_some();
    if (MIN_BLOCK..BLOCK)
        .step_by(MIN_BLOCK)
        .any(|at| inside(&buf[at..]))
    {
        return true;
    }
    if !other_digest(buf, digest) {
        return false;
    }
    let len = u32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);
    let cut_short = len < 1 << 24
        && usize::try_from(len).is_ok_and(|len| len > BLOCK - BLOCK_HEADER - BLOCK_CRC);
    cut_short || check_block(buf).is_some()
}

/// A manifest block of another format version: "hrtman" and two ASCII
/// digits other than the two this version reads, over a block intact under that
/// version's header (its CRC computed with its own magic): the one every
/// version since "hrtman05" shares, or the single-block layout before it
/// (`magic | len: u32 | payload | crc32`). A copy of this version torn
/// or partly erased inside its magic is never that, so it stays a corrupt
/// copy that loses to an intact one (review findings, ADR-0029).
fn is_foreign<const BLOCK: usize>(buf: &[u8; BLOCK]) -> bool {
    let Some(magic) = buf.get(..8) else {
        return false;
    };
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(magic);
    bytes[..6] == *b"hrtman"
        && bytes[6].is_ascii_digit()
        && bytes[7].is_ascii_digit()
        && bytes != MANIFEST_MAGIC.to_le_bytes()
        && bytes != PLAIN_MAGIC.to_le_bytes()
        && (check_block_of(buf, u64::from_le_bytes(bytes)).is_some()
            || single_block_intact::<BLOCK>(buf))
}

/// A block intact under the single-block manifest layout of "hrtman01"
/// to "hrtman04": `magic | len: u32 | payload | crc32`, the CRC over
/// everything before it.
fn single_block_intact<const BLOCK: usize>(buf: &[u8; BLOCK]) -> bool {
    let Some(len) = buf
        .get(8..12)
        .and_then(|b| b.try_into().ok())
        .map(u32::from_le_bytes)
        .and_then(|l| usize::try_from(l).ok())
    else {
        return false;
    };
    let Some(end) = len.checked_add(12) else {
        return false;
    };
    let Some(stored) = end
        .checked_add(4)
        .and_then(|crc_end| buf.get(end..crc_end))
        .and_then(|b| b.try_into().ok())
        .map(u32::from_le_bytes)
    else {
        return false;
    };
    crc32(&buf[..end]) == stored
}

/// [`check_block`] against `magic`.
fn check_block_of(buf: &[u8], magic: u64) -> Option<BlockHead> {
    let u64_at = |o: usize| {
        buf.get(o..o + 8)
            .and_then(|b| b.try_into().ok())
            .map(u64::from_le_bytes)
    };
    if u64_at(0)? != magic {
        return None;
    }
    let seq = u64_at(8)?;
    let index = usize::from(u16::from_le_bytes(buf[16..18].try_into().ok()?));
    let count = usize::from(u16::from_le_bytes(buf[18..20].try_into().ok()?));
    let len = usize::try_from(u32::from_le_bytes(buf[20..24].try_into().ok()?)).ok()?;
    let crc_end = BLOCK_HEADER.checked_add(len)?;
    if crc_end.checked_add(BLOCK_CRC)? > buf.len() {
        return None;
    }
    let stored = u32::from_le_bytes(buf[crc_end..crc_end + BLOCK_CRC].try_into().ok()?);
    (crc32(&buf[..crc_end]) == stored).then_some(BlockHead {
        seq,
        index,
        count,
        len,
        has_digest: magic == MANIFEST_MAGIC,
    })
}

/// Whether block `id` [`starts_other_layout`]. A block that is neither
/// blank nor intact is read again first: a glitch on the bus must not hide
/// the only copy left (ADR-0061).
async fn holds_other_layout<D: BlockDevice, const BLOCK: usize>(
    device: &D,
    id: u64,
    scratch: &mut [u8; BLOCK],
    digest: u32,
) -> Result<bool, Error<D::Error>> {
    for _ in 0..RECOVERY_READS {
        read_block(device, id, scratch).await?;
        if starts_other_layout::<BLOCK>(scratch, digest) {
            return Ok(true);
        }
        if is_blank(scratch) || check_block(scratch).is_some() {
            break;
        }
    }
    Ok(false)
}

/// Reads one block.
async fn read_block<D: BlockDevice, const BLOCK: usize>(
    device: &D,
    id: u64,
    buf: &mut [u8; BLOCK],
) -> Result<(), Error<D::Error>> {
    poll_fn(|cx| device.poll_read_block(cx, id, buf))
        .await
        .map_err(Error::Device)
}

/// A body writer that keeps only one block's chunk: bytes at body offsets
/// `[lo, lo + out.len())` land in `out`, the rest are counted and dropped.
struct Window<'a> {
    out: &'a mut [u8],
    /// Body offset of the next byte.
    pos: usize,
    lo: usize,
}

impl Window<'_> {
    fn bytes(&mut self, b: &[u8]) {
        let (start, end) = (self.pos, self.pos + b.len());
        let hi = self.lo + self.out.len();
        let (from, to) = (start.max(self.lo), end.min(hi));
        if from < to {
            self.out[from - self.lo..to - self.lo].copy_from_slice(&b[from - start..to - start]);
        }
        self.pos = end;
    }

    fn u8(&mut self, v: u8) {
        self.bytes(&[v]);
    }

    fn u16(&mut self, v: u16) {
        self.bytes(&v.to_le_bytes());
    }

    fn u32(&mut self, v: u32) {
        self.bytes(&v.to_le_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.bytes(&v.to_le_bytes());
    }
}

/// Where a body is parsed from. Private, statically dispatched: the async
/// methods let one parser serve both a slice and a stream of device
/// blocks.
trait BodySource<E> {
    /// Fills `dst` from the body; [`Error::CorruptManifest`] when it runs
    /// out.
    async fn take(&mut self, dst: &mut [u8]) -> Result<(), Error<E>>;

    async fn u8(&mut self) -> Result<u8, Error<E>> {
        let mut b = [0u8; 1];
        self.take(&mut b).await?;
        Ok(b[0])
    }

    async fn u16(&mut self) -> Result<u16, Error<E>> {
        let mut b = [0u8; 2];
        self.take(&mut b).await?;
        Ok(u16::from_le_bytes(b))
    }

    async fn u32(&mut self) -> Result<u32, Error<E>> {
        let mut b = [0u8; 4];
        self.take(&mut b).await?;
        Ok(u32::from_le_bytes(b))
    }

    async fn u64(&mut self) -> Result<u64, Error<E>> {
        let mut b = [0u8; 8];
        self.take(&mut b).await?;
        Ok(u64::from_le_bytes(b))
    }
}

/// A body held in one slice.
struct SliceSource<'a> {
    body: &'a [u8],
}

impl<E> BodySource<E> for SliceSource<'_> {
    async fn take(&mut self, dst: &mut [u8]) -> Result<(), Error<E>> {
        let (head, rest) = self
            .body
            .split_at_checked(dst.len())
            .ok_or(Error::CorruptManifest)?;
        dst.copy_from_slice(head);
        self.body = rest;
        Ok(())
    }
}

/// A body streamed from a copy's blocks, one block at a time through the
/// caller's scratch buffer.
struct BlockSource<'a, D, const BLOCK: usize> {
    device: &'a D,
    scratch: &'a mut [u8; BLOCK],
    start: u64,
    count: usize,
    /// Next block of the copy to load.
    next: usize,
    /// Consumed bytes of the loaded block's chunk, and its length.
    off: usize,
    len: usize,
}

impl<D: BlockDevice, const BLOCK: usize> BodySource<D::Error> for BlockSource<'_, D, BLOCK> {
    async fn take(&mut self, dst: &mut [u8]) -> Result<(), Error<D::Error>> {
        let mut done = 0;
        while done < dst.len() {
            if self.off == self.len {
                if self.next == self.count {
                    return Err(Error::CorruptManifest);
                }
                let id = self.start + self.next as u64;
                // Re-validated: the probe read these blocks, but a read
                // is a read. One that fails is read again (ADR-0061).
                let mut head = None;
                for _ in 0..RECOVERY_READS {
                    read_block(self.device, id, self.scratch).await?;
                    head = check_block(self.scratch);
                    if head.is_some() {
                        break;
                    }
                }
                let head = head.ok_or(Error::CorruptManifest)?;
                if head.index != self.next {
                    return Err(Error::CorruptManifest);
                }
                self.next += 1;
                self.off = 0;
                self.len = head.len;
                continue;
            }
            let n = (self.len - self.off).min(dst.len() - done);
            let from = BLOCK_HEADER + self.off;
            dst[done..done + n].copy_from_slice(&self.scratch[from..from + n]);
            self.off += n;
            done += n;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyBound, MIXED_NODE, Manifest, ManifestEdit, TableRef};
    use crate::Error;

    type M = Manifest<2, 2, 8>;

    fn tref(node_id: u32, seal_wall: u64, rdel_blocks: u32) -> TableRef<8> {
        TableRef {
            id: 1,
            first_block: 10,
            block_count: 5,
            first_key: KeyBound::from_slice(b"a").unwrap(),
            last_key: KeyBound::from_slice(b"z").unwrap(),
            entry_count: 1,
            bloom_blocks: 1,
            rdel_blocks,
            node_id,
            seal_wall,
            ..TableRef::EMPTY
        }
    }

    /// The table read back from a manifest that holds it, with a layout
    /// digest (as a `Db` commits) or without (as before v0.23).
    fn read_back(t: TableRef<8>, digest: Option<u32>) -> Result<TableRef<8>, Error<()>> {
        let mut m = M::new();
        m.add_table_to_level::<()>(1, t).unwrap();
        let mut block = [0u8; 512];
        m.encode_view_block::<(), 512>(&ManifestEdit::EMPTY, 1, digest, 0, &mut block)
            .unwrap();
        M::decode::<(), 512>(&block).map(|m| m.tables()[0])
    }

    /// ADR-0092: an older image may hold a table stamped with the id that
    /// marks a mixed table now. Its entries name no origins, so it must be
    /// refused, never read as one; and so must a mixed table that breaks
    /// its own rules.
    #[test]
    fn a_mixed_table_decodes_only_where_one_can_be() {
        let mixed = read_back(tref(MIXED_NODE, 7, 0), Some(9)).unwrap();
        assert!(mixed.is_mixed());
        for (t, digest) in [
            (tref(MIXED_NODE, 7, 0), None),
            (tref(MIXED_NODE, 0, 0), Some(9)),
            (tref(MIXED_NODE, 7, 1), Some(9)),
        ] {
            let got = read_back(t, digest);
            assert!(matches!(got, Err(Error::CorruptManifest)), "{t:?} {got:?}");
        }
        // The same tables of any other node are fine.
        for (wall, rdels, digest) in [(7, 0, None), (0, 0, Some(9)), (7, 1, Some(9))] {
            assert!(
                !read_back(tref(MIXED_NODE - 1, wall, rdels), digest)
                    .unwrap()
                    .is_mixed()
            );
        }
    }
}
