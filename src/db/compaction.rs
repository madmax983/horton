//! Compaction: job selection, the bounded merge step, and its commits.
//!
//! A job moves data from a *source* level down to the *target* level below
//! it: all of L0, or one table of a deeper level, merged with every target
//! table its key range overlaps. The target tables are disjoint and sorted,
//! so one concatenating cursor reads any number of them; the sources get a
//! cursor each (L0 holds at most `TABLES < COMPACTION_KMAX` tables).
//!
//! The merge writes a *sequence* of output tables, each in its own table
//! slot, ending each at a key boundary when the next key might not fit
//! (see `Compaction::should_split`). Each output commits as soon as it is
//! sealed, in one manifest write that also settles every input against the
//! output's last key `k`: an input whose whole range lies at or below `k`
//! retires (its slot is freed), and an input straddling `k` has its live
//! lower bound raised past `k` ([`Manifest::narrow_table`]), so the prefix
//! it shares with the committed outputs is read only from them. Every
//! commit therefore leaves a consistent, disjoint, readable tree; a job
//! needs only the slot of the output it is writing plus room for the
//! sources' data, and a job cut short (crash, abort, no slot left) keeps
//! what it committed — the next select merges on from there.
//!
//! A source table that overlaps nothing below and fills at least three
//! quarters of a slot is *moved* down by a manifest edit instead of being
//! rewritten. A smaller table merges instead, absorbing a small neighbour at either edge
//! of its range, so appends consolidate into full tables rather than
//! filling the tree with one tiny table per flush.
//!
//! A *tight* job runs when no job fits its slot estimate. It needs one
//! free slot and commits an output only when its committed outputs do not
//! exceed its retired inputs, so it never grows the region (ADR-0015).
//! [`Db::request_compaction`] compacts each table from a level down once,
//! below the triggers too; at the bottom it rewrites tables in place.
//!
//! [`Manifest::narrow_table`]: crate::manifest::Manifest::narrow_table

use super::{COMPACTION_LANES, Db, Job, Lane, MAX_SNAPSHOTS};
use crate::cache::CachePort;
use crate::compact::{
    Compaction, ForeignTables, Input, MergeOutcome, Progress, RdelDrop, RdelMerger, RdelStats,
    State, TargetView, count_rdel_merge, init_cursor, ranges_overlap,
};
use crate::device::BlockDevice;
use crate::error::Error;
use crate::manifest::{KeyBound, MIXED_NODE, ManifestEdit, TableRef};
use crate::model::model_commit_ok;
use crate::slots::MAX_SLOTS;
use crate::sstable::{self, RdelEntry};

/// What `compact_select` decided.
enum Selected {
    /// No level is full: nothing to do.
    Idle,
    /// A table moved down a level by a manifest edit alone.
    Moved,
    /// A merge job is set up in the scratch.
    Merging,
    /// The request skipped tables that no job can take.
    Skipped,
}

/// How `try_select` picks and admits a job.
#[derive(Clone, Copy)]
struct Pick {
    /// Admit the job with one free slot, as a tight job.
    tight: bool,
    /// Serve the request: only due tables are sources.
    manual: bool,
}

/// Clips a merged range tombstone to an output's key range `[lo, hi)`
/// (either side open when `None`); `None` when nothing is left.
fn clip<'a, const KEY_MAX: usize>(
    e: RdelEntry<'a>,
    lo: Option<&'a KeyBound<KEY_MAX>>,
    hi: Option<&'a KeyBound<KEY_MAX>>,
) -> Option<RdelEntry<'a>> {
    let start = match lo {
        Some(lo) if lo.as_slice() > e.start => lo.as_slice(),
        _ => e.start,
    };
    let end = match hi {
        Some(hi) if hi.as_slice() < e.end => hi.as_slice(),
        _ => e.end,
    };
    (start < end).then_some(RdelEntry {
        start,
        end,
        seq: e.seq,
    })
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
    /// Reports whether [`compact_step`](Db::compact_step) has work: a job
    /// is in flight, or it would select one right now — some level above
    /// the bottom holds `>= TABLES` tables, or the table region is down to
    /// its compaction reserve while a level above the bottom has a table
    /// to push down (L0: two or more tables), or an open request has
    /// work. Unlike [`Progress::Done`], which a finished job
    /// also returns, this distinguishes "a job just finished, more may be
    /// pending" from "nothing to do" — firmware idle loops and test
    /// drivers use it to decide whether another `compact_step` is
    /// worthwhile. [`Error::NeedsCompaction`] is returned only while this
    /// is true.
    #[must_use]
    pub fn compaction_pending(&self) -> bool {
        self.job_active() || self.full_level().is_some() || self.manual_pending() || self.mix_due()
    }

    /// The level the job in `lane` is writing its outputs to, or `None`
    /// when the lane has no job in flight. For a host's statistics, and
    /// for tests of what runs beside what.
    #[must_use]
    pub fn lane_target(&self, lane: Lane) -> Option<usize> {
        let job = &self.jobs[lane.index()];
        job.active.then_some(usize::from(job.target))
    }

    /// Requests a compaction of every table from `level` down to the
    /// bottom level, also below the level triggers.
    ///
    /// [`compact_step`](Db::compact_step) then compacts each table of
    /// `level` once, then each table of the next level, down to the
    /// bottom. A table above the bottom moves down a level. A bottom table
    /// is rewritten in place. Each job applies the scratch's
    /// [`purge_before`](Compaction::purge_before) and drops the data that
    /// tombstones hide and no snapshot can see, so this gives deleted and
    /// expired space back.
    /// [`compaction_pending`](Db::compaction_pending) is true until the
    /// request is done. Flush first to include the memtable, and set
    /// `purge_before` before the request: the request does not rewrite
    /// the bottom tables its own jobs wrote. Each job applies the
    /// scratch it runs in, so with two lanes
    /// ([`compact_step_in`](Db::compact_step_in)) set it on every lane's
    /// scratch.
    ///
    /// A level's tables are the ones it holds when the request reaches
    /// that level. When a table's job gives up, the request skips that
    /// table. When no slot is free,
    /// [`compact_step`](Db::compact_step) returns [`Error::RegionFull`]. A
    /// new request replaces an open one, and a running job ends (what it
    /// committed stays). A requested job that fails with an error is
    /// skipped too. The request is in memory only: [`open`](Db::open) clears it.
    /// With one level there is no compaction, and this does nothing.
    ///
    /// # Errors
    ///
    /// [`Error::NotOpen`]; [`Error::BadLevel`] when `level` is not below
    /// `LEVELS`.
    pub fn request_compaction(&mut self, level: usize) -> Result<(), Error<D::Error>> {
        self.ensure_open()?;
        if level >= LEVELS {
            return Err(Error::BadLevel { level });
        }
        if LEVELS < 2 {
            return Ok(());
        }
        let at = u8::try_from(level).map_err(|_| Error::BadLevel { level })?;
        // A running job may serve an older request: it must not skip
        // tables for this one. Its committed outputs stay.
        self.abort_job();
        self.manual_level = Some(at);
        self.manual_mark = self.manifest.next_table_id();
        self.manual_start = self.manual_mark;
        self.manual_skip = 0;
        self.manual_settle();
        Ok(())
    }

    /// Whether the request still has table `t` to compact. Every live table
    /// has a slot (`open()` checks it), so a skip bit can always mark it.
    fn is_due(&self, t: &TableRef<KEY_MAX>) -> bool {
        t.id < self.manual_mark
            && self
                .slot_of(t)
                .is_none_or(|slot| self.manual_skip & (1u64 << slot) == 0)
    }

    /// Whether level `l` holds a table the request must compact.
    fn level_has_due(&self, l: usize) -> bool {
        self.manifest
            .level(l)
            .is_some_and(|ts| ts.iter().any(|t| self.is_due(t)))
    }

    /// Whether a level below `l` holds a table.
    fn deeper_has_tables(&self, l: usize) -> bool {
        (l + 1..LEVELS).any(|m| self.manifest.level(m).is_some_and(|ts| !ts.is_empty()))
    }

    /// Whether the request has work left.
    fn manual_pending(&self) -> bool {
        self.manual_level.is_some_and(|l| {
            let l = usize::from(l);
            self.level_has_due(l) || self.deeper_has_tables(l)
        })
    }

    /// Moves the request to the first level with due tables, and
    /// ends it when no level has work. A level the request reaches takes
    /// a new mark: every table it holds at that time is due. The bottom
    /// level takes the start mark instead: a table the request's own jobs
    /// wrote there was written at the bottom already. Nothing moves while
    /// a job runs: the job can still add tables to the next level.
    fn manual_settle(&mut self) {
        if self.job_active() {
            return;
        }
        while let Some(l) = self.manual_level {
            let l = usize::from(l);
            if self.level_has_due(l) {
                return;
            }
            if !self.deeper_has_tables(l) {
                self.manual_level = None;
                return;
            }
            // `l + 1 < LEVELS <= 64`: the cast cannot fail.
            self.manual_level = u8::try_from(l + 1).ok();
            self.manual_mark = if l + 1 == LEVELS - 1 {
                self.manual_start
            } else {
                self.manifest.next_table_id()
            };
            self.manual_skip = 0;
        }
    }

    /// True when flush and ingest are down to the compaction reserve: the
    /// next table would eat into the headroom compaction keeps.
    fn under_pressure(&self) -> bool {
        self.slots.free_slots() + self.slots.reserved_slots() <= self.compaction_reserve()
    }

    /// Whether level `l` (above the bottom) wants a job: it is full, or the
    /// region is under pressure and the level holds any table to push
    /// down: merging it into the level below collapses overwritten
    /// versions and frees slots. That holds at L0 too: a lone L0 table
    /// merged into the table below frees its slot, and waiting for a
    /// second one wedged a region whose slots above the reserve are the
    /// bottom's plus one (issue #93).
    fn wants_job(&self, l: usize, pressure: bool) -> bool {
        let n = self.manifest.level(l).map_or(0, <[_]>::len);
        n >= TABLES || (pressure && n >= 1)
    }

    /// The level the next job drains: the deepest level above the bottom
    /// holding `>= TABLES` tables. The bottom level has no table cap: it
    /// grows into whatever slots the levels above leave free.
    ///
    /// Region pressure also selects a level: once flush is down to the
    /// compaction reserve, levels below their trigger would otherwise hold
    /// stale versions (and L0 its partial fill) forever while every flush
    /// is refused. Under pressure the deepest intermediate level with a
    /// table is pushed down, then L0 once it holds a table. Every such
    /// job moves data strictly deeper, so the chain ends.
    fn full_level(&self) -> Option<usize> {
        if LEVELS < 2 {
            return None;
        }
        (0..LEVELS - 1)
            .rev()
            .find(|&l| self.wants_job(l, false))
            .or_else(|| {
                let pressure = self.under_pressure();
                (0..LEVELS - 1).rev().find(|&l| self.wants_job(l, pressure))
            })
    }

    /// Whether a mixed table can hold this shape's largest entry, and one
    /// key's run of versions: an origin makes each entry longer. Where it
    /// cannot (a block with no room to spare over the largest write), the
    /// store never mixes nodes.
    const MIXES: bool = LEVELS > 1
        && sstable::ENTRY_HEADER
            + KEY_MAX
            + VAL_MAX
            + 8
            + sstable::ORIGIN_LEN
            + sstable::MIN_DATA_TAIL
            <= BLOCK
        && sstable::index_holds::<BLOCK>(
            Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::mixed_run_blocks(MAX_SNAPSHOTS),
            KEY_MAX,
        );

    /// Whether bottom table `t` may be mixed with other nodes' (ADR-0092):
    /// its versions have the wall they will keep.
    fn mixable(&self, t: &TableRef<KEY_MAX>) -> bool {
        !t.is_mixed() && t.seal_wall != 0 && !self.stamp_may_raise(t)
    }

    /// Whether [`mixable`](Self::mixable) table `t` may be mixed now. One
    /// with range tombstones waits until they can go, since a mixed table
    /// holds none: the job applies them to the mixed tables it merges, so
    /// every reader must see them, and nothing else in their range may be
    /// older, in a table or, of the store's own node, in the memtable. Of
    /// the bottom tables in one range, the one with the least
    /// `(seal_wall, node_id)` is ready first, and then the next.
    fn mix_ready(&self, t: &TableRef<KEY_MAX>) -> bool {
        t.rdel_blocks == 0
            || (t.max_seq < self.oldest_snapshot_seq()
                && (t.node_id != self.cfg.node_id || t.max_seq < self.unflushed_from())
                && (0..LEVELS)
                    .flat_map(|l| {
                        self.manifest
                            .level(l)
                            .unwrap_or(&[])
                            .iter()
                            .map(move |u| (l, u))
                    })
                    .all(|(l, u)| {
                        u.id == t.id
                            || !ranges_overlap(t.first_key, t.last_key, u.first_key, u.last_key)
                            || if u.is_mixed() {
                                l == LEVELS - 1
                            } else if u.node_id == t.node_id {
                                u.min_seq > t.max_seq
                            } else {
                                (u.seal_wall, u.node_id) > (t.seal_wall, t.node_id)
                            }
                    }))
    }

    /// Whether mixing would do bottom table `t` good: it is small, so it
    /// may share a slot, or it lies over a mixed table, which may hold
    /// older versions of its keys.
    fn mix_gains(&self, t: &TableRef<KEY_MAX>) -> bool {
        let bottom = self.manifest.level(LEVELS - 1).unwrap_or(&[]);
        self.mixable(t)
            && (self.is_small(t)
                || Self::of_node(bottom, MIXED_NODE)
                    .any(|m| ranges_overlap(t.first_key, t.last_key, m.first_key, m.last_key)))
    }

    /// No version still to be flushed has a lower sequence.
    fn unflushed_from(&self) -> u64 {
        if self.awaits_room {
            // The memtable does not hold the log yet: every record in it
            // is above the flush floor.
            self.manifest.flushed_seq().saturating_add(1)
        } else {
            self.table.min_seq()
        }
    }

    /// Whether the bottom level wants tables of several nodes mixed. The
    /// tables of a node hold a slot of their own however small they are,
    /// so without this a region ran out of slots at a number of nodes
    /// (issue #127, ADR-0092).
    ///
    /// Only under region pressure, and only where it can free a slot: two
    /// nodes have small tables, a small table lies beside a small mixed
    /// one, or a table lies over a mixed one. A table that must wait for
    /// another ([`mix_ready`](Self::mix_ready)) counts as one of the two
    /// nodes'. Each such job turns tables of one node into mixed ones and
    /// none does the reverse, so the chain ends.
    fn mix_due(&self) -> bool {
        if !Self::MIXES || !self.under_pressure() {
            return false;
        }
        let bottom = self.manifest.level(LEVELS - 1).unwrap_or(&[]);
        for t in bottom
            .iter()
            .filter(|t| self.mix_gains(t) && self.mix_ready(t))
        {
            let (a, b) = Self::overlap_run(bottom, MIXED_NODE, t.first_key, t.last_key);
            let beside = |i: usize| {
                Self::of_node(bottom, MIXED_NODE)
                    .nth(i)
                    .is_some_and(|m| self.is_small(m))
            };
            if a < b
                || beside(b)
                || (a > 0 && beside(a - 1))
                || bottom
                    .iter()
                    .any(|u| u.node_id != t.node_id && self.mix_gains(u))
            {
                return true;
            }
        }
        false
    }

    /// Selects a job that mixes bottom tables of several nodes (see
    /// [`mix_due`](Self::mix_due)) into `c`; `None` when there is none, or
    /// none that the free slots allow.
    ///
    /// The bottom level's mixed tables are to its other tables what a
    /// level is to the one above it. The sources are tables of any node,
    /// in level order, a cursor each. The targets are the mixed tables
    /// their range overlaps, and a small one at either end of those. The
    /// outputs are mixed. Other tables in the range stay where they are:
    /// they are looked in before a tombstone drops, as any outside table.
    async fn mix_select<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        tight: bool,
        lane: usize,
    ) -> Result<Option<Selected>, Error<D::Error>> {
        let tgt = LEVELS - 1;
        let free = u64::from(self.slots.free_slots());
        // One cursor for the targets, and one to look in outside tables
        // with (ADR-0070), where there are more than two.
        let mut limit = CURSORS.saturating_sub(2).max(2);
        while limit > 0 {
            c.reset();
            let bottom = self.manifest.level(tgt).unwrap_or(&[]);
            let (mut blocks, mut key_len) = (0u64, 0usize);
            let (mut first, mut last) = (KeyBound::EMPTY, KeyBound::EMPTY);
            // The range tombstones of one table at a time: the merge
            // tells whose they are by it.
            let mut rdels = false;
            let sources = bottom.iter().filter(|t| {
                let joins = self.mix_gains(t) && !(rdels && t.rdel_blocks > 0) && self.mix_ready(t);
                rdels |= joins && t.rdel_blocks > 0;
                joins
            });
            for t in sources.take(limit) {
                c.inputs[c.n_src] = Input {
                    level: tgt,
                    tref: *t,
                };
                c.n_src += 1;
                // What its entries take once each ends in its origin.
                let origins = u64::from(t.entry_count) * sstable::ORIGIN_LEN as u64;
                blocks += t.data_blocks().unwrap_or(0) + origins.div_ceil(BLOCK as u64);
                key_len = key_len.max(Self::key_len(t));
                first = first.min(t.first_key);
                last = last.max(t.last_key);
            }
            if c.n_src == 0 {
                break;
            }
            limit = c.n_src - 1;
            let mixed = || Self::of_node(bottom, MIXED_NODE);
            let (mut a, mut b) = Self::overlap_run(bottom, MIXED_NODE, first, last);
            for t in mixed().skip(a).take(b - a) {
                key_len = key_len.max(Self::key_len(t));
            }
            let need = if tight {
                1
            } else {
                self.job_need(blocks, key_len)
            };
            if need > free || (tight && c.n_src > 1 && blocks > self.output_capacity(key_len)) {
                continue;
            }
            // The rule for small neighbours, and why none below joins a
            // tight job, is `try_select_group`'s.
            if c.n_src < CURSORS {
                let joins = |i: usize| mixed().nth(i).is_some_and(|t| self.is_small(t));
                if a > 0 && !tight && joins(a - 1) {
                    a -= 1;
                }
                if joins(b) {
                    b += 1;
                }
            } else if a < b {
                // No cursor left for the targets.
                continue;
            }
            for (k, t) in mixed().skip(a).take(b - a).enumerate() {
                c.tgt[k] = t.id;
                first = first.min(t.first_key);
                last = last.max(t.last_key);
            }
            c.n_tgt = b - a;
            c.tight = tight;
            c.job_node = MIXED_NODE;
            match self.compact_start(c, tgt, first, last, (lane, need)).await {
                // The slot is too small for a mixed table's run of one
                // key: this store cannot mix.
                Err(Error::TableTooLarge) => return Err(Error::RegionFull),
                r => r?,
            }
            return Ok(Some(Selected::Merging));
        }
        c.reset();
        Ok(None)
    }

    /// Runs one bounded compaction step using the caller's `scratch`.
    ///
    /// When some level is full, the first call selects a job for the
    /// deepest full level — all of L0, or one table of a deeper level (the
    /// one overlapping the fewest tables below) — plus the overlapping
    /// tables of the level below. A table that overlaps nothing below and
    /// fills at least three quarters of a slot moves down without being
    /// rewritten, and the call returns [`Progress::Done`]. Otherwise each call merges
    /// until one output block seals ([`Progress::More`]); a full output
    /// ends at a key boundary and the next one begins in a fresh slot,
    /// with progress committed whenever the outputs so far cover a whole
    /// target table. The call that exhausts the merge commits the rest
    /// atomically and returns [`Progress::Done`]. With no full level, no
    /// region pressure and no open request, this does nothing and returns
    /// [`Progress::Done`]. Note `Done` is returned in
    /// every case, so `while db.compact_step(&mut scratch).await? ==
    /// Progress::More {}` drives exactly one job; loop on
    /// [`compaction_pending`](Db::compaction_pending) to drain every
    /// pending job.
    ///
    /// When no job fits its slot estimate, a *tight* job runs: it needs one
    /// free slot and never grows the region (ADR-0015). A job for an open
    /// [`request_compaction`](Db::request_compaction) runs after the jobs
    /// that fit for full levels and region pressure, and before their
    /// tight jobs.
    ///
    /// The merge itself can run without the `Db`: after a call that
    /// returned [`Progress::More`],
    /// [`Compaction::merge_detached`] runs merge quanta over any handle
    /// to the device, and the next `compact_step` picks up where they
    /// stopped. A host runs them outside the lock that guards its `Db`.
    ///
    /// It also runs on a handle whose [`open`](Db::open) returned
    /// [`Error::NeedsCompaction`], to make the room `open` needs.
    ///
    /// The scratch is reusable across jobs and droppable mid-job: output
    /// not yet committed is invisible, and its reserved slots are released
    /// when the next `compact_step` (with any scratch) abandons the stale
    /// job. One job runs at a time; a scratch whose job was abandoned
    /// (another scratch started one, or an archive, ingest or claim did)
    /// resets itself on its next step.
    ///
    /// The future may be dropped at a device wait (a timeout). The job's
    /// uncommitted output is then given up, and the next step selects
    /// afresh; a request keeps the job's tables due (ADR-0088). A timeout
    /// always shorter than one step therefore makes no progress.
    ///
    /// # Errors
    ///
    /// [`Error::RegionFull`] when a level wants a job but no job can free
    /// a slot, or a request has work but no slot is free (delete data or
    /// purge, archive, or grow the region);
    /// [`Error::TableTooLarge`] when a slot cannot hold the job's
    /// range-tombstone budget plus one key's versions; [`Error::CorruptBlock`] on a torn input table
    /// (compaction never silently drops entries); [`Error::Device`] on I/O
    /// failure. A failed step abandons the job: progress already committed
    /// stays, and the next step selects afresh.
    pub async fn compact_step<const CURSORS: usize>(
        &mut self,
        scratch: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> Result<Progress, Error<D::Error>> {
        self.compact_step_lane(Lane::First.index(), true, scratch)
            .await
    }

    /// [`compact_step`](Db::compact_step) for a `Db` that runs more than
    /// one compaction job at a time (ADR-0025): one bounded step of the
    /// job in `lane`, using that lane's `scratch`.
    ///
    /// Each [`Lane`] has a scratch of its own and at most one job. A
    /// call with an idle scratch selects a job for its lane as
    /// `compact_step` does, among the jobs that can run beside the
    /// other lane's:
    ///
    /// - the two jobs share no table, as source or as target;
    /// - they write to different levels (two jobs writing one level
    ///   could give it overlapping tables);
    /// - neither is a tight job nor serves a request: those run alone.
    ///
    /// When no such job exists the call does nothing and returns
    /// [`Progress::Done`]: the lane waits for the other to finish. A
    /// level's jobs are therefore still one at a time; what runs side by
    /// side is, say, level 0 draining into level 1 and a table of level
    /// 2 merging into level 3. Each job commits its own outputs, and the
    /// tree is consistent after every commit of either.
    ///
    /// A host drives each lane from the lock that guards its `Db` and
    /// runs each lane's merge quanta outside it
    /// ([`Compaction::merge_detached`]), on a thread per lane.
    ///
    /// Stepping the second lane changes two things, from that call until
    /// the next `compact_step` or `open`:
    ///
    /// - **Flush keeps a reserve for each lane.** A second job is
    ///   admitted only into slots the first leaves, and flush fills the
    ///   region down to the reserve, so with one job's reserve a second
    ///   job would find room only in a region that has slots to spare.
    ///   The reserve is doubled (four slots) while the region has seven
    ///   slots or more above its bottom level; in a fuller region it is
    ///   kept for one job more than is in flight. A region that is full
    ///   holds what it held: [`Error::RegionFull`] comes where it did.
    /// - **Under region pressure, level 0 goes first.** `compact_step`
    ///   pushes the deepest table above the bottom level down first.
    ///   With two lanes level 0 is merged first: its tables are a slot
    ///   each for one flush's data, so merging them frees the most slots
    ///   for the least rewriting, and it is the job that can go on
    ///   beside a long merge into the bottom level.
    ///
    /// Each job applies its own scratch's
    /// [`purge_before`](Compaction::purge_before). To give expired space
    /// back through two lanes, set the cutoff on every lane's scratch
    /// before [`request_compaction`](Db::request_compaction): a lane
    /// whose scratch keeps `purge_before = 0` moves expired values down a
    /// level instead of dropping them.
    ///
    /// Use `compact_step` or this, not both: `compact_step` is for one
    /// job at a time, and when it selects a job it abandons whatever
    /// any lane has in flight. A scratch belongs to the lane it started
    /// its job in; in another lane it is stale and resets itself.
    ///
    /// # Errors
    ///
    /// As [`compact_step`](Db::compact_step). [`Error::RegionFull`] is
    /// returned only when no job is in flight in the other lane.
    pub async fn compact_step_in<const CURSORS: usize>(
        &mut self,
        lane: Lane,
        scratch: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> Result<Progress, Error<D::Error>> {
        self.compact_step_lane(lane.index(), false, scratch).await
    }

    /// One step of the job in `lane`. `only` is `compact_step`'s rule:
    /// one job at a time, so selecting one abandons every lane's.
    async fn compact_step_lane<const CURSORS: usize>(
        &mut self,
        lane: usize,
        only: bool,
        scratch: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> Result<Progress, Error<D::Error>> {
        const {
            assert!(
                TABLES < CURSORS,
                "the Compaction needs more cursors than the Db has tables per level: \
                 an L0 job reads every L0 table plus the level below"
            );
        }
        if !self.awaits_room {
            self.ensure_open()?;
        }
        // A manifest a failed commit may have left names slots this step
        // may write: settle it first (ADR-0058).
        self.settle_manifest().await?;
        // The lanes the caller steps, for the reserve flush keeps.
        if only {
            self.lanes_driven = 1;
        } else {
            self.lanes_driven |= 1 << lane;
        }
        // A scratch whose job is no longer its lane's (another scratch
        // selected a job there, or the job was abandoned) must not touch
        // the device: its reservation is gone, or goes in this step (a
        // job a claim or an ingest disowned, ADR-0069).
        if scratch.state != State::Idle
            && (!self.jobs[lane].active || scratch.job_gen != self.jobs[lane].generation)
        {
            scratch.reset();
        }
        // The last step or detached quantum was dropped at a device wait:
        // the job ends, as when a step fails, but nothing says it would
        // fail again, so a request keeps its tables due. This step selects
        // afresh (ADR-0088).
        if scratch.state == State::InStep {
            self.abort_lane(lane);
            scratch.reset();
        }
        if scratch.state == State::Failed {
            // A detached merge quantum failed, and its caller has the
            // error. The job ends as it does when a step fails here.
            if scratch.manual {
                self.manual_skip_sources(scratch);
            }
            self.abort_lane(lane);
            scratch.reset();
            self.manual_settle();
            return Ok(Progress::Done);
        }
        let step = if scratch.state == State::Idle {
            // A job some other scratch left behind is abandoned: this
            // lane's, or, for `compact_step`, every lane's.
            if only {
                self.abort_job();
            } else {
                self.abort_lane(lane);
            }
            match self.compact_select(scratch, lane).await {
                Ok(Selected::Idle | Selected::Moved | Selected::Skipped) => Ok(Progress::Done),
                Ok(Selected::Merging) => self.compact_advance(scratch, lane).await,
                Err(e) => Err(e),
            }
        } else {
            self.compact_advance(scratch, lane).await
        };
        if step.is_err() {
            // A requested job that fails would fail again: the request
            // skips its tables, so it does not stall on them.
            if scratch.manual {
                self.manual_skip_sources(scratch);
            }
            self.abort_lane(lane);
            scratch.reset();
        }
        self.manual_settle();
        step
    }

    /// What the jobs in the lanes other than `lane` hold: the slots of
    /// the tables they read (inputs and foreign ones), the levels they write to (one bit each), the
    /// free slots they were admitted for and have not yet taken, and
    /// whether one of them must run alone.
    fn other_jobs(&self, lane: usize) -> (u64, u64, u64, bool) {
        let (mut inputs, mut targets, mut need, mut alone) = (0u64, 0u64, 0u64, false);
        for (i, job) in self.jobs.iter().enumerate() {
            if i != lane && job.active {
                inputs |= job.inputs | job.foreign;
                targets |= 1u64 << job.target;
                // The output slot it has reserved is already out of the
                // free slots.
                let reserved = u64::from(job.reserved != Job::NO_SLOT);
                need += u64::from(job.need).saturating_sub(reserved);
                alone |= job.alone;
            }
        }
        (inputs, targets, need, alone)
    }

    /// Whether table `t` is an input of a job whose inputs are `busy`.
    fn is_busy(&self, t: &TableRef<KEY_MAX>, busy: u64) -> bool {
        busy != 0
            && self
                .slot_of(t)
                .is_none_or(|slot| busy & (1u64 << slot) != 0)
    }

    /// One merge quantum of the active job, plus whatever it triggers: a
    /// full output is sealed, progress committed, and the next output
    /// opened; an exhausted merge is sealed and committed in full.
    async fn compact_advance<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        lane: usize,
    ) -> Result<Progress, Error<D::Error>> {
        // A detached quantum (`Compaction::merge_detached`) may have run
        // the merge up to an outcome only the `Db` can act on: take that
        // outcome, and do not merge again. The job is `InStep` until this
        // step returns, so one dropped at a device wait below is told from
        // one that finished.
        let outcome = match core::mem::replace(&mut c.state, State::InStep) {
            State::Split => MergeOutcome::Split,
            State::Exhausted => MergeOutcome::Exhausted,
            _ => c.merge_step(self.wal.device_mut(), &self.manifest).await?,
        };
        match outcome {
            MergeOutcome::More => {
                c.state = State::Merging;
                Ok(Progress::More)
            }
            MergeOutcome::Split => {
                let out = self.compact_seal_output(c, false, lane).await?;
                if !self.commit_ok(c, out.as_ref(), false) {
                    return self.compact_give_up(c, out.is_some(), lane);
                }
                self.compact_commit(c, out, false, lane).await?;
                if self.compact_open_output(c, lane).is_err() {
                    // No slot for the next output: the job ends here, with
                    // everything up to the last output committed. The next
                    // select merges on from the narrowed inputs.
                    self.jobs[lane] = Job::IDLE;
                    c.reset();
                    return Ok(Progress::Done);
                }
                c.state = State::Merging;
                Ok(Progress::More)
            }
            MergeOutcome::Exhausted => {
                let out = self.compact_seal_output(c, true, lane).await?;
                if !self.commit_ok(c, out.as_ref(), true) {
                    return self.compact_give_up(c, out.is_some(), lane);
                }
                self.compact_commit(c, out, true, lane).await?;
                Ok(Progress::Done)
            }
        }
    }

    /// Whether the job in `c` may commit `out` (ADR-0052). A tight job
    /// keeps the rule of ADR-0015: its committed outputs must not exceed
    /// its retired inputs, so it never grows the region. A regular job
    /// may grow it, as it must (its outputs land before its sources
    /// retire), but never into the last free slot: that is the slot a
    /// tight job needs, and a commit that took it left a region no
    /// compaction could shrink again, since flush keeps a reserve of two
    /// (issue #91). A regular job's commit that would take it lands only
    /// where the job has not grown the region.
    ///
    /// The admission estimates keep a regular job from getting here; this
    /// is the backstop for when they are wrong. A regular job's first
    /// commit never trips it alone: the job was admitted with two free
    /// slots or more, and its output holds one.
    ///
    /// The final commit retires every input; another commit retires each
    /// live input whose range ends at or below `out`'s last key (see
    /// `compact_commit`).
    fn commit_ok<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        out: Option<&TableRef<KEY_MAX>>,
        last_commit: bool,
    ) -> bool {
        let Some(out) = out else {
            // An empty output adds no table.
            return true;
        };
        let outputs = c.outputs.saturating_add(1);
        let retired = self.retired_after(c, Some(out), last_commit);
        let before = c.src_retired.count_ones() + u32::try_from(c.tgt_retired).unwrap_or(u32::MAX);
        let free_after = self
            .slots
            .free_slots()
            .saturating_add(retired.saturating_sub(before));
        model_commit_ok(c.tight, outputs, retired, free_after)
    }

    /// Inputs of the job in `c` retired once `out` commits: every input
    /// at the final commit; at another, each live input whose range ends
    /// at or below `out`'s last key (see `compact_commit`), plus those
    /// already retired.
    fn retired_after<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        out: Option<&TableRef<KEY_MAX>>,
        last_commit: bool,
    ) -> u32 {
        let all = c.n_src + c.n_tgt;
        let retired = if last_commit {
            all
        } else {
            let k = out.map_or(KeyBound::EMPTY, |t| t.last_key);
            let ends_by_k = |id: u32| {
                self.manifest
                    .find_table(id)
                    .is_some_and(|t| t.last_key.as_slice() <= k.as_slice())
            };
            let src = (0..c.n_src)
                .filter(|&i| c.src_retired & (1u8 << i) != 0 || ends_by_k(c.inputs[i].tref.id))
                .count();
            let tgt = c.tgt_retired
                + c.tgt[c.tgt_retired..c.n_tgt]
                    .iter()
                    .filter(|&&id| ends_by_k(id))
                    .count();
            src + tgt
        };
        u32::try_from(retired).unwrap_or(u32::MAX)
    }

    /// Ends a job whose next commit `commit_ok` refuses: the sealed
    /// output is dropped (its slot is released, nothing points at it) and
    /// what the job committed before stays. A manual job skips its
    /// sources, so the request moves on. Otherwise a tight job that
    /// committed nothing fails with [`Error::RegionFull`]: it cannot free
    /// a slot.
    fn compact_give_up<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        sealed: bool,
        lane: usize,
    ) -> Result<Progress, Error<D::Error>> {
        if sealed {
            self.slots.release(c.out_slot);
        }
        let progressed = c.outputs > 0;
        if c.manual {
            self.manual_skip_sources(c);
        }
        let manual = c.manual;
        // A regular job's first commit always keeps a slot free (it was
        // admitted with two or more, its output holds one), unless
        // another lane's job took one since: that job frees it again.
        let regular = !c.tight;
        self.jobs[lane] = Job::IDLE;
        c.reset();
        if manual || progressed || regular {
            Ok(Progress::Done)
        } else {
            Err(Error::RegionFull)
        }
    }

    /// Live snapshot watermarks, sorted descending. At most
    /// [`MAX_SNAPSHOTS`] items, so insertion sort is trivially bounded.
    const fn sorted_snapshot_watermarks(&self) -> ([u64; MAX_SNAPSHOTS], usize) {
        let mut n = 0usize;
        let mut sorted = [0u64; MAX_SNAPSHOTS];
        let mut j = 0usize;
        while j < self.n_snapshots {
            let s = self.snapshots[j];
            let mut i = n;
            while i > 0 && sorted[i - 1] < s {
                sorted[i] = sorted[i - 1];
                i -= 1;
            }
            sorted[i] = s;
            n += 1;
            j += 1;
        }
        (sorted, n)
    }

    /// Reports whether a compaction output at `tgt` covering
    /// `[first, last]` is bottommost: tombstones drop only when the output
    /// reaches the bottommost level holding the merged range, because
    /// nothing below can hide an older version of a dropped key.
    fn is_bottommost_output(
        &self,
        tgt: usize,
        first: KeyBound<KEY_MAX>,
        last: KeyBound<KEY_MAX>,
    ) -> bool {
        for lvl in tgt + 1..LEVELS {
            let Some(tables) = self.manifest.level(lvl) else {
                break;
            };
            for t in tables {
                if ranges_overlap(first, last, t.first_key, t.last_key) {
                    return false;
                }
            }
        }
        true
    }

    /// The wall the drop gates give every tombstone of the job in `c`
    /// (see `Compaction::job_drop_wall`).
    fn drop_wall<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> u64 {
        if self.wall_may_rise(c) {
            u64::MAX
        } else {
            self.live_inputs_wall(c)
        }
    }

    /// Whether the job in `c` reads every cursor, yet must look in an
    /// older foreign table before it drops a tombstone (see `outside_set`),
    /// which takes one. Such a job goes with a source fewer: in a shape
    /// with as few cursors as it may have, a full level-0 job would never
    /// drop a tombstone (ADR-0070). With two cursors in all, a job keeps
    /// both: one source at a time would merge no two small tables.
    fn lacks_a_spare_cursor<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        tgt: usize,
        first: KeyBound<KEY_MAX>,
        last: KeyBound<KEY_MAX>,
    ) -> bool {
        if CURSORS <= 2 || c.n_cursors() < CURSORS || !self.is_bottommost_output(tgt, first, last) {
            return false;
        }
        let node = c.inputs[0].tref.node_id;
        let job = (self.drop_wall(c), node);
        self.manifest.tables().iter().any(|t| {
            t.node_id != node
                && (t.is_mixed() || node == MIXED_NODE || (t.seal_wall, t.node_id) < job)
                && ranges_overlap(first, last, t.first_key, t.last_key)
        })
    }

    /// The tombstone-drop gates for the job in `c`: the minimum `min_seq`
    /// over same-node outside tables and the minimum `(seal_wall,
    /// node_id)` over foreign ones (see [`Compaction::outside_same_min`]).
    /// Tables at every level count — a re-ingested table at L0 can be
    /// older than tombstones below it. The per-table checks collapse to
    /// these minima exactly: same-node compares sequence numbers, foreign
    /// compares `(seal_wall, node_id)`, and a drop must clear every
    /// outside table, i.e. the minimum.
    ///
    /// Where a foreign table is older than the job's tombstones, the
    /// minimum alone would keep every tombstone of the job for a table
    /// that may hold none of their keys, forever if its node went quiet
    /// (issue #125). So the older ones are also listed for the merge to
    /// look in ([`ForeignTables`](crate::compact::ForeignTables),
    /// ADR-0070), and their slots are returned: no other job may retire
    /// one meanwhile.
    ///
    /// A mixed table may hold older versions of any node, the job's own
    /// too, so it is always looked in; and a job that writes mixed tables
    /// has tombstones of any node, so it looks in every table outside it
    /// (ADR-0092). When a job beside this one already holds one, it may
    /// go at any commit: then none is listed, and the tombstones stay.
    fn outside_set<const CURSORS: usize>(
        &self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        first: KeyBound<KEY_MAX>,
        last: KeyBound<KEY_MAX>,
        lane: usize,
    ) -> u64 {
        let held = (0..COMPACTION_LANES)
            .filter(|&i| i != lane && self.jobs[i].active)
            .fold(0u64, |held, i| held | self.jobs[i].inputs);
        let job = (c.job_drop_wall, c.job_node);
        let (mut n, mut slots, mut look) = (0usize, 0u64, true);
        let mut same_min = u64::MAX;
        let mut foreign_min = (u64::MAX, u32::MAX);
        // The memtable: same-node folds into `same_min`; a foreign one is
        // newer than any table, so no tombstone hides anything in it.
        if self.cfg.node_id == c.job_node || c.writes_mixed() {
            same_min = self.unflushed_from();
        }
        for t in self.manifest.tables() {
            let in_job = c.inputs[..c.n_src].iter().any(|i| i.tref.id == t.id)
                || c.tgt[..c.n_tgt].contains(&t.id);
            if !in_job && ranges_overlap(first, last, t.first_key, t.last_key) {
                if t.node_id == c.job_node && !t.is_mixed() {
                    same_min = same_min.min(t.min_seq);
                } else {
                    let any_node = t.is_mixed() || c.writes_mixed();
                    foreign_min = foreign_min.min(if any_node {
                        (0, 0)
                    } else {
                        (t.seal_wall, t.node_id)
                    });
                    if any_node || (t.seal_wall, t.node_id) < job {
                        let slot = self.slot_of(t).filter(|&s| held & (1u64 << s) == 0);
                        match (slot, c.tgt.get_mut(c.n_tgt + n)) {
                            (Some(slot), Some(id)) => {
                                *id = t.id;
                                n += 1;
                                slots |= 1u64 << slot;
                            }
                            _ => look = false,
                        }
                    }
                }
            }
        }
        c.outside_same_min = same_min;
        c.outside_foreign_min = foreign_min;
        // Only a bottommost job drops tombstones, so only it looks.
        if !look || !c.bottommost {
            (n, slots) = (0, 0);
        }
        c.n_foreign = n;
        slots
    }

    /// Whether table `t` fills less than three quarters of a slot: worth
    /// consolidating with a neighbour rather than moving down as is. The
    /// threshold trades rewriting for density: appends grow their newest
    /// table until it crosses it, so slots end up at least three quarters
    /// full, at the cost of rewriting that table once per L0 job.
    fn is_small(&self, t: &TableRef<KEY_MAX>) -> bool {
        u64::from(t.block_count).saturating_mul(4) < self.slots.slot_blocks().saturating_mul(3)
    }

    /// Data blocks a compaction output of keys up to `key_len` bytes is
    /// sure to hold before its index block ends it, under the snapshots
    /// live now: each one widens the margin `Compaction::should_split`
    /// keeps for a key's run of versions, which it budgets at `KEY_MAX`.
    const fn index_output_floor(&self, key_len: usize) -> u64 {
        let margin =
            Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::key_run_blocks(self.n_snapshots);
        sstable::index_output_floor::<BLOCK>(key_len, KEY_MAX, margin)
    }

    /// The longest key bound of `t`: the key length its job's index
    /// entries are estimated at. Keys inside the range may be longer;
    /// the estimate errs where keys vary, and the commit rule
    /// (`commit_ok`) holds wherever it does.
    fn key_len(t: &TableRef<KEY_MAX>) -> usize {
        t.first_key
            .as_slice()
            .len()
            .max(t.last_key.as_slice().len())
    }

    /// Whether the job's source, which overlaps nothing below, moves down
    /// whole instead of being rewritten. A regular job moves a table that
    /// is not small, from below level 0. A tight job moves its one table,
    /// small or not: rewritten, a table can need more than one output (an
    /// output keeps room in its index for a key's run of versions, which
    /// a flushed table, or one written under fewer snapshots, did not),
    /// and then the tight job could never retire it (ADR-0053, issue
    /// #98). At level 0 that table is its node's oldest (a tight pick
    /// takes only the oldest, and a request's due tables are older than
    /// any it did not count), so no older table of its node stays above
    /// it; reads rank other nodes' tables by version, not level.
    fn movable<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        src: usize,
        tight: bool,
    ) -> bool {
        if tight {
            c.n_src == 1
        } else {
            src > 0 && !self.is_small(&c.inputs[0].tref)
        }
    }

    /// The tables of `node` in a level, in key order. Below level 0 they
    /// are disjoint; other nodes' tables may sit among and over them
    /// (ADR-0067).
    fn of_node(
        tables: &[TableRef<KEY_MAX>],
        node: u32,
    ) -> impl Iterator<Item = &TableRef<KEY_MAX>> + Clone {
        tables.iter().filter(move |t| t.node_id == node)
    }

    /// The run `[a, b)` of `node`'s tables in a target level that overlap
    /// `[first, last]`, as positions among that node's tables
    /// ([`of_node`](Self::of_node)). They are disjoint and in key order,
    /// so the overlapping ones are contiguous, and widening the range to
    /// cover them cannot reach any further table of the node.
    fn overlap_run(
        tables: &[TableRef<KEY_MAX>],
        node: u32,
        first: KeyBound<KEY_MAX>,
        last: KeyBound<KEY_MAX>,
    ) -> (usize, usize) {
        let mine = Self::of_node(tables, node);
        let a = mine
            .clone()
            .take_while(|t| t.last_key.as_slice() < first.as_slice())
            .count();
        let b = a + mine
            .skip(a)
            .take_while(|t| ranges_overlap(first, last, t.first_key, t.last_key))
            .count();
        (a, b)
    }

    /// Whether another job holds a table of the run `[a, b)` of `node`'s
    /// tables (see [`overlap_run`](Self::overlap_run)).
    fn run_busy(
        &self,
        tables: &[TableRef<KEY_MAX>],
        node: u32,
        (a, b): (usize, usize),
        busy: u64,
    ) -> bool {
        Self::of_node(tables, node)
            .skip(a)
            .take(b - a)
            .any(|t| self.is_busy(t, busy))
    }

    /// Data an output table holds, in blocks: its slot minus bloom, index,
    /// and footer, minus the split margin (a key may need a block more);
    /// or fewer, where the output's one index block, naming one data
    /// block per entry of `18 + key_len` bytes, ends it first. At 512-byte
    /// blocks and 16-byte keys an index names 14 data blocks while a slot
    /// at `MIN_DEVICE_BLOCKS` holds 87: budgeted against the slot, a job
    /// that needed six slots was admitted with two and spent the reserve
    /// (ADR-0052, issue #91).
    fn output_capacity(&self, key_len: usize) -> u64 {
        self.slots
            .slot_blocks()
            .saturating_sub(5)
            .min(self.index_output_floor(key_len))
            .max(1)
    }

    /// Free slots a merge over sources holding `src_data` blocks of keys
    /// up to `key_len` bytes needs: the output it writes, plus room for
    /// the sources' data, which drains into committed outputs before the
    /// sources retire (targets retire as the merge passes them, freeing a
    /// slot per slot they fill).
    fn job_need(&self, src_data: u64, key_len: usize) -> u64 {
        1 + src_data.div_ceil(self.output_capacity(key_len))
    }

    /// Selects the next compaction job into `c`, or moves a table down
    /// outright. See [`compact_step`](Db::compact_step) for the policy.
    ///
    /// Three rounds, the first job found wins (rounds 1 and 3 end with
    /// the bottom level's nodes mixed, see [`mix_due`](Self::mix_due)):
    ///
    /// 1. The full levels, deepest first; then the levels region pressure
    ///    wants (see `full_level`). A merge is admitted only when the free
    ///    slots cover its need (`job_need`); an L0 job shrinks to its
    ///    oldest tables to fit.
    /// 2. The request (see [`request_compaction`](Db::request_compaction)).
    /// 3. Round 1's levels again, as tight jobs: one free slot is enough,
    ///    and the job never grows the region (see `tight_commit_ok`).
    ///
    /// # Errors
    ///
    /// [`Error::RegionFull`] when some level or the request wants a job
    /// but no job can start.
    async fn compact_select<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        lane: usize,
    ) -> Result<Selected, Error<D::Error>> {
        if LEVELS < 2 {
            return Ok(Selected::Idle);
        }
        // A job in another lane: this one must fit beside it (see
        // `try_select_group`), and when that job runs alone, nothing
        // does.
        let beside = (0..COMPACTION_LANES).any(|i| i != lane && self.jobs[i].active);
        if self.other_jobs(lane).3 {
            return Ok(Selected::Idle);
        }
        let pressure = self.under_pressure();
        let mix = self.mix_due();
        let mut wanted = mix;
        for tight in [false, true] {
            if tight {
                // Requests and tight jobs run alone: their slot
                // arithmetic assumes no other job takes or frees a slot.
                if beside {
                    break;
                }
                if let Some(sel) = self.manual_select(c, lane).await? {
                    return Ok(sel);
                }
                if !wanted || self.slots.free_slots() == 0 {
                    break;
                }
            }
            let pick = Pick {
                tight,
                manual: false,
            };
            // Full levels first, deepest first; then, under pressure, the
            // levels pressure wants: deepest first for a caller that
            // runs one job at a time, level 0 first for one that steps
            // two lanes (see `compact_step_in`).
            for pass in [false, true] {
                if pass && !pressure {
                    break;
                }
                let level0_first = pass && self.lanes_driven.count_ones() > 1;
                for i in 0..LEVELS - 1 {
                    let src = match (level0_first, i) {
                        (true, 0) => 0,
                        (true, _) => LEVELS - 1 - i,
                        (false, _) => LEVELS - 2 - i,
                    };
                    if !self.wants_job(src, pass) || (pass && self.wants_job(src, false)) {
                        continue;
                    }
                    wanted = true;
                    if let Some(sel) = self.try_select(c, src, pick, lane).await? {
                        return Ok(sel);
                    }
                }
            }
            // Then the bottom level's nodes, mixed: alone, as a request.
            if mix
                && !beside
                && let Some(sel) = self.mix_select(c, tight, lane).await?
            {
                return Ok(sel);
            }
        }
        // Beside another job, "nothing fits" is not a full region: the
        // lane waits for that job's tables and slots.
        if wanted && !beside {
            Err(Error::RegionFull)
        } else {
            Ok(Selected::Idle)
        }
    }

    /// Selects a job for the request at its current level: an
    /// admitted job first, then a tight one. When no job can take the due
    /// tables with a slot free, they are skipped.
    ///
    /// # Errors
    ///
    /// [`Error::RegionFull`] when no slot is free.
    async fn manual_select<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        lane: usize,
    ) -> Result<Option<Selected>, Error<D::Error>> {
        self.manual_settle();
        let Some(l) = self.manual_level.map(usize::from) else {
            return Ok(None);
        };
        let skipped = self.manual_skip;
        for tight in [false, true] {
            let pick = Pick {
                tight,
                manual: true,
            };
            if let Some(sel) = self.try_select(c, l, pick, lane).await? {
                return Ok(Some(sel));
            }
        }
        if self.slots.free_slots() == 0 {
            return Err(Error::RegionFull);
        }
        // With a free slot, no job here can take the due tables (another
        // lane's job holds what they need, say). Unless a job skipped some
        // already, skip them all, so the request always moves on.
        if self.manual_skip == skipped {
            for t in self.manifest.level(l).unwrap_or(&[]) {
                if self.is_due(t)
                    && let Some(slot) = self.slot_of(t)
                {
                    self.manual_skip |= 1u64 << slot;
                }
            }
        }
        Ok(Some(Selected::Skipped))
    }

    /// Skips the live sources of the job in `c` for the rest of the
    /// request.
    fn manual_skip_sources<const CURSORS: usize>(
        &mut self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) {
        for i in 0..c.n_src {
            if c.src_retired & (1u8 << i) == 0
                && let Some(slot) = self.slot_of(&c.inputs[i].tref)
            {
                self.manual_skip |= 1u64 << slot;
            }
        }
    }

    /// Selects a job draining level `src` into `c`, or moves a table down
    /// outright; `None` when no node group yields a job that fits the
    /// free slots.
    ///
    /// Jobs are pure-node: every input and target table shares one
    /// `node_id`, so table-level origin proxies stay sound (see
    /// [`crate::version`]). At L0 each node group is tried oldest-first;
    /// a deeper level tries its cheapest table's node. A job's targets
    /// are its node's tables that overlap its range; other nodes' tables
    /// there are left in place, over or under the job's outputs. Only one
    /// node's tables must stay disjoint within a level (ADR-0067): reads
    /// rank every covering table by version, so the overlap costs a read
    /// a table probe, and a node's tables keep merging however the nodes
    /// interleave (issue #102).
    async fn try_select<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        src: usize,
        pick: Pick,
        lane: usize,
    ) -> Result<Option<Selected>, Error<D::Error>> {
        // Distinct node_ids at the source level, oldest-first (the level
        // slice is oldest-first at L0, key-ordered below; either way the
        // order is deterministic). At most `MAX_SLOTS` of them.
        let mut nodes = [0u32; MAX_SLOTS];
        let mut n_nodes = 0usize;
        {
            let src_tables = self.manifest.level(src).unwrap_or(&[]);
            for t in src_tables {
                if (!pick.manual || self.is_due(t)) && !nodes[..n_nodes].contains(&t.node_id) {
                    nodes[n_nodes] = t.node_id;
                    n_nodes += 1;
                }
            }
        }
        for node in nodes.iter().take(n_nodes).copied() {
            if let Some(sel) = self.try_select_group(c, src, node, pick, lane).await? {
                return Ok(Some(sel));
            }
        }
        Ok(None)
    }

    /// Selects a job for one node group at level `src` (sources from
    /// `pick_sources`), or moves its table down outright. `None` when the
    /// group has no job: no source, nothing fits, or the job cannot run
    /// beside the one in another lane.
    ///
    /// Beside another job, a job must write to a different level and
    /// share no table with it. Two jobs writing one level could give it
    /// overlapping tables of one node: each merges the tables of that
    /// level its own range overlaps, and neither sees the other's
    /// outputs. Sharing no table is then enough for the rest: a job's
    /// targets are *all* its node's tables of its target level that its
    /// range overlaps, so a table of its node outside its inputs lies
    /// outside its range there, and whatever another job does with that
    /// table (moves it down, or merges it with the level below) happens
    /// beside the range, not in it. Another node's table may lie in the
    /// range; this job writes none, and looks for keys only in those it
    /// holds as `Job::foreign`, which no job beside it takes (ADR-0070). A table
    /// move counts as a job here, for the level it moves into.
    #[allow(clippy::too_many_lines)] // one admission, read top to bottom
    async fn try_select_group<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        src: usize,
        node: u32,
        pick: Pick,
        lane: usize,
    ) -> Result<Option<Selected>, Error<D::Error>> {
        let rewrite = src == LEVELS - 1;
        let tgt = if rewrite { src } else { src + 1 };
        let tight = pick.tight || rewrite;
        let (busy, busy_targets, held, _) = self.other_jobs(lane);
        if busy_targets & (1u64 << tgt) != 0 {
            c.reset();
            return Ok(None);
        }
        // Slots another job was admitted for are its own: each job then
        // has what it would have been admitted with alone.
        let free = u64::from(self.slots.free_slots()).saturating_sub(held);
        // A requested job is optional work: unless it is tight, it leaves
        // the reserve to the jobs flush waits for.
        let keep = if pick.manual {
            u64::from(Self::COMPACTION_RESERVE)
        } else {
            0
        };
        let budget = free.saturating_sub(keep);
        // Sources at most, for a job that may take several: lowered when a
        // job does not fit its slot, or needs a cursor of its own.
        let mut limit = usize::MAX;
        loop {
            let Some(src_data) = self.pick_sources(c, src, node, pick, (budget, limit), busy)
            else {
                c.reset();
                return Ok(None);
            };
            let tgt_tables = if rewrite {
                &[]
            } else {
                self.manifest.level(tgt).unwrap_or(&[])
            };
            let mut first = c.inputs[0].tref.first_key;
            let mut last = c.inputs[0].tref.last_key;
            for input in &c.inputs[1..c.n_src] {
                first = first.min(input.tref.first_key);
                last = last.max(input.tref.last_key);
            }
            // The targets are the node's own tables the range overlaps.
            // Other nodes' tables there stay where they are: a level may
            // hold them over the node's own (ADR-0067), and reads rank
            // every covering table by version, not by level.
            let (mut a, mut b) = Self::overlap_run(tgt_tables, node, first, last);
            // A target another job holds: `pick_sources` chose sources whose
            // targets are free where it could, so this group has no job now.
            if self.run_busy(tgt_tables, node, (a, b), busy) {
                c.reset();
                return Ok(None);
            }
            // Nothing below overlaps and the table is worth keeping whole:
            // re-parent it with one manifest edit, no data rewritten.
            if !rewrite && a == b && self.movable(c, src, pick.tight) {
                let tref = c.inputs[0].tref;
                c.reset();
                self.move_down(src, tref).await?;
                return Ok(Some(Selected::Moved));
            }
            // Admission: the budget must cover the estimate, or, for a tight
            // job, the free slots must hold its one output.
            let key_len = c.inputs[..c.n_src]
                .iter()
                .map(|i| Self::key_len(&i.tref))
                .chain(
                    Self::of_node(tgt_tables, node)
                        .skip(a)
                        .take(b - a)
                        .map(Self::key_len),
                )
                .max()
                .unwrap_or(KEY_MAX);
            if (tight && free == 0) || (!tight && self.job_need(src_data, key_len) > budget) {
                c.reset();
                return Ok(None);
            }
            // Consolidation: a small neighbour of the node just outside
            // either edge of the run joins the job, so small tables merge
            // into full ones instead of each holding a slot forever. The
            // neighbour is the node's next table in key order, so the
            // widened range swallows no other table of the node; other
            // nodes' tables it spans stay put (ADR-0067), and the job stays
            // pure-node.
            //
            // A neighbour below the run never joins a tight job. A tight
            // job can end after its first output: the next may find no
            // slot, or may not commit (it would retire nothing). A first
            // output that took only that neighbour would rewrite it
            // unchanged, retiring just it, for the next tight job to join
            // again, forever. Range tombstones filling the output's share
            // did that (ADR-0048); so does a neighbour "small" against its
            // slot that is in fact full, its one index block having ended
            // it (issue #90, ADR-0052). One above the run comes after the
            // job's own keys.
            let joins = |t: &TableRef<KEY_MAX>| self.is_small(t) && !self.is_busy(t, busy);
            if a > 0
                && !tight
                && Self::of_node(tgt_tables, node)
                    .nth(a - 1)
                    .is_some_and(joins)
            {
                a -= 1;
            }
            if Self::of_node(tgt_tables, node).nth(b).is_some_and(joins) {
                b += 1;
            }
            for (k, t) in Self::of_node(tgt_tables, node)
                .skip(a)
                .take(b - a)
                .enumerate()
            {
                c.tgt[k] = t.id;
                first = first.min(t.first_key);
                last = last.max(t.last_key);
            }
            c.n_tgt = b - a;
            if c.n_src > 1 && self.lacks_a_spare_cursor(c, tgt, first, last) {
                limit = c.n_src - 1;
                continue;
            }
            c.tight = tight;
            c.manual = pick.manual;
            let need = if tight {
                1
            } else {
                self.job_need(src_data, key_len)
            };
            match self.compact_start(c, tgt, first, last, (lane, need)).await {
                // An L0 job whose range-tombstone budget leaves its slot too
                // little room: merge only the oldest of those tables (ADR-0048,
                // issue #82). The newer ones stay above, newer than anything
                // the job writes below, and go in a later job.
                Err(Error::TableTooLarge) if src == 0 && c.n_src > 1 => {
                    limit = c.n_src - 1;
                }
                r => {
                    r?;
                    return Ok(Some(Selected::Merging));
                }
            }
        }
    }

    /// Puts the sources of a job for one node group at level `src` into
    /// `c` and returns their data blocks; `None` when there is no source.
    ///
    /// - L0: its oldest tables of the node, as many as `budget` free slots
    ///   allow and at most `limit`; only the oldest for a tight job.
    /// - The bottom level (a manual rewrite): the first due table in key
    ///   order, plus the small same-node tables on both sides of it, up
    ///   to `CURSORS` in all (a rewrite reads no target) and at most
    ///   `limit`.
    /// - Another level: the one table whose range overlaps the fewest
    ///   target tables (ties to the lowest key), the cheapest to push
    ///   down.
    ///
    /// A manual pick takes only due tables.
    fn pick_sources<const CURSORS: usize>(
        &self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        src: usize,
        node: u32,
        pick: Pick,
        (budget, limit): (u64, usize),
        busy: u64,
    ) -> Option<u64> {
        let src_tables = self.manifest.level(src).unwrap_or(&[]);
        let eligible =
            |t: &TableRef<KEY_MAX>| t.node_id == node && (!pick.manual || self.is_due(t));
        // Everything but the fixed tail: data and range-tombstone blocks.
        let data = |t: &TableRef<KEY_MAX>| {
            u64::from(t.block_count).saturating_sub(u64::from(t.bloom_blocks) + 2)
        };
        let push = |c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>, t| {
            c.inputs[c.n_src] = Input {
                level: src,
                tref: t,
            };
            c.n_src += 1;
        };
        c.reset();
        let mut src_data = 0u64;
        let mut key_len = 0usize;
        if src == 0 {
            // Level 0 drains oldest first: with one of the node's tables
            // in another job, a job here would take newer data down
            // past it.
            if src_tables
                .iter()
                .any(|t| eligible(t) && self.is_busy(t, busy))
            {
                return None;
            }
            for t in src_tables.iter().filter(|t| eligible(t)) {
                let d = src_data + data(t);
                let k = key_len.max(Self::key_len(t));
                if c.n_src > 0 && (pick.tight || c.n_src >= limit || self.job_need(d, k) > budget) {
                    break;
                }
                key_len = k;
                push(c, *t);
                src_data = d;
            }
        } else if src == LEVELS - 1 {
            // Positions among the node's tables: its small neighbours in
            // key order join, across other nodes' tables (ADR-0067).
            let mine = Self::of_node(src_tables, node);
            let due = mine.clone().position(eligible)?;
            let n = mine.clone().count();
            let joins = |i: usize| mine.clone().nth(i).is_some_and(|t| self.is_small(t));
            // A rewrite has no level below: every cursor reads a source
            // (issue #108; with two cursors, keeping one back for a
            // target would rewrite each table alone and never merge two).
            let most = CURSORS.min(limit);
            let (mut lo, mut hi) = (due, due + 1);
            while lo > 0 && hi - lo < most && joins(lo - 1) {
                lo -= 1;
            }
            while hi < n && hi - lo < most && joins(hi) {
                hi += 1;
            }
            for t in mine.skip(lo).take(hi - lo) {
                push(c, *t);
                src_data += data(t);
            }
        } else {
            let tgt_tables = self.manifest.level(src + 1).unwrap_or(&[]);
            let run = |t: &TableRef<KEY_MAX>| {
                Self::overlap_run(tgt_tables, node, t.first_key, t.last_key)
            };
            // Beside another job: only a table that job does not hold,
            // whose targets it does not hold either.
            let free = |t: &&TableRef<KEY_MAX>| {
                let (a, b) = run(t);
                !self.is_busy(t, busy) && !self.run_busy(tgt_tables, node, (a, b), busy)
            };
            let t = src_tables
                .iter()
                .filter(|t| eligible(t))
                .filter(free)
                .min_by_key(|t| {
                    let (a, b) = run(t);
                    b - a
                })?;
            push(c, *t);
            src_data = data(t);
        }
        (c.n_src > 0).then_some(src_data)
    }

    /// Moves table `tref` from level `src` to the level below with one
    /// manifest edit. No data is rewritten.
    async fn move_down(
        &mut self,
        src: usize,
        tref: TableRef<KEY_MAX>,
    ) -> Result<(), Error<D::Error>> {
        let mut edit = ManifestEdit::new();
        self.manifest
            .stage_remove::<D::Error>(&mut edit, src, tref.id)?;
        edit.add::<D::Error>(src + 1, tref)?;
        edit.raise_seq_high(self.next_seq);
        self.commit_manifest(&edit).await
    }

    /// Sets up the merge for the inputs `compact_select` chose: the
    /// tombstone-drop gates, the snapshot keep-set, the per-output budgets,
    /// the first output's slot, and the input cursors.
    async fn compact_start<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        tgt: usize,
        first: KeyBound<KEY_MAX>,
        last: KeyBound<KEY_MAX>,
        (lane, need): (usize, u64),
    ) -> Result<(), Error<D::Error>> {
        c.target_level = tgt;
        c.output_blocks = if self.cfg.compresses(tgt) {
            crate::compact::OutputBlocks::Compressed
        } else {
            crate::compact::OutputBlocks::Raw
        };
        // The first output's range tombstones are clipped to the job's
        // range: an input's range-tombstone section can reach below its
        // live lower bound (the part a past job already merged).
        c.out_lo = first;
        c.bottommost = self.is_bottommost_output(tgt, first, last);
        // Jobs are pure-node (see `try_select`): every input shares one
        // node, and the output inherits it; but for one that mixes nodes
        // (`mix_select`), which has set `job_node`. `job_drop_wall` is the
        // conservative wall for dropped pieces (see `RdelDrop`). The
        // drop gates come after: they are relative to the job's node.
        if !c.mixes() {
            c.job_node = if c.n_src > 0 {
                c.inputs[0].tref.node_id
            } else {
                0
            };
        }
        c.own_node = self.cfg.node_id;
        c.job_max_wall = self.live_inputs_wall(c);
        c.job_drop_wall = self.drop_wall(c);
        let foreign = self.outside_set(c, first, last, lane);
        // The version-retention set: snapshots live at select time pin this
        // job's keep-set. Watermarks are stored descending so the merge
        // can walk its thresholds (live view, then each snapshot) in
        // order. A snapshot taken mid-compaction always has a seq above
        // every version being merged, so the select-time set is exactly
        // the history that needs protection.
        let (sorted, n) = self.sorted_snapshot_watermarks();
        c.snapshots = sorted;
        c.n_snapshots = n;
        c.oldest_snapshot = self.oldest_snapshot_seq();
        // Every output counts its own share of the merged range-tombstone
        // section as it goes (ADR-0048). A dry run finds the overlap depth:
        // how many tombstones can reach into an output from outside it.
        let rdel = {
            let targets = TargetView {
                level: self.manifest.level(tgt).unwrap_or(&[]),
                ids: &c.tgt[..c.n_tgt],
                retired: 0,
            };
            // The last cursor's block is idle until the cursors are
            // positioned below: the dry run tracks open ends in it.
            count_rdel_merge(
                self.wal.device(),
                &c.inputs[..c.n_src],
                &targets,
                &mut c.raw,
                c.cursors[CURSORS - 1].block_mut(),
                c.bottommost,
                c.oldest_snapshot,
            )
            .await?
        };
        let rdel_entries = rdel.entries;
        // The data section gets what the output's range tombstones leave
        // of the slot: each output counts its share as the merge goes and
        // ends before it outgrows the slot (ADR-0048). An output must hold
        // at least one key's worst case beside the tombstones that reach
        // into it from either side, or no output could end.
        let margin = if c.writes_mixed() {
            Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::mixed_run_blocks(n)
        } else {
            Compaction::<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES>::key_run_blocks(n)
        };
        // An output's entry count is not known until it ends, so its
        // bloom filter is budgeted at full length.
        let bloom_budget = u64::from(sstable::BloomShape::full(BLOOM_BYTES, BLOCK).blocks);
        c.rdel_depth = if c.writes_mixed() { 0 } else { rdel.depth };
        c.slot_blocks = self.slots.slot_blocks();
        c.meta_blocks = bloom_budget + 2;
        let data_budget = c
            .slot_blocks
            .checked_sub(c.meta_blocks)
            .filter(|&d| d >= margin.saturating_add(c.share_blocks(0, 0)))
            .ok_or(Error::TableTooLarge)?;
        c.split_margin = margin;
        c.data_budget = data_budget;
        // Bloom probes sized for one output's expected share of the
        // entries.
        let (mut entries, mut data) = (0u64, 0u64);
        for t in c.inputs[..c.n_src].iter().map(|i| &i.tref).chain(
            self.manifest
                .level(tgt)
                .unwrap_or(&[])
                .iter()
                .filter(|t| c.tgt[..c.n_tgt].contains(&t.id)),
        ) {
            entries = entries.saturating_add(u64::from(t.entry_count));
            data = data.saturating_add(t.data_blocks().unwrap_or(0));
        }
        let per_output = entries.saturating_mul(data_budget) / data.max(1) + 1;
        c.bloom_k = sstable::TableWriter::<BLOCK, BLOOM_BYTES, KEY_MAX>::probes_for(
            per_output.min(entries.max(1)),
        );
        // The job is live from here: its first output slot is reserved,
        // and archiving any of its inputs aborts it.
        self.job_begin(c, tgt, lane, need, foreign);
        self.compact_open_output(c, lane)?;
        // Position one cursor per source, and the concatenating cursor on
        // the first target with entries.
        let device = self.wal.device();
        for i in 0..c.n_src {
            let tref = c.inputs[i].tref;
            init_cursor(device, &mut c.raw, &tref, &mut c.cursors[i]).await?;
        }
        let tgt_level = self.manifest.level(tgt).unwrap_or(&[]);
        c.open_next_target(device, tgt_level).await?;
        // Range tombstones every reader sees drop the versions they hide
        // (and, at the bottom, themselves): the merge tracks them as it
        // goes.
        c.start_cover(rdel_entries > 0);
        c.state = State::Merging;
        Ok(())
    }

    /// Makes the job in `c` its lane's: stamps a generation into both and
    /// records what other lanes must keep off (its input tables' slots
    /// and its target level, and the `foreign` tables' slots the merge
    /// looks in), and what it was admitted for.
    fn job_begin<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        tgt: usize,
        lane: usize,
        need: u64,
        foreign: u64,
    ) {
        self.job_gen = self.job_gen.wrapping_add(1);
        c.job_gen = self.job_gen;
        let mut inputs = 0u64;
        for i in 0..c.n_src {
            if let Some(slot) = self.slot_of(&c.inputs[i].tref) {
                inputs |= 1u64 << slot;
            }
        }
        for t in self.manifest.level(tgt).unwrap_or(&[]) {
            if c.tgt[..c.n_tgt].contains(&t.id)
                && let Some(slot) = self.slot_of(t)
            {
                inputs |= 1u64 << slot;
            }
        }
        self.jobs[lane] = Job {
            generation: self.job_gen,
            active: true,
            alone: c.tight || c.manual || c.mixes(),
            // A level index and a slot count: both under 64.
            target: u8::try_from(tgt).unwrap_or(u8::MAX),
            reserved: Job::NO_SLOT,
            need: u8::try_from(need).unwrap_or(u8::MAX),
            inputs,
            foreign,
        };
    }

    /// Reserves a slot for the next output and points a fresh writer at it.
    fn compact_open_output<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        lane: usize,
    ) -> Result<(), Error<D::Error>> {
        let slot = self.slots.reserve().ok_or(Error::RegionFull)?;
        // At most 64 slots.
        self.jobs[lane].reserved = u8::try_from(slot).unwrap_or(Job::NO_SLOT);
        c.out_slot = slot;
        c.out_base = self.slots.slot_base(slot);
        // The writer's block limit is the data budget: a merge that would
        // need more blocks fails with `TableTooLarge` instead of writing past
        // the slot.
        // In place: the writer carries the whole bloom filter.
        c.writer.restart(c.out_base, c.bloom_k);
        c.writer.set_block_limit(c.data_budget);
        c.open_share();
        Ok(())
    }

    /// `last`, lowered to the live inputs' last key where it is above it.
    fn clip_to_live_inputs<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        last: KeyBound<KEY_MAX>,
    ) -> KeyBound<KEY_MAX> {
        let cap = self.live_inputs_last(c);
        if last.as_slice() > cap.as_slice() {
            cap
        } else {
            last
        }
    }

    /// Seals the current output: its data section, then its share of the
    /// merged range-tombstone section, then bloom, index, and footer (the
    /// meta write flushes, so the blocks are durable before the commit
    /// makes them visible). Returns the output's ref, or `None` — with its
    /// slot released — when it ended up with neither entries nor range
    /// tombstones.
    ///
    /// Range tombstones are clipped to the output's key range: from the
    /// successor of the previous output's last key (the job's lower bound
    /// for the first output) to the successor of this one's (unbounded for
    /// the last output), so the outputs stay disjoint and every covered key
    /// is covered by exactly the output holding it. A non-final output's
    /// range therefore ends exactly at its last key.
    #[allow(clippy::too_many_lines)] // borrows the scratch field by field
    async fn compact_seal_output<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        last_output: bool,
        lane: usize,
    ) -> Result<Option<TableRef<KEY_MAX>>, Error<D::Error>> {
        let device = self.wal.device_mut();
        // The physical-read scratch is idle while the writer seals: it
        // stages the compressed stream (ADR-0050).
        let mut cs = match c.output_blocks {
            crate::compact::OutputBlocks::Compressed => Some(crate::compress::Compressor {
                scratch: &mut c.compress,
                out: &mut c.raw,
            }),
            crate::compact::OutputBlocks::Raw => None,
        };
        let data_blocks = c.writer.seal_data(&mut *device, cs.as_mut()).await?;
        // A non-final output ends after the key the merge split it at: its
        // last data key, or the start of the last tombstone group it holds.
        let hi = if last_output {
            None
        } else {
            c.split_after.successor()
        };
        let lo = c.out_lo;
        let rdel_base = c
            .out_base
            .checked_add(data_blocks)
            .ok_or(Error::TableTooLarge)?;
        let drop = RdelDrop::new(
            c.bottommost,
            c.oldest_snapshot,
            c.outside_same_min,
            &c.inexact,
            c.n_inexact,
        );
        let foreign_clear = c.foreign_clear();
        // The output's tombstones start below keys the merge has passed:
        // the foreign cursors seek anew.
        c.probed = [None; CURSORS];
        let n_cursors = c.n_cursors();
        // The rdel section stages in the writer's data buffer (idle until
        // `finish_meta`), in what the data left of the slot: the merge
        // ended the output while its share still fit (ADR-0048).
        let rdel_limit = c
            .slot_blocks
            .saturating_sub(data_blocks)
            .saturating_sub(c.meta_blocks);
        let mut rdel_out = sstable::RdelWriter::<BLOCK>::new(rdel_base, c.writer.spare_block())
            .with_block_limit(u32::try_from(rdel_limit).unwrap_or(u32::MAX));
        let mut rdel_stats = RdelStats::<KEY_MAX>::new();
        let mut foreign = ForeignTables {
            ids: &c.tgt[c.n_tgt..c.n_tgt + c.n_foreign],
            cursors: &mut c.cursors[n_cursors..],
            probed: &mut c.probed[n_cursors..],
        };
        {
            // Retired inputs lie behind this output's range (their blocks
            // may hold other tables now): only live ones can reach it.
            let targets = TargetView {
                level: self.manifest.level(c.target_level).unwrap_or(&[]),
                ids: &c.tgt[c.tgt_retired..c.n_tgt],
                retired: 0,
            };
            let mut merger = RdelMerger::<KEY_MAX>::new(
                &c.inputs[..c.n_src],
                c.src_retired,
                !targets.ids.is_empty(),
                c.bottommost,
                c.oldest_snapshot,
            );
            // A mixed table holds none: the merge applied them all.
            while c.job_node != MIXED_NODE
                && merger.next_merged(&*device, &mut c.raw, &targets).await?
            {
                if let Some(piece) = clip(merger.current_entry(), Some(&lo), hi.as_ref()) {
                    if drop.drops(piece.start, piece.end, piece.seq)
                        && (foreign_clear
                            || !foreign
                                .hold(
                                    &*device,
                                    &self.manifest,
                                    &mut c.raw,
                                    piece.start,
                                    Some(piece.end),
                                )
                                .await?)
                    {
                        continue;
                    }
                    rdel_out.push(&mut *device, piece).await?;
                    rdel_stats.observe::<D::Error>(&piece, rdel_base)?;
                }
            }
        }
        let rdel_blocks = rdel_out.finish(&mut *device).await?;
        if let Some(hi) = hi {
            c.out_lo = hi;
        }
        if c.writer.entry_count() == 0 && rdel_blocks == 0 {
            self.slots.release(c.out_slot);
            self.jobs[lane].reserved = Job::NO_SLOT;
            return Ok(None);
        }
        let done = c
            .writer
            .finish_meta(&mut *device, rdel_blocks, rdel_stats.min_seq)
            .await?;
        let total = u64::from(rdel_blocks)
            .checked_add(done.data_blocks)
            .and_then(|n| n.checked_add(u64::from(done.bloom_blocks)))
            .and_then(|n| n.checked_add(2))
            .ok_or(Error::TableTooLarge)?;
        // The final output's pieces cover no key above the live inputs'
        // last keys. A piece's exclusive end can be one key past them (the
        // successor of a split output's last key, which is the next
        // table's first key), so the bound is clipped to them.
        let rdel_last = match hi {
            None => self.clip_to_live_inputs(c, rdel_stats.last),
            Some(_) => rdel_stats.last,
        };
        let id = self.manifest.alloc_table_id::<D::Error>()?;
        Ok(Some(TableRef {
            id,
            first_block: c.out_base,
            block_count: u32::try_from(total).map_err(|_| Error::TableTooLarge)?,
            // `KeyBound::min/max` let `EMPTY` lose, so a missing section
            // never corrupts the bounds. A non-final output's pieces end
            // at the successor of its last key, so its last key bounds
            // them exactly; the final output keeps the piece end, clipped
            // to the inputs (`rdel_last`).
            first_key: done.first_key.min(rdel_stats.first),
            last_key: if hi.is_some() {
                c.split_after
            } else {
                done.last_key.max(rdel_last)
            },
            max_seq: done.max_seq.max(rdel_stats.max_seq),
            min_seq: done.min_seq,
            entry_count: u32::try_from(done.entry_count).map_err(|_| Error::TableTooLarge)?,
            rdel_blocks,
            bloom_blocks: u16::try_from(done.bloom_blocks).map_err(|_| Error::TableTooLarge)?,
            bloom_k: done.bloom_k,
            bloom_len: done.bloom_len,
            node_id: c.job_node,
            seal_wall: self.output_wall(c),
        }))
    }

    /// The job's live input tables as the manifest holds them now.
    fn live_inputs<'a, const CURSORS: usize>(
        &'a self,
        c: &'a Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> impl Iterator<Item = &'a TableRef<KEY_MAX>> {
        let sources = c.inputs[..c.n_src]
            .iter()
            .enumerate()
            .filter(|(i, _)| c.src_retired & (1u8 << i) == 0)
            .map(|(_, input)| input.tref.id);
        let targets = c.tgt[c.tgt_retired..c.n_tgt].iter().copied();
        sources
            .chain(targets)
            .filter_map(|id| self.manifest.find_table(id))
    }

    /// The largest `seal_wall` over the job's live inputs.
    fn live_inputs_wall<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> u64 {
        self.live_inputs(c).map(|t| t.seal_wall).max().unwrap_or(0)
    }

    /// The wall of the job's next output: the maximum `seal_wall` over
    /// every table whose versions reach it (inputs and overlapping
    /// targets), so it is grouping-independent and never below a
    /// contained version's wall. A stamp may have filled in an input's
    /// wall since the job last read it, so the live ones are read again.
    /// `job_max_wall` keeps those of the retired inputs: this ran before
    /// the commit that retired them.
    fn output_wall<const CURSORS: usize>(
        &self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> u64 {
        c.job_max_wall = c.job_max_wall.max(self.live_inputs_wall(c));
        c.job_max_wall
    }

    /// Whether a `stamp_table` still to come could raise the wall of one
    /// of the job's inputs: the input itself has no wall yet, or a table
    /// of its node that has none may share versions with it (see
    /// [`Manifest::stage_stamp`]). A table flushed after this shares
    /// none: its sequences are all newer.
    fn wall_may_rise<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> bool {
        self.live_inputs(c).any(|input| self.stamp_may_raise(input))
    }

    /// Whether a `stamp_table` still to come could raise the wall of
    /// `input` (see [`wall_may_rise`](Self::wall_may_rise)).
    fn stamp_may_raise(&self, input: &TableRef<KEY_MAX>) -> bool {
        self.manifest.tables().iter().any(|t| {
            t.seal_wall == 0
                && t.node_id == input.node_id
                && t.may_share_versions((input.min_seq, input.max_seq))
        })
    }

    /// The largest last key of the job's live inputs: no key the job
    /// merges lies above it.
    fn live_inputs_last<const CURSORS: usize>(
        &self,
        c: &Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
    ) -> KeyBound<KEY_MAX> {
        let mut last = KeyBound::EMPTY;
        for i in 0..c.n_src {
            if c.src_retired & (1u8 << i) == 0 {
                last = last.max(c.inputs[i].tref.last_key);
            }
        }
        for &id in &c.tgt[c.tgt_retired..c.n_tgt] {
            if let Some(t) = self.manifest.find_table(id) {
                last = last.max(t.last_key);
            }
        }
        last
    }

    /// Commits one output (if any) in one manifest write, settling every
    /// live input against the output's last key `k`: an input whose range
    /// ends at or below `k` retires, and one straddling `k` is narrowed to
    /// start just past it. Every key at or below `k` then reads from the
    /// committed outputs alone, so the target level stays disjoint and a
    /// tombstone the merge dropped can expose nothing. The final commit
    /// retires every remaining input and ends the job.
    ///
    /// Slots settle strictly after the visibility point: the output's
    /// reservation becomes a used slot, and retired inputs' slots are free.
    async fn compact_commit<const CURSORS: usize>(
        &mut self,
        c: &mut Compaction<BLOCK, KEY_MAX, VAL_MAX, BLOOM_BYTES, CURSORS>,
        out: Option<TableRef<KEY_MAX>>,
        last_commit: bool,
        lane: usize,
    ) -> Result<(), Error<D::Error>> {
        // The frontier: everything at or below `k` is in the outputs.
        let k = match out {
            Some(t) if !last_commit => t.last_key,
            _ => KeyBound::EMPTY,
        };
        let past_k = k.successor();
        let mut edit = ManifestEdit::new();
        let mut freed = 0u64;
        let mut retired_src = 0u8;
        let mut retired_tgt = c.tgt_retired;
        // Settles input `id` at `level`: retire it, or narrow it past `k`.
        // Returns whether it retired.
        let mut settle = |edit: &mut ManifestEdit<KEY_MAX>,
                          level: usize,
                          id: u32|
         -> Result<bool, Error<D::Error>> {
            let Some(t) = self.manifest.find_table(id).copied() else {
                return Err(Error::CorruptManifest);
            };
            let retire = last_commit || t.last_key.as_slice() <= k.as_slice();
            if retire {
                if let Some(slot) = self.slots.slot_of(t.first_block, u64::from(t.block_count)) {
                    freed |= 1u64 << slot;
                }
                self.manifest.stage_remove::<D::Error>(edit, level, id)?;
            } else if t.first_key.as_slice() <= k.as_slice()
                && let Some(first) = past_k
            {
                self.manifest
                    .stage_narrow::<D::Error>(edit, level, id, first)?;
            }
            Ok(retire)
        };
        for i in 0..c.n_src {
            if c.src_retired & (1u8 << i) == 0
                && settle(&mut edit, c.inputs[i].level, c.inputs[i].tref.id)?
            {
                retired_src |= 1u8 << i;
            }
        }
        for j in c.tgt_retired..c.n_tgt {
            // Targets are sorted and disjoint: the retired ones are a prefix.
            if settle(&mut edit, c.target_level, c.tgt[j])? {
                retired_tgt = j + 1;
            }
        }
        // Retire and narrow first, then insert the output: its first key
        // must sort against the inputs' raised bounds.
        if let Some(t) = out {
            edit.add::<D::Error>(c.target_level, t)?;
        }
        // Compaction may drop the tables holding the newest sequences
        // (bottommost tombstones): persist the counter so it never regresses.
        edit.raise_seq_high(self.next_seq);
        self.commit_manifest(&edit).await?;
        // Commit point passed: the edit is applied. Settle the slots and
        // drop the retired tables' cache entries (hygiene — ids never
        // repeat, so stale entries could never be read).
        if out.is_some() {
            self.slots.commit(c.out_slot);
            self.jobs[lane].reserved = Job::NO_SLOT;
            c.outputs = c.outputs.saturating_add(1);
        }
        for slot in 0..64u32 {
            if freed & (1u64 << slot) != 0 {
                self.slots.free(slot);
            }
        }
        for i in 0..c.n_src {
            if retired_src & (1u8 << i) != 0 {
                self.cache.invalidate_table(c.inputs[i].tref.id);
            }
        }
        for &id in &c.tgt[c.tgt_retired..retired_tgt] {
            self.cache.invalidate_table(id);
        }
        self.jobs[lane].inputs &= !freed;
        c.src_retired |= retired_src;
        c.tgt_retired = retired_tgt;
        if last_commit {
            self.jobs[lane] = Job::IDLE;
            c.reset();
        }
        Ok(())
    }
}
