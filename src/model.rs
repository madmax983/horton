//! Executable models of horton's two core invariants.
//!
//! The Verus toolchain is not installed on this host, so these models are
//! validated by property tests — here for the pure functions themselves,
//! and differentially against the implementation in `tests/scan.rs` —
//! rather than by machine-checked proofs. They are written as pure, total
//! functions over plain value types (no I/O, no allocation), so each one
//! lifts directly into a Verus `spec` function when the toolchain is
//! available.
//!
//! The two core invariants:
//!
//! 1. **Commit atomicity.** A crash at any point leaves exactly the
//!    pre-commit or the post-commit state, never a mix. Both flush and
//!    compaction publish new state through a single double-buffered
//!    manifest commit; [`model_manifest_recover`] is the recovery rule the
//!    crash injectors validate.
//! 2. **Sequence-ordered visibility.** A read observes, per key, the
//!    highest-sequence mutation at or below its snapshot watermark; a
//!    tombstone there hides the key. [`model_winner`] is the pure core of
//!    `get_at`'s and `Scan`'s per-key logic, [`model_scan_step`] the pure
//!    core of one scan step, [`model_keep_set`] the exact per-key keep-set
//!    the compaction merge emits, and [`model_may_drop_tombstone`] the rule
//!    that keeps compaction from breaking snapshot isolation.
//! 3. **Range deletes + TTL.** A range tombstone is a pseudo-version: it
//!    joins the per-key winner race at its own sequence number, and a
//!    winning value with `expire_at <= now` is suppressed to absent.
//!    [`model_visible_value`] is that rule, and
//!    [`model_ttl_emit_tombstone`] pins compaction's purge emission:
//!    an expired value becomes a tombstone at the same sequence number —
//!    never a silent drop (see its docs for why the drop is unsound).
//!    [`model_archive_reveals`] is the same concern for an archive: a
//!    table leaves only if no read, at any `now`, goes from missing to
//!    an older value.
//! 4. **Tight compaction never grows the region.** A job admitted with
//!    fewer free slots than its estimate commits an output only when its
//!    committed outputs do not exceed its retired inputs.
//!    [`model_tight_commit_ok`] is the rule and [`model_tight_job`] the
//!    slot accounting it keeps: after each commit, the free slots are at
//!    least their start value. As a result, the next output always has a
//!    slot.
//! 5. **One node's tables are disjoint within a level** (ADR-0067).
//!    Below level 0, the tables of one origin node never overlap and sit
//!    in key order; tables of different nodes may overlap.
//!    [`model_level_ok`] is the invariant and [`model_insert_position`]
//!    the placement rule that keeps a node's tables in order however the
//!    other nodes' tables lie.
//! 6. **A dropped tombstone hides nothing in another node's table**
//!    (ADR-0070). [`model_foreign_drop_ok`] is the rule: every foreign
//!    table that holds a covered key is newer than the tombstone.
//! 7. **One key has one winner across nodes** (ADR-0094). Each node's
//!    highest sequence first, then the greatest `(seal_wall, node_id)`
//!    among those. [`model_node_winner`] is the rule; it does not depend
//!    on the order the versions are visited in.

/// One key-version in the model: a mutation's sequence number and whether
/// it was a deletion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    /// Sequence number assigned to the mutation.
    pub seq: u64,
    /// True for a deletion marker.
    pub tombstone: bool,
}

/// Maximum snapshots the keep-set model accepts (mirrors the `Db` bound).
pub const MODEL_MAX_SNAPSHOTS: usize = 8;

/// Models the compaction per-key keep-set: which of a key's versions survive
/// the merge.
///
/// `versions` is the key's full version chain in newest-first order (the
/// implementation guarantees this: every table's version runs are
/// newest-first, and each merge cursor sits at its run start).
///
/// Threshold 0 is the live view (`u64::MAX`); the rest are the live
/// snapshot watermarks. Each threshold is served by the first version at or
/// below it — the newest visible version — and a version is kept exactly
/// when it serves at least one threshold. Older versions are dead to every
/// reader and are not emitted.
///
/// When `bottommost` is true and the newest version is a tombstone older
/// than every live snapshot, the whole key drops (see
/// [`model_may_drop_tombstone`]): the keep-set would be just the tombstone,
/// and deletion is observationally identical to absence there.
///
/// Returns the kept indices in ascending order and how many are valid.
/// Panics are impossible: at most one version per threshold is kept.
#[must_use]
pub fn model_keep_set(
    versions: &[Version],
    snapshots: &[u64],
    bottommost: bool,
    oldest_snapshot: u64,
) -> ([usize; MODEL_MAX_SNAPSHOTS + 1], usize) {
    let mut kept = [0usize; MODEL_MAX_SNAPSHOTS + 1];
    // Bottommost tombstone drop.
    if bottommost
        && let Some(newest) = versions.first()
        && newest.tombstone
        && model_may_drop_tombstone(newest.seq, true, oldest_snapshot)
    {
        return (kept, 0);
    }
    let mut n_kept = 0usize;
    let nsnap = snapshots.len().min(MODEL_MAX_SNAPSHOTS);
    let mut ti = 0usize;
    while ti <= nsnap {
        let th = if ti == 0 { u64::MAX } else { snapshots[ti - 1] };
        // The first version (newest-first) at or below the threshold.
        let mut vi = 0usize;
        while vi < versions.len() {
            if versions[vi].seq <= th {
                if !kept[..n_kept].contains(&vi) {
                    kept[n_kept] = vi;
                    n_kept += 1;
                }
                break;
            }
            vi += 1;
        }
        ti += 1;
    }
    // Canonical ascending order. (The walk already produces it: thresholds
    // descend, so a later threshold's first-visible version is never
    // newer than an earlier one's.)
    let mut i = 1usize;
    while i < n_kept {
        let mut j = i;
        while j > 0 && kept[j - 1] > kept[j] {
            kept.swap(j - 1, j);
            j -= 1;
        }
        i += 1;
    }
    (kept, n_kept)
}

/// Models winner selection for one key: among versions with
/// `seq <= max_seq`, the highest sequence number wins. Returns the winning
/// version's index, or `None` when nothing is visible at `max_seq`.
///
/// A tombstone winner hides the key: the caller maps "winner is a
/// tombstone" to "key absent", exactly like `get_at` and `Scan` do.
#[must_use]
pub fn model_winner(versions: &[Version], max_seq: u64) -> Option<usize> {
    let mut best: Option<usize> = None;
    for (i, v) in versions.iter().enumerate() {
        if v.seq > max_seq {
            continue;
        }
        let better = best.is_none_or(|b| v.seq > versions[b].seq);
        if better {
            best = Some(i);
        }
    }
    best
}

/// Models snapshot visibility: a mutation is visible at a snapshot iff it
/// was sequenced at or before the watermark.
#[must_use]
pub const fn model_visible(mutation_seq: u64, snapshot: u64) -> bool {
    mutation_seq <= snapshot
}

/// Models the bottommost tombstone-drop rule: a tombstone with sequence
/// `tomb_seq` may be dropped by a bottommost compaction only when every
/// live snapshot is strictly newer than it.
///
/// `oldest_snapshot` is
/// `u64::MAX` when no snapshot is live (then every tombstone may drop, as
/// before snapshots existed).
#[must_use]
pub const fn model_may_drop_tombstone(
    tomb_seq: u64,
    bottommost: bool,
    oldest_snapshot: u64,
) -> bool {
    bottommost && tomb_seq < oldest_snapshot
}

/// One version of a key in a store that holds several nodes' tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeVersion {
    /// The node that wrote it.
    pub node: u32,
    /// The seal wall of the table that holds it.
    pub wall: u64,
    /// The node's sequence number for it.
    pub seq: u64,
}

/// Models the winner among one key's visible versions from several nodes.
///
/// The rule of ADR-0094: of each node only the version with the highest sequence
/// counts, and of those the greatest `(wall, node)` wins. Point and range
/// tombstones are versions like any other. Sequence 0 is reserved and
/// never wins. Returns the winner's index.
///
/// Properties (see the tests): the winner does not depend on the order of
/// `versions`; with one node it is the highest sequence; and where no
/// node's walls run against its sequences, it is the version that beats
/// every other under `version::version_gt`.
#[must_use]
pub fn model_node_winner(versions: &[NodeVersion]) -> Option<usize> {
    let mut best: Option<usize> = None;
    for (i, v) in versions.iter().enumerate() {
        let newest_of_node =
            v.seq != 0 && versions.iter().all(|u| u.node != v.node || u.seq <= v.seq);
        if newest_of_node
            && best.is_none_or(|b| {
                let b = versions[b];
                (v.wall, v.node) > (b.wall, b.node)
            })
        {
            best = Some(i);
        }
    }
    best
}

/// Another node's table, as one tombstone of a compaction job sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForeignTable {
    /// The table's origin, `(seal_wall, node_id)`.
    pub origin: (u64, u32),
    /// Whether it holds an entry for a key the tombstone covers.
    pub holds: bool,
}

/// Models the cross-node half of the tombstone-drop rule (ADR-0070).
///
/// A tombstone of origin `tomb`, `(seal_wall, node_id)`, may drop only if
/// no older table of another node holds a key it covers.
///
/// Property (see the tests): where this holds, the winner among the
/// foreign versions and the tombstone, read as present or absent, is the
/// same without the tombstone.
#[must_use]
pub fn model_foreign_drop_ok(tomb: (u64, u32), foreign: &[ForeignTable]) -> bool {
    foreign.iter().all(|t| !t.holds || tomb < t.origin)
}

/// One source head in the scan model. Key bytes are modeled as a rank: the
/// model only needs their total order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// Key rank (models the total order on key bytes).
    pub key: u64,
    /// The head entry's sequence number.
    pub seq: u64,
    /// Whether the head entry is a tombstone.
    pub tombstone: bool,
}

/// Models one scan step: the winning head's index, or `None` when every
/// source is exhausted.
///
/// The winner sits on the minimum visible key with
/// the highest sequence number. Heads with `seq > max_seq` are filtered
/// first — the model's analogue of cursor parking in `Scan`.
#[must_use]
pub fn model_scan_step(heads: &[Option<Head>], max_seq: u64) -> Option<usize> {
    // Minimum visible key.
    let mut min_key: Option<u64> = None;
    for h in heads.iter().flatten() {
        if h.seq > max_seq {
            continue;
        }
        if min_key.is_none_or(|m| h.key < m) {
            min_key = Some(h.key);
        }
    }
    let min_key = min_key?;
    // Highest seq on the minimum key.
    let mut winner: Option<usize> = None;
    let mut winner_seq = 0u64;
    for (i, h) in heads.iter().enumerate() {
        let Some(h) = h else { continue };
        if h.seq > max_seq || h.key != min_key {
            continue;
        }
        if winner.is_none() || h.seq > winner_seq {
            winner = Some(i);
            winner_seq = h.seq;
        }
    }
    winner
}

/// State of one manifest slot in the model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotState {
    /// Slot holds a complete, CRC-valid manifest with this sequence.
    Valid(u64),
    /// Slot is blank or torn (failed CRC).
    Invalid,
}

/// Models double-buffered manifest recovery: the valid slot with the
/// highest sequence wins.
///
/// Two valid slots never disagree about "which is newer": sequences are
/// monotonic and each commit advances exactly one slot, so the max is
/// always the last committed state.
#[must_use]
pub const fn model_manifest_recover(a: SlotState, b: SlotState) -> Option<u64> {
    match (a, b) {
        (SlotState::Valid(sa), SlotState::Valid(sb)) => {
            // `u64::max` is not const on stable; the comparison is.
            Some(if sa >= sb { sa } else { sb })
        }
        (SlotState::Valid(sa), SlotState::Invalid) => Some(sa),
        (SlotState::Invalid, SlotState::Valid(sb)) => Some(sb),
        (SlotState::Invalid, SlotState::Invalid) => None,
    }
}

/// One key-version in the range/TTL model: a point mutation plus its
/// expiry (0 = none).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionTtl {
    /// Sequence number assigned to the mutation.
    pub seq: u64,
    /// True for a deletion marker.
    pub tombstone: bool,
    /// Absolute expiry tick; 0 means the value never expires.
    pub expire_at: u64,
}

/// Models winner selection for one key under range deletes and TTL.
///
/// The candidate set is the key's point versions plus one pseudo-version
/// per range tombstone covering the key (`covering_rdels`, already
/// restricted to tombstones whose range contains the key; sequences above
/// `max_seq` are filtered here). Among candidates with `seq <= max_seq`,
/// the highest sequence number wins. A tombstone winner — point or range —
/// hides the key. A value winner with `expire_at != 0 && expire_at <= now`
/// is suppressed: the read observes absence, exactly like `get_at` and the
/// scans behave.
///
/// Returns `true` iff the key reads as a live value.
#[must_use]
pub fn model_visible_value(
    versions: &[VersionTtl],
    covering_rdels: &[u64],
    max_seq: u64,
    now: u64,
) -> bool {
    // (winning seq, point-version index or None for a range tombstone).
    let mut win: Option<(u64, Option<usize>)> = None;
    for (i, v) in versions.iter().enumerate() {
        if v.seq <= max_seq && win.is_none_or(|(s, _)| v.seq > s) {
            win = Some((v.seq, Some(i)));
        }
    }
    for &q in covering_rdels {
        if q <= max_seq && win.is_none_or(|(s, _)| q > s) {
            win = Some((q, None));
        }
    }
    match win {
        Some((_, Some(i))) => {
            let v = versions[i];
            !v.tombstone && (v.expire_at == 0 || v.expire_at > now)
        }
        // Range-tombstone winner, or nothing visible: absent.
        _ => false,
    }
}

/// Models compaction's TTL purge emission rule.
///
/// A value version with `expire_at != 0 && expire_at <= purge_before` is
/// emitted as a point tombstone **at the same sequence number** — never
/// dropped, even when it is not the key's newest version.
///
/// Why the drop is unsound: take versions `v2@10` (expired) and `v1@5`
/// (live), purge cutoff reached. A snapshot read at `max_seq = 7` sees
/// `v1@5` and returns it — correct. But a read at `max_seq = 12` must see
/// absence: the newest visible version is the expired `v2`. Drop `v2` and
/// the `max_seq = 12` read falls through to `v1@5` and returns a value the
/// pre-compaction database hid. The expired version is load-bearing for
/// every view in `[v2.seq, next_newer.seq)`; converting it to a tombstone
/// preserves each of those views exactly, and the ordinary tombstone
/// keep/drop rules then apply.
#[must_use]
pub const fn model_ttl_emit_tombstone(expire_at: u64, purge_before: u64) -> bool {
    expire_at != 0 && expire_at <= purge_before
}

/// Models the archive review's rule for one key in one view (ADR-0079):
/// whether removing a table can turn a missing key into a present one.
///
/// `before` and `after` are the key's visible value with the table and
/// without it, given as the value's `expire_at` (0 = never expires);
/// `None` when the key is absent or deleted. The rule needs no clock: it
/// is `true` iff *some* `now` reads the key as missing before and as a
/// value after. For two values that takes an older one that outlives the
/// newer: from the newer's expiry on, the older one would show through.
///
/// The archive review calls this function, so the model is the code.
#[must_use]
pub const fn model_archive_reveals(before: Option<u64>, after: Option<u64>) -> bool {
    match (before, after) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(newer), Some(older)) => newer != 0 && (older == 0 || older > newer),
    }
}

/// Models the commit rule of a tight compaction job (ADR-0015).
///
/// `outputs` and `retired` count the job's committed outputs and retired
/// input tables, this commit included. The commit is allowed only when
/// `outputs <= retired`: the job then uses no more slots than it frees.
#[must_use]
pub const fn model_tight_commit_ok(outputs: u32, retired: u32) -> bool {
    outputs <= retired
}

/// Models the commit rule every compaction job keeps (ADR-0052).
///
/// `outputs` and `retired` count the job's committed outputs and retired
/// input tables, this commit included; `free_after` is the free slots
/// once it lands. A tight job keeps [`model_tight_commit_ok`]. A regular
/// job may grow the region, but a commit that would leave no slot free,
/// the one a tight job needs to start, lands only where it keeps
/// [`model_tight_commit_ok`] too.
#[must_use]
pub const fn model_commit_ok(tight: bool, outputs: u32, retired: u32, free_after: u32) -> bool {
    model_tight_commit_ok(outputs, retired) || (!tight && free_after >= 1)
}

/// Models the slot accounting of one regular compaction job under
/// [`model_commit_ok`], like [`model_tight_job`] does for a tight one.
///
/// Property (see the tests): with `free >= 1`, no output ever finds the
/// region without a free slot, and the job ends with a slot free. With
/// `free >= 2`, a regular job's admission, its first commit always lands.
#[must_use]
pub fn model_job(free: u32, retires: &[u32]) -> TightJob {
    let mut free_now = free;
    let mut freed = 0u32;
    let mut commits = 0usize;
    let mut min_free_at_open = free;
    for &r in retires {
        min_free_at_open = min_free_at_open.min(free_now);
        if free_now == 0 {
            break;
        }
        let outputs = u32::try_from(commits).map_or(u32::MAX, |n| n.saturating_add(1));
        // The output holds a slot; the commit frees its retired inputs'.
        let after = free_now - 1 + r;
        if !model_commit_ok(false, outputs, freed.saturating_add(r), after) {
            break;
        }
        freed = freed.saturating_add(r);
        free_now = after;
        commits += 1;
    }
    TightJob {
        free: free_now,
        commits,
        min_free_at_open,
    }
}

/// Result of [`model_tight_job`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TightJob {
    /// Free slots when the job stops.
    pub free: u32,
    /// Commits applied before the job stopped.
    pub commits: usize,
    /// Lowest free count seen just before an output slot is taken.
    pub min_free_at_open: u32,
}

/// Models the slot accounting of one tight compaction job.
///
/// The job starts with `free` free slots. Each item of `retires` is one
/// output: the job takes a free slot for it, then commits it, and that
/// commit retires the given number of input tables (their slots become
/// free). A commit that [`model_tight_commit_ok`] refuses is abandoned:
/// its slot is given back and the job stops. The job also stops when no
/// slot is free for the next output.
///
/// Property (see the tests): with `free >= 1`, no output ever finds the
/// region without a free slot, and the job ends with at least `free` free
/// slots.
#[must_use]
pub fn model_tight_job(free: u32, retires: &[u32]) -> TightJob {
    let mut free_now = free;
    let mut freed = 0u32;
    let mut commits = 0usize;
    let mut min_free_at_open = free;
    for &r in retires {
        min_free_at_open = min_free_at_open.min(free_now);
        if free_now == 0 {
            break;
        }
        // The output takes a slot; its commit is checked with it counted.
        let outputs = u32::try_from(commits).map_or(u32::MAX, |n| n.saturating_add(1));
        if !model_tight_commit_ok(outputs, freed.saturating_add(r)) {
            break;
        }
        freed = freed.saturating_add(r);
        free_now = free_now - 1 + r;
        commits += 1;
    }
    TightJob {
        free: free_now,
        commits,
        min_free_at_open,
    }
}

/// One table of a level in the per-node model: its origin node and its
/// inclusive key bounds `[first, last]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelTable<'a> {
    /// Origin node.
    pub node: u32,
    /// Smallest key.
    pub first: &'a [u8],
    /// Largest key (inclusive).
    pub last: &'a [u8],
}

/// The per-node level invariant (ADR-0067).
///
/// For every pair of tables of one node, in level order, the earlier
/// ends below the later's start: disjoint and in key order at once.
/// Tables of different nodes are unconstrained.
#[must_use]
pub fn model_level_ok(level: &[LevelTable<'_>]) -> bool {
    level.iter().enumerate().all(|(i, t)| {
        level[i + 1..]
            .iter()
            .filter(|u| u.node == t.node)
            .all(|u| t.last < u.first)
    })
}

/// The placement rule for a table `new` joining a deeper level.
///
/// The model of `manifest::insert_position`: before the first table
/// that does not start below `new`, searched only after the last table
/// of `new`'s node that starts below it and up to the first one that
/// does not.
///
/// Property (see the tests): when `model_level_ok(level)` holds and
/// `new` is disjoint from its node's tables there, the level with `new`
/// at this position still satisfies [`model_level_ok`]; and in a level
/// sorted by first key it is the first-key position.
#[must_use]
pub fn model_insert_position(level: &[LevelTable<'_>], new: LevelTable<'_>) -> usize {
    let mut lo = 0;
    let mut hi = level.len();
    for (i, t) in level.iter().enumerate() {
        if t.node == new.node {
            if t.first < new.first {
                lo = i + 1;
            } else {
                hi = i;
                break;
            }
        }
    }
    (lo..hi)
        .find(|&i| level[i].first >= new.first)
        .unwrap_or(hi)
}

#[cfg(test)]
mod tests {
    extern crate std;
    use super::*;
    use std::vec;
    use std::vec::Vec;

    #[test]
    fn winner_is_highest_visible_seq() {
        let vs = [
            Version {
                seq: 1,
                tombstone: false,
            },
            Version {
                seq: 5,
                tombstone: false,
            },
            Version {
                seq: 3,
                tombstone: false,
            },
        ];
        assert_eq!(model_winner(&vs, u64::MAX), Some(1));
        // A watermark between versions hides the newer ones.
        assert_eq!(model_winner(&vs, 3), Some(2));
        assert_eq!(model_winner(&vs, 1), Some(0));
        assert_eq!(model_winner(&vs, 0), None);
        assert_eq!(model_winner(&[], u64::MAX), None);
    }

    #[test]
    fn winner_tombstone_hides_key() {
        let vs = [
            Version {
                seq: 1,
                tombstone: false,
            },
            Version {
                seq: 2,
                tombstone: true,
            },
        ];
        // The winner is the tombstone: the caller maps this to "absent".
        assert_eq!(
            model_winner(&vs, u64::MAX).map(|i| vs[i].tombstone),
            Some(true)
        );
        // Before the tombstone, the value is visible.
        assert_eq!(model_winner(&vs, 1).map(|i| vs[i].tombstone), Some(false));
    }

    #[test]
    fn visibility_is_seq_order() {
        assert!(model_visible(7, 7));
        assert!(model_visible(6, 7));
        assert!(!model_visible(8, 7));
    }

    #[test]
    fn tombstone_drop_needs_predating_snapshot() {
        // A snapshot at or below the tombstone's seq blocks the drop.
        assert!(!model_may_drop_tombstone(7, true, 7));
        assert!(!model_may_drop_tombstone(7, true, 6));
        // A strictly newer oldest-snapshot allows it.
        assert!(model_may_drop_tombstone(7, true, 8));
        // No live snapshots: the pre-v0.5 behavior.
        assert!(model_may_drop_tombstone(7, true, u64::MAX));
        // Not bottommost: never drops, snapshots or not.
        assert!(!model_may_drop_tombstone(7, false, u64::MAX));
    }

    /// Exhaustive over up to three foreign tables around the tombstone:
    /// the rule allows a drop only where no read can tell.
    #[test]
    fn foreign_drop_is_allowed_only_where_no_read_changes() {
        // The value a read sees: the newest foreign holder's, unless the
        // tombstone is newer than it.
        fn read(tomb: Option<(u64, u32)>, foreign: &[ForeignTable]) -> Option<(u64, u32)> {
            let newest = foreign.iter().filter(|t| t.holds).map(|t| t.origin).max()?;
            tomb.is_none_or(|t| t < newest).then_some(newest)
        }
        let tomb = (5, 5);
        let origins = [(4, 9), (5, 4), (5, 6), (6, 1)];
        let mut tables = Vec::new();
        for origin in origins {
            for holds in [false, true] {
                tables.push(ForeignTable { origin, holds });
            }
        }
        assert!(model_foreign_drop_ok(tomb, &[]));
        for &a in &tables {
            for &b in &tables {
                for &c in &tables {
                    let f = [a, b, c];
                    if model_foreign_drop_ok(tomb, &f) {
                        assert_eq!(read(Some(tomb), &f), read(None, &f), "{f:?}");
                    } else {
                        // Something older holds the key: a newer holder may
                        // cover for it, but only until that one is gone.
                        let older: Vec<_> = f.iter().copied().filter(|t| t.origin < tomb).collect();
                        assert_ne!(read(Some(tomb), &older), read(None, &older), "{f:?}");
                    }
                }
            }
        }
    }

    /// Exhaustive over three versions with distinct sequences, two nodes
    /// and three walls, in every order.
    #[test]
    fn node_winner_is_independent_of_order() {
        let beats = |a: NodeVersion, b: NodeVersion| {
            let v = |x: NodeVersion| crate::version::Version::table(x.node, x.wall, x.seq);
            crate::version::version_gt(v(a), v(b))
        };
        let origins = [(1, 5), (1, 7), (1, 9), (2, 5), (2, 7), (2, 9)];
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let mut cycles = 0;
        for a in origins {
            for b in origins {
                for c in origins {
                    let v = [(a, 1), (b, 2), (c, 3)].map(|((node, wall), seq)| NodeVersion {
                        node,
                        wall,
                        seq,
                    });
                    let winner = v[model_node_winner(&v).unwrap()];
                    for o in orders {
                        let w = o.map(|i| v[i]);
                        assert_eq!(w[model_node_winner(&w).unwrap()], winner, "{v:?}");
                    }
                    // The pairwise rule has a greatest version unless it
                    // runs in a cycle, and this is it unless that version
                    // is not its node's newest.
                    let top = v
                        .iter()
                        .find(|x| v.iter().all(|y| x == &y || beats(**x, *y)));
                    match top {
                        Some(top) => assert_eq!(*top, winner, "{v:?}"),
                        None => cycles += 1,
                    }
                }
            }
        }
        assert!(cycles > 0, "the case the rule exists for");
        let reserved = [NodeVersion {
            node: 1,
            wall: 9,
            seq: 0,
        }];
        assert_eq!(model_node_winner(&reserved), None);
        assert_eq!(model_node_winner(&[]), None);
    }

    /// Dropping a tombstone that both halves of the drop rule clear (no
    /// older version of its own node is left, and every version of
    /// another node is newer) leaves the winner's answer as it was.
    #[test]
    fn a_droppable_tombstone_is_never_missed() {
        let tomb = NodeVersion {
            node: 1,
            wall: 7,
            seq: 2,
        };
        for origins in [[(2, 9), (2, 8)], [(2, 8), (3, 7)], [(3, 9), (2, 7)]] {
            for seqs in [[1, 3], [3, 1]] {
                let f = [0, 1].map(|i| NodeVersion {
                    node: origins[i].0,
                    wall: origins[i].1,
                    seq: seqs[i],
                });
                let without = model_node_winner(&f).map(|i| f[i]);
                let with = [tomb, f[0], f[1]];
                assert_eq!(model_node_winner(&with).map(|i| with[i]), without);
            }
        }
    }

    #[test]
    fn scan_step_picks_min_key_max_seq() {
        let heads = [
            Some(Head {
                key: 2,
                seq: 9,
                tombstone: false,
            }),
            Some(Head {
                key: 1,
                seq: 3,
                tombstone: false,
            }),
            Some(Head {
                key: 1,
                seq: 5,
                tombstone: true,
            }),
            None,
        ];
        // Minimum key is 1; highest seq there is the tombstone at index 2.
        assert_eq!(model_scan_step(&heads, u64::MAX), Some(2));
        // A watermark hiding seq 5 falls back to seq 3.
        assert_eq!(model_scan_step(&heads, 4), Some(1));
        // Everything exhausted / invisible.
        assert_eq!(model_scan_step(&[None, None], u64::MAX), None);
        assert_eq!(model_scan_step(&heads, 0), None);
    }

    #[test]
    fn manifest_recovery_picks_newest_valid() {
        use SlotState::{Invalid, Valid};
        assert_eq!(model_manifest_recover(Valid(3), Valid(5)), Some(5));
        assert_eq!(model_manifest_recover(Valid(5), Valid(3)), Some(5));
        assert_eq!(model_manifest_recover(Valid(3), Invalid), Some(3));
        assert_eq!(model_manifest_recover(Invalid, Valid(4)), Some(4));
        assert_eq!(model_manifest_recover(Invalid, Invalid), None);
    }

    /// Builds the exact version chain described by `seq_flags` (newest
    /// first). Returns the fixed backing array plus the real length so
    /// callers slice off the zero-filled tail: phantom `seq: 0` entries
    /// must never reach the model.
    fn versions(seq_flags: &[(u64, bool)]) -> ([Version; 5], usize) {
        let mut vs = [Version {
            seq: 0,
            tombstone: false,
        }; 5];
        for (i, (seq, tombstone)) in seq_flags.iter().enumerate() {
            vs[i] = Version {
                seq: *seq,
                tombstone: *tombstone,
            };
        }
        (vs, seq_flags.len())
    }

    /// The keep-set always covers every threshold: each snapshot's (and the
    /// live view's) visible version survives the merge.
    #[test]
    fn keep_set_covers_every_threshold() {
        // Newest-first: seqs 9, 7, 5, 3, 1.
        let (vs, nv) = versions(&[(9, false), (7, false), (5, false), (3, false), (1, false)]);
        let vs = &vs[..nv];
        let snaps = [8, 6, 2];
        let (kept, n) = model_keep_set(vs, &snaps, true, 2);
        let kept = &kept[..n];
        // Live view keeps 9 (idx 0); snap 8 keeps 7 (idx 1); snap 6 keeps
        // 5 (idx 2); snap 2 keeps 1 (idx 4). Version 3 (idx 3) serves no
        // threshold and is dropped.
        assert_eq!(kept, &[0, 1, 2, 4]);
        // Every threshold's model_winner is in the keep-set.
        for th in [u64::MAX, 8, 6, 2] {
            let w = model_winner(vs, th).unwrap();
            assert!(kept.contains(&w), "threshold {th} not covered");
        }
    }

    #[test]
    fn keep_set_without_snapshots_keeps_only_newest() {
        let (vs, nv) = versions(&[(5, false), (3, true), (1, false)]);
        let vs = &vs[..nv];
        let (kept, n) = model_keep_set(vs, &[], true, u64::MAX);
        assert_eq!(&kept[..n], &[0]);
    }

    #[test]
    fn keep_set_shares_versions_across_thresholds() {
        // One version can serve several thresholds: seq 5 is visible at
        // the live view and at snapshots 9 and 6.
        let (vs, nv) = versions(&[(5, false), (2, false)]);
        let vs = &vs[..nv];
        let (kept, n) = model_keep_set(vs, &[9, 6], false, 6);
        assert_eq!(&kept[..n], &[0]);
    }

    #[test]
    fn keep_set_drop_needs_bottommost_predating_tombstone() {
        let (vs, nv) = versions(&[(4, true), (2, false)]);
        let vs = &vs[..nv];
        // Tombstone predates every snapshot: the whole key drops.
        let (_, n) = model_keep_set(vs, &[9, 7], true, 7);
        assert_eq!(n, 0);
        // A snapshot at the tombstone's seq blocks the drop: the tombstone
        // is that snapshot's visible version, so it is kept.
        let (kept, n) = model_keep_set(vs, &[9, 4], true, 4);
        assert_eq!(&kept[..n], &[0]);
        // Not bottommost: the tombstone always survives (deeper levels may
        // hide older versions behind it).
        let (kept, n) = model_keep_set(vs, &[9, 7], false, 7);
        assert_eq!(&kept[..n], &[0]);
        // No live snapshots: oldest is u64::MAX, the tombstone drops.
        let (_, n) = model_keep_set(vs, &[], true, u64::MAX);
        assert_eq!(n, 0);
    }

    #[test]
    fn keep_set_never_exceeds_threshold_count() {
        // More versions than thresholds: at most 1 + n_snapshots survive.
        let (vs, nv) = versions(&[(10, false), (9, false), (8, false), (7, false), (6, false)]);
        let vs = &vs[..nv];
        let (kept, n) = model_keep_set(vs, &[9, 5], true, 5);
        assert!(n <= 3);
        // Snap 5 covers nothing (oldest version is seq 6); snap 9 keeps
        // idx 1 and the live view keeps idx 0.
        assert_eq!(&kept[..n], &[0, 1]);
    }

    #[test]
    fn keep_set_empty_key_stays_empty() {
        let (kept, n) = model_keep_set(&[], &[5], true, 5);
        assert_eq!(n, 0);
        assert_eq!(kept, [0usize; MODEL_MAX_SNAPSHOTS + 1]);
    }

    #[test]
    fn visible_value_range_tombstone_wins() {
        let vs = [VersionTtl {
            seq: 5,
            tombstone: false,
            expire_at: 0,
        }];
        // Covering tombstone at seq 7 shadows the value; at max_seq 6 the
        // value is still visible; above it the key is absent.
        assert!(model_visible_value(&vs, &[7], 6, 0));
        assert!(!model_visible_value(&vs, &[7], 7, 0));
        assert!(!model_visible_value(&vs, &[7], u64::MAX, 0));
        // Tombstone above max_seq is invisible.
        assert!(model_visible_value(&vs, &[9], 8, 0));
    }

    #[test]
    fn visible_value_newer_point_beats_range_tombstone() {
        let vs = [
            VersionTtl {
                seq: 9,
                tombstone: false,
                expire_at: 0,
            },
            VersionTtl {
                seq: 5,
                tombstone: false,
                expire_at: 0,
            },
        ];
        assert!(model_visible_value(&vs, &[7], u64::MAX, 0));
        // Point tombstone winner hides the key even with no range tomb.
        let vs2 = [
            VersionTtl {
                seq: 9,
                tombstone: true,
                expire_at: 0,
            },
            VersionTtl {
                seq: 5,
                tombstone: false,
                expire_at: 0,
            },
        ];
        assert!(!model_visible_value(&vs2, &[], u64::MAX, 0));
    }

    #[test]
    fn visible_value_ttl_suppression() {
        let vs = [VersionTtl {
            seq: 5,
            tombstone: false,
            expire_at: 100,
        }];
        assert!(model_visible_value(&vs, &[], u64::MAX, 99));
        assert!(model_visible_value(&vs, &[], u64::MAX, 0));
        assert!(!model_visible_value(&vs, &[], u64::MAX, 100));
        assert!(!model_visible_value(&vs, &[], u64::MAX, 1000));
        // No expiry: never suppressed.
        let vs2 = [VersionTtl {
            seq: 5,
            tombstone: false,
            expire_at: 0,
        }];
        assert!(model_visible_value(&vs2, &[], u64::MAX, u64::MAX));
        // TTL applies to the winner only: an expired older version under a
        // live newer one is irrelevant.
        let vs3 = [
            VersionTtl {
                seq: 9,
                tombstone: false,
                expire_at: 0,
            },
            VersionTtl {
                seq: 5,
                tombstone: false,
                expire_at: 100,
            },
        ];
        assert!(model_visible_value(&vs3, &[], u64::MAX, 1000));
    }

    #[test]
    fn ttl_emit_tombstone_rule() {
        assert!(model_ttl_emit_tombstone(100, 100));
        assert!(model_ttl_emit_tombstone(50, 100));
        assert!(!model_ttl_emit_tombstone(101, 100));
        assert!(!model_ttl_emit_tombstone(0, u64::MAX));
        assert!(!model_ttl_emit_tombstone(100, 0));
    }

    /// The clock-free rule against its definition, over every pair of
    /// states with expiries up to 5 and every `now` past them.
    #[test]
    fn archive_reveals_iff_some_now_goes_from_missing_to_present() {
        let states = || core::iter::once(None).chain((0..=5u64).map(Some));
        let live = |v: Option<u64>, now: u64| v.is_some_and(|e| e == 0 || e > now);
        for before in states() {
            for after in states() {
                let want = (0..=6).any(|now| !live(before, now) && live(after, now));
                assert_eq!(
                    model_archive_reveals(before, after),
                    want,
                    "before {before:?}, after {after:?}"
                );
            }
        }
        assert!(model_archive_reveals(Some(u64::MAX), Some(0)));
        assert!(!model_archive_reveals(Some(u64::MAX), Some(u64::MAX)));
    }

    #[test]
    fn tight_commit_rule() {
        assert!(model_tight_commit_ok(1, 1));
        assert!(model_tight_commit_ok(0, 3));
        assert!(!model_tight_commit_ok(2, 1));
    }

    /// Every sequence of up to 5 outputs, each retiring 0..=3 inputs, from
    /// 1..=3 free slots: no output finds the region full, and the job
    /// never ends with fewer free slots than it started with.
    #[test]
    fn tight_job_never_grows_the_region() {
        for free in 1..=3u32 {
            for len in 0..=5u32 {
                for code in 0..4u32.pow(len) {
                    let mut retires = [0u32; 5];
                    let mut c = code;
                    for r in retires.iter_mut().take(len as usize) {
                        *r = c % 4;
                        c /= 4;
                    }
                    let job = model_tight_job(free, &retires[..len as usize]);
                    assert!(job.min_free_at_open >= 1, "{free} {retires:?}");
                    assert!(job.free >= free, "{free} {retires:?}");
                    assert!(job.commits <= len as usize);
                }
            }
        }
    }

    #[test]
    fn tight_job_stops_at_the_first_refused_commit() {
        // The second output retires nothing: 2 outputs > 1 retired.
        let job = model_tight_job(1, &[1, 0, 5]);
        assert_eq!(job.commits, 1);
        assert_eq!(job.free, 1);
        // A first output that retires nothing is refused: no change.
        assert_eq!(model_tight_job(2, &[0]).free, 2);
        assert_eq!(model_tight_job(2, &[0]).commits, 0);
    }

    /// Every sequence of up to 5 outputs, each retiring 0..=3 inputs, from
    /// 1..=4 free slots, under a regular job's commit rule: no output
    /// finds the region full, the job ends with a slot free, and from two
    /// free slots its first commit lands (issue #91's wedge, a job that
    /// took the last slot, cannot happen).
    #[test]
    fn a_job_always_leaves_a_slot_free() {
        for free in 1..=4u32 {
            for len in 0..=5u32 {
                for code in 0..4u32.pow(len) {
                    let mut retires = [0u32; 5];
                    let mut c = code;
                    for r in retires.iter_mut().take(len as usize) {
                        *r = c % 4;
                        c /= 4;
                    }
                    let retires = &retires[..len as usize];
                    let job = model_job(free, retires);
                    assert!(job.min_free_at_open >= 1, "{free} {retires:?}");
                    assert!(job.free >= 1, "{free} {retires:?}");
                    if free >= 2 && len > 0 {
                        assert!(job.commits >= 1, "{free} {retires:?}");
                    }
                    // A commit is refused only where it would take the
                    // last slot and grow the region.
                    if job.commits < retires.len() {
                        let outputs = u32::try_from(job.commits).unwrap() + 1;
                        let freed: u32 = retires[..=job.commits].iter().sum();
                        let after = job.free - 1 + retires[job.commits];
                        assert_eq!(after, 0, "{free} {retires:?}");
                        assert!(outputs > freed, "{free} {retires:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn commit_rule() {
        // A regular job: a slot stays free, so the commit lands, growth
        // or not.
        assert!(model_commit_ok(false, 3, 0, 1));
        // The last slot, but the region did not grow.
        assert!(model_commit_ok(false, 2, 2, 0));
        // The last slot, and the region grew: issue #91.
        assert!(!model_commit_ok(false, 2, 1, 0));
        // A tight job never grows the region, a slot free or not.
        assert!(!model_commit_ok(true, 2, 1, 5));
        assert!(model_commit_ok(true, 1, 1, 0));
    }

    /// A tiny LCG for the level properties (no dependencies, even here).
    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    /// One random step on a level of one-byte-keyed tables: insert a
    /// table of some node, disjoint from that node's tables, at
    /// [`model_insert_position`]; narrow a table (raise its first key);
    /// or remove one. Returns the level, as owned bounds.
    fn random_level(seed: u64, steps: usize, nodes: u64) -> Vec<(u32, Vec<u8>, Vec<u8>)> {
        let mut st = seed;
        let mut level: Vec<(u32, Vec<u8>, Vec<u8>)> = Vec::new();
        for _ in 0..steps {
            let view: Vec<LevelTable<'_>> = level
                .iter()
                .map(|(n, f, l)| LevelTable {
                    node: *n,
                    first: f,
                    last: l,
                })
                .collect();
            assert!(model_level_ok(&view), "{level:?}");
            match lcg(&mut st) % 4 {
                0 if !level.is_empty() => {
                    let i = usize::try_from(lcg(&mut st)).unwrap() % level.len();
                    let (_, f, l) = &mut level[i];
                    if f[0] < l[0] {
                        f[0] += 1;
                    }
                }
                1 if !level.is_empty() => {
                    let i = usize::try_from(lcg(&mut st)).unwrap() % level.len();
                    level.remove(i);
                }
                _ => {
                    let node = u32::try_from(lcg(&mut st) % nodes).unwrap();
                    let a = u8::try_from(lcg(&mut st) % 200).unwrap();
                    let b = a + u8::try_from(lcg(&mut st) % 20).unwrap();
                    let clash = level
                        .iter()
                        .any(|(n, f, l)| *n == node && f[0] <= b && a <= l[0]);
                    if clash {
                        continue;
                    }
                    let new = LevelTable {
                        node,
                        first: &[a],
                        last: &[b],
                    };
                    let at = model_insert_position(&view, new);
                    // The implementation agrees with the model.
                    let refs: Vec<crate::manifest::TableRef<1>> = level
                        .iter()
                        .map(|(n, f, l)| crate::manifest::TableRef {
                            node_id: *n,
                            first_key: crate::manifest::KeyBound::from_slice(f).unwrap(),
                            last_key: crate::manifest::KeyBound::from_slice(l).unwrap(),
                            ..crate::manifest::TableRef::EMPTY
                        })
                        .collect();
                    let new_ref = crate::manifest::TableRef {
                        node_id: node,
                        first_key: crate::manifest::KeyBound::from_slice(&[a]).unwrap(),
                        last_key: crate::manifest::KeyBound::from_slice(&[b]).unwrap(),
                        ..crate::manifest::TableRef::EMPTY
                    };
                    assert_eq!(
                        crate::manifest::insert_position(refs.iter().copied(), &new_ref),
                        at,
                        "{level:?} + {node} [{a}, {b}]"
                    );
                    // In a level sorted by first key, the rule is the
                    // first-key position.
                    if view.windows(2).all(|w| w[0].first <= w[1].first) {
                        assert_eq!(at, view.partition_point(|t| t.first < new.first));
                    }
                    level.insert(at, (node, vec![a], vec![b]));
                }
            }
        }
        level
    }

    #[test]
    fn per_node_levels_stay_ordered() {
        for seed in 0..400u64 {
            for nodes in [1u64, 2, 3, 5] {
                let level = random_level(seed, 120, nodes);
                let view: Vec<LevelTable<'_>> = level
                    .iter()
                    .map(|(n, f, l)| LevelTable {
                        node: *n,
                        first: f,
                        last: l,
                    })
                    .collect();
                assert!(model_level_ok(&view), "seed {seed} nodes {nodes}");
            }
        }
    }

    #[test]
    fn level_ok_rejects_one_nodes_overlap_and_disorder() {
        let t = |node, first: &'static [u8], last: &'static [u8]| LevelTable { node, first, last };
        // Other nodes may overlap and interleave.
        assert!(model_level_ok(&[
            t(1, b"a", b"m"),
            t(2, b"c", b"d"),
            t(1, b"n", b"z")
        ]));
        // One node's tables may not overlap...
        assert!(!model_level_ok(&[t(1, b"a", b"m"), t(1, b"m", b"z")]));
        // ...nor sit out of key order.
        assert!(!model_level_ok(&[
            t(1, b"n", b"z"),
            t(2, b"a", b"b"),
            t(1, b"a", b"m")
        ]));
    }

    /// The case that needs the per-node search: a narrowing left the
    /// level out of first-key order, and a plain first-key search would
    /// put the new table before an older one of its node.
    #[test]
    fn insert_position_survives_a_narrowed_level() {
        let t = |node, first: &'static [u8], last: &'static [u8]| LevelTable { node, first, last };
        let level = [t(2, b"e", b"f"), t(1, b"c", b"d")];
        let new = t(1, b"x", b"y");
        let at = model_insert_position(&level, new);
        assert_eq!(at, 2);
        let mut with = level.to_vec();
        with.insert(at, new);
        assert!(model_level_ok(&with));
    }
}
