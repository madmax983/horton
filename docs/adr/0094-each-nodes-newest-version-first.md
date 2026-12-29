# ADR-0094: A read takes each node's newest version first

Status: Accepted (2026-12-29)

Index: Reads find each node's newest version of a key by sequence, then compare those across nodes by `(seal_wall, node_id)`; the pairwise rule alone runs in a cycle when a node's older version has the later wall, and `get` and scans disagreed (issue #171)

## Context

Two versions of a key compare by sequence within a node, and by
`(seal_wall, node_id)` across nodes (`src/version.rs`). Reads kept a
running best over the tables. That needs a transitive rule, and this one
is not. Take a node 1 whose older version A has wall 100 and whose newer
one B has wall 50, and node 2's C with wall 70:

- B beats A (sequence), A beats C (wall), C beats B (wall).

The answer then depended on the order the tables were visited. `get`
walks them newest first and scans walk their cursors, so one store gave
two answers for one key, and replicas with the same tables could
disagree for good.

A node's older version gets the later wall when the primary's clock steps
back between two seals, or when a merge gives its output the job's
greatest wall. The archive sweep of issue #140 found it the second way.

## Decision

Only a node's newest version of a key counts: the highest sequence at or
below the view, range tombstones included. Of those, the greatest
`(seal_wall, node_id)` wins. `model::model_node_winner` is the rule.
`get`, detached reads, `Scan` and `RevScan` all follow it.

- **Tables of one node take the path they took.** Within a node the rule
  is the sequence alone, so a running best is exact. A `get` merges node
  by node only when tables of two nodes cover the key; a scan when the
  store holds tables of two nodes.
- **`archive_commit` reviews every version of a key that several nodes'
  tables cover**, not only tombstones and expiring values. A plain value
  can hold back its node's older version, which may outrank another
  node's tombstone.
- **The tombstone-drop rule stands** (ADR-0070). A tombstone drops only
  when its node has no older version outside the job and every foreign
  table holding the key is newer, so no node's newest version loses to
  the tombstone.

## Consequences

- A key that several nodes' tables cover costs a `get` one more table
  lookup, for the winner's value: the merge holds one spare value buffer,
  as before, and reads the value once the winner is known. A node whose
  greatest wall cannot win is skipped with no read.
- The winner of a key that two nodes wrote can differ from what an
  earlier release returned, where the walls ran against the sequences. No
  key with one writer changes. Format and API unchanged.
- A merge can still change such a winner, since its output takes the
  job's greatest wall (ADR-0067). All reads then agree on the new one.

## Alternatives

- **Compare walls first within a node too.** A total order, but a node's
  newest write would lose to its own older one after a merge or a clock
  step, and an unstamped flush would lose to every stamped table.
- **Refuse a stamp whose wall runs back.** Does not cover merges.
- **An origin for each entry** in the table format. It would also close
  the merge gap, at the cost of a format change and space in every entry.
- **Document it.** Two reads of one store would still disagree.

## References

- Issues #171, #140; ADR-0067, ADR-0070, ADR-0079
- `docs/tiered-sweeper.md` §7
- `src/db/read.rs` (`merge_nodes`), `src/scan.rs` (`node_cover`)
- `tests/node_winners.rs`, `tests/archive_sweep.rs`
