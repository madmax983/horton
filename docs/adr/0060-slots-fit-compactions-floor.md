# ADR-0060: A slot holds compaction's floor, not only a flush

Status: Accepted (2026-12-14)

## Context

`MIN_SLOT_BLOCKS` sized a table slot for one flush
(`sstable::max_flush_blocks`), and `MIN_DEVICE_BLOCKS` follows from it.
A compaction output has a fixed floor of its own, which `compact_start`
checks before a job begins (ADR-0048):

```text
slot − (bloom_full + 2) ≥ key_run_blocks(n_snapshots) + share_blocks(0, 0)
```

The bloom is budgeted at full length because an output's entry count is
not known until it ends; a flush sizes its bloom for the memtable's
capacity. `share_blocks(0, 0)` is at least one block as soon as any
input holds a range tombstone.

For shapes with a small memtable the flush bound is smaller than that
floor. The ESP32-S3 profile (4096/32/64, 16 entries, 64-byte bloom) has
a 5-block flush bound and a 6-block floor (1 + 2 + 2 + 1). At
`MIN_DEVICE_BLOCKS` (93) up to 110 blocks, the first L0 job that held a
range tombstone failed `TableTooLarge` on every step, ADR-0048's L0
fallback reached the oldest table (which held the tombstone) and failed
the same way, `flush` answered `NeedsCompaction`, and the store took no
more writes, across reopens (issue #107). One `delete_range` of 1-byte
keys was enough. Any shape whose flush bound came to 5 blocks at 4 KiB
was affected, such as 4096/24/48 with up to 24 memtable entries.

## Decision

**`MIN_SLOT_BLOCKS` is the larger of the flush bound and compaction's
floor**, `COMPACT_FLOOR_BLOCKS`:

```text
bloom_full + 2 + key_run_blocks(0) + 1
```

- `key_run_blocks(0)`: one key's worst case with no snapshot held,
  which is what a store that holds none needs. Snapshots widen the
  margin while they live (see Not done).
- `+ 1`: one block of range tombstones reaching into the output. One
  maximal tombstone always fits a block (`ASSERT_RDEL`).
- The layout formula does not change. A device at or above the new
  minimum gets exactly the slots it got before, so its image reopens
  as it was. A device between the old and the new minimum is refused at
  `open()` with `BadConfig`, never misread; such a store wedged on its
  first range tombstone anyway.

The ESP32-S3 profile's `MIN_DEVICE_BLOCKS` rises from 93 to the first
size with 6-block slots. The quick-start shape and every shape whose
flush bound already exceeds the floor keep their minimum.

## Not done

- **Moving a lone L0 table down without a rewrite when it overlaps
  nothing below.** It keeps the old minimum for issue #107's exact
  steps, but a later range tombstone over data already in L1 needs a
  real merge into a slot below the floor and wedges the same way.
- **A smaller floor for an output's first key.** The first key of an
  output seals no block in progress, so it needs one block less than
  `key_run_blocks`. Planning against that would let outputs end after
  every key and multiply them past the level's slots.
- **Covering deeper tombstone overlap in the floor.** An output whose
  incoming tombstones need more than one block is ADR-0048's case: the
  L0 fallback and per-output shares handle it, and
  `tests/shape_budgets.rs` sweeps it. ADR-0048 declined to raise the
  minimum for its whole-job bound; this floor is far smaller and
  fixed per shape.

- **Counting `MAX_SNAPSHOTS` in the floor.** A store holding its full
  snapshot quota needs `key_run_blocks(8)`, which for large values
  (`TestDb`: 256-byte keys, 1 KiB values) is 6 blocks instead of 2. It
  would raise the minimum of every large-value shape for a state that
  ends when the snapshots are released; that wedge is transient, not
  permanent, and stays as it was.

## Consequences

- `tests/l0_rdel_floor.rs` runs issue #107's repro on the profile at
  its minimum and the 24 sizes above it, on three more small-memtable
  shapes, and checks that one block below the minimum is refused.
- Partitions sized to the old ESP32-S3 minimum must grow by about
  18 blocks (72 KiB). The board smoke (256 sectors) is unaffected.

## References

- `SPEC.md` §7 (regions and `MIN_DEVICE_BLOCKS`).
- ADR-0048 (per-output tombstone shares and the floor check).
- Issue #107.
