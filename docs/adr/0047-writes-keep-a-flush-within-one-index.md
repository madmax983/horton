# ADR-0047: Writes keep a memtable's flush within one index block

Status: Accepted (v0.21, 2026-12-05)

## Context

A table has one index block, with an entry of `18 + first key` bytes per
data block (SPEC §4.4). A flush writes the whole memtable as one table.
`ASSERT_INDEX` only checks that the index holds one key's run of versions,
and `MIN_SLOT_BLOCKS` sizes a slot for a full memtable's *blocks*, not
its *index*. Nothing tied the memtable to the index.

So a memtable of near-maximal entries could need more data blocks than
one index block names. Its flush failed with `TableTooLarge` on every
retry and reopen (the WAL replays the same memtable), and the store took
no more writes (issue #81). Issue #81 drove 512/24/64 to a wedge at 49
puts and 4096/100/28 with 1,024 entries at 953. The README quick-start
shape, 512/16/64 with every knob at its default, wedges too: 64
full-length TTL puts are 101 bytes each, four to a block, so 16 data
blocks against an index block that names 14.

## Decision

Every write path admits an entry only while the memtable's flush still
fits one index block. `Db::flush_fits(n, arena)` checks
`index_holds(flush_data_blocks_bound(n, arena))`: the greedy-packing
bound the slot sizing uses (`max_flush_data_blocks`), over the memtable's
actual entry count and arena bytes instead of its capacity, and with a
tighter room per block. `tight_data_room` takes off the largest restart
tail a block of that size can carry (its count of the smallest entries),
not the 262-byte tail of a 2,048-entry block that `data_room` assumes.
At 512-byte blocks that is 500 bytes of room instead of 250, and the
check admits 55 full-length entries instead of 20. Slot sizing keeps
`data_room`, so `MIN_SLOT_BLOCKS` and `MIN_DEVICE_BLOCKS` do not move.

- `put`, `delete`, `delete_range` and `put_with_ttl` (`commit_mutation`),
  `write` (`plan_write`) and `write_group` (`plan_group`) return
  `TableFull` when the write would break it. The caller flushes and
  retries, as for any full memtable.
- A batch or group that would break it on an empty memtable is
  `BatchTooLarge`: no flush makes room for it.
- Range tombstones count as if they were point entries. They go to the
  rdel section, which the index does not name, so this only loosens the
  bound.

Not done:

- **Refusing such shapes at compile time** (the first plan). The README
  quick-start shape would no longer compile, and neither would any shape
  whose memtable is sized for typical entries but could be filled with
  maximal ones.
- **A flush that writes more than one table.** Every shape would keep its
  full memtable, but a flush would need several L0 slots and its own
  split rule, and `MIN_SLOT_BLOCKS` would no longer bound a flush.

## Consequences

- A flush never fails with `TableTooLarge` for lack of index room, on
  any shape that compiles.
- A shape whose maximal entries outgrow one index block flushes before
  its memtable is full when its entries are long: the quick-start shape
  takes 55 full-length puts per flush instead of 64 (64 non-TTL ones
  used to fit; 64 TTL ones wedged). Shapes
  whose entries stay small keep their whole memtable.
- `TableFull` no longer means only "every slot is in use".
- The on-disk format is unchanged. A WAL written by an earlier version
  that already holds such a memtable still replays into it, and its
  flush still fails.

## References

- Issue #81 (the bug), issue #83 (the session that found it).
- SPEC §3 (memtable), §4.4 (index block), §7 (slot sizing).
- `src/db/mod.rs` (`flush_fits`, `plan_write`, `commit_mutation`),
  `src/db/group.rs` (`plan_group`), `src/sstable.rs`
  (`flush_data_blocks_bound`, `tight_data_room`, `index_holds`).
- `tests/flush_index.rs`; the `sstable` unit test
  `the_tight_data_room_bounds_what_entry_fits_seals`.
