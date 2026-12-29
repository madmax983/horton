# ADR-0085: open() flushes a log larger than the memtable

Status: Accepted (2026-12-28)

Index: `open()` writes a log that outgrows the memtable (an update made it smaller) to one level-0 table by an external sort over the log, in one manifest commit; without room it returns `NeedsCompaction` and `compact_step` runs on the closed handle (issue #147)

## Context

`open()` replayed the whole log into the memtable and reported any
insert that failed as `CorruptWal`. One build never writes more log than
its memtable holds (ADR-0028), but a firmware update can make the
memtable smaller while the log is still full. The README promises that
"changing the memtable sizes moves nothing", and its remedy for
`CorruptWal` is to erase the store, so following the documentation
destroyed intact data (issue #147). Whether a device failed depended on
how full its memtable was at the reboot.

## Decision

**When the log outgrows the memtable, `open()` writes it to one level-0
table**, the one a `flush()` before the update would have written.

- *One table, by external sort.* Each pass replays the log and keeps the
  first memtable's worth of records, in table order, after the last one
  written. A record that does not fit evicts the last one held
  (`MemTable::evict_last`). Points go first, then range tombstones,
  which have a section of their own.
- *One commit.* The table, `wal_head` past the log and the flush floor
  land in one manifest commit, as in a flush. A crash or an error before
  it leaves the log untouched, and either build opens the store.
- *It fits.* The old build admitted those writes only while their table
  fitted a slot and one index block, and the memtable sizes do not move
  the layout.
- *Every pass must find the same log.* A read glitch can cut one replay
  short (ADR-0061). A pass whose record count, newest sequence number or
  length differs from the first replay's is repeated, up to
  `RECOVERY_READS` times.
- *No block buffers in the future.* The table writer borrows both of the
  `Db`'s read scratches (`TableWriter::with_buffers`), so the ESP32-S3
  profile's peak does not move (`open()` 3,184 to 3,272 bytes; `flush()`
  is still the largest). The table is therefore stored raw even when
  level 0 is configured to compress.

**With no room for the table, `open()` returns `NeedsCompaction`, and
`compact_step` runs on that closed handle.** The remedy is the one the
error already names. Every other call still returns `NotOpen`. The
memtable does not hold the log then, so tombstone dropping treats every
sequence number above the flush floor as live outside the job.

## Alternatives

- *Return `TableFull` and document "flush before you shrink".* Honest,
  but a device in the field still needs its old firmware back.
- *Flush each time the memtable fills during replay.* One table per
  memtable's worth fills level 0 after a large reduction, and a commit
  in the middle of the log needs a head inside a group that spans
  blocks.

## Consequences

- An `open()` after such an update reads the log about once more per new
  memtable's worth of records, twice at least, and writes one table and
  a manifest copy. An open whose log fits does no extra I/O.
- `open()` can return `NeedsCompaction`, only in this case. Firmware
  that shrinks its memtable should handle it (README, Flash).
- Two dead ends remain, both reported without writing a table:
  `RegionFull` when compaction cannot free a slot, and `ArenaFull` for a
  range deletion whose two keys exceed the whole new arena. The former
  build still opens such a store.
- `WalWriter::recover_from`, used on its own, returns `TableFull` or
  `ArenaFull` for a log larger than its table, not `CorruptWal`.
- An intact record longer than a lowered `val_max` ends `open()` with
  `ValueTooLarge`, not `CorruptWal`: no sort makes it fit, but the
  answer must not send the reader to erase the store.

## References

SPEC §4.2, §6; ADR-0028, ADR-0054, ADR-0061;
`tests/smaller_memtable.rs`.
