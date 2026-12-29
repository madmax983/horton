# ADR-0077: Ingest needs one primary's tables in flush order

Status: Accepted (2026-12-28)

Index: A tombstone is dropped with the versions it hid, so a table ingested after a later delete was compacted undoes the delete (issue #137): one primary's flushed tables are delivered in flush order, without its compaction outputs, and a redelivery replays every later table; documented and pinned by `tests/redelivery.rs`, no code or format change

## Context

`ingest_table`'s docs, ADR-0067 and `docs/tiered-sweeper.md` §7 said that
a redelivered table never changes reads, because "its versions are
already present". Issue #137 (Snag session #138) shows that this is false
for deletes:

1. A primary puts `k` (table A), then deletes it (table B).
2. A replica ingests A and B and compacts. The merge drops the tombstone
   and the put it hid; nothing about `k` is left.
3. A is delivered again. No live table matches it, so it is attached, and
   `k` reads as present, durably and with no error.

A shipper that waits for each acknowledgement never does this. One that
ships tables concurrently can: A's acknowledgement is lost, B's is not,
and A alone is retried.

The same mechanism has three more forms, all confirmed by test:

- A primary's compaction output. A job that began before the delete was
  flushed seals its output after table B, with the old put inside, so
  even shipping every table in *seal* order brings the key back.
- An archived table re-attached to its own store after a local delete
  was merged away.
- A delete by one node that was merged before another node's older table
  with the same key arrived.

## Decision

**State the order `ingest_table` needs; do not change the code.**

- One primary's flushed tables are delivered in flush order, each after
  the one before it was ingested. Its compaction outputs are not: they
  hold nothing the flushed tables did not.
- An empty replica may start from the primary's live tables, deepest
  level first and level 0 last, oldest first, since a deeper level never
  holds a key's newer version. A shipper that lost a flushed table to
  the primary's compaction starts over this way.
- Redelivering a table after a later one was ingested means replaying
  every later one after it, in order.
- After re-attaching an archived table, the host deletes again the keys
  it deleted since the archival.

This is enough for keys that one node writes: once the replay ends, the
replica holds every version and tombstone from the rewind point on, and
the newest still wins by sequence.

Rejected:

- **A per-node ingested high-water mark in the manifest**, refusing
  tables at or below it. It changes the format, bounds the number of
  nodes, and needs an opt-out for archived tables. It also refuses a
  table that is late but was never delivered, which turns a reordering
  into missing data.
- **Holding tombstones back from the drop** until the host says that
  retries are over. It is exact, but a held tombstone takes space that
  compaction cannot free, on devices where that already wedges writes. It
  also cannot cover an archived table, which may return at any time.
- **Detecting the case at ingest.** After the merge, nothing in the
  database records that `k` was ever deleted, so there is nothing to
  check against without the mark above.

## Consequences

- No code, format, RAM or space cost. The shipper, which already knows
  what was acknowledged, keeps the one piece of state the rule needs.
- A shipper that breaks the rule still gets `attached: true` and a wrong
  read, not an error.
- During a replay, keys deleted since the rewind point can read as
  present until the table with the delete lands.
- A key that several nodes write and delete can differ between replicas
  for good: per-primary order does not order two primaries against each
  other. `docs/tiered-sweeper.md` §7 lists this as a known limitation.
- `tests/redelivery.rs` pins the rule (including a random replay against
  an exact model) and the behaviour outside it, so a later change that
  makes a lone retry safe fails a test that names these docs.

## References

- SPEC §4.9 (archive and ingest)
- `docs/tiered-sweeper.md` §7, "Delivery order"
- Issue #137, Snag session report #138
- ADR-0005 (ingest grafts at L0), ADR-0067 (local ids; its claim about
  retries is corrected here)
