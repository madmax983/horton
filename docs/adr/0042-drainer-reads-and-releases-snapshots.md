# ADR-0042: The drainer lends its `Db` for reads and releases snapshots

Status: Accepted (unreleased, 2026-11-30)

## Context

`Drainer::snapshot` takes one of eight snapshot slots. The drainer had
no way to read at a snapshot, and no way to free the slot. The host had
to call `into_db`. Since ADR-0036, `into_db` drops the pending tickets.
A new drainer then stops at the first one.

A host that takes a snapshot after each sweep (multiwriter-spec §13)
reaches `SnapshotLimit` at the ninth sweep. It cannot free the slots.
Held snapshots also keep old versions from compaction.

## Decision

- **`Drainer::release_snapshot(snap)`** calls `Db::release_snapshot`.
- **`Drainer::db(&self) -> &Db`** lends the `Db` for reads (`get`,
  `get_at`, `Scan`, `RevScan`).

Not done:

- **No `&mut Db`.** A host could then write past the ring and break
  `durable`.
- **No wrapper per read call.** `db()` covers all of them, and new
  reads need no new code here.
- **No pause-and-`into_db` pattern.** It loses pending tickets.

## Consequences

- A host reads the acknowledged prefix without a rebuild: snapshot
  after a sweep, read at the watermark, release.
- A read needs `&Drainer`, so it does not overlap `sweep` or `flush`.
  The host runs them one after the other.
- Reads share the `Db` read buffers. A read can return `Error::Busy`
  while another read holds them.

## References

- Issue #62 (a drainer host cannot read at, or free, a snapshot).
- `src/drainer.rs` (`release_snapshot`, `db`, `into_db`),
  `tests/drainer.rs` (the two snapshot tests), multiwriter-spec §13.
