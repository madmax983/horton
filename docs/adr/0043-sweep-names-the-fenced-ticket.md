# ADR-0043: `sweep` names the fenced ticket

Status: Accepted (unreleased, 2026-11-30)

## Context

A writer can die between its claim and its publish. The drainer then
fences the ticket (SPEC §6). The slot stays `FENCED(t)` until the host
calls `Ring::force_release_slot(t)`.

`sweep` returned `Idle` for a fence. The host did not learn `t`. It
could only work out `t` from how far `durable` moved. Each fence that
nobody released kept one ring slot for good. After `N` (the ring size)
of them, every
`try_claim` returned `RingFull` (issue #64).

## Decision

`SweepOutcome::Fenced { ticket }` replaces `Idle` when a sweep fences a
ticket. `Idle` now means that the sweep did nothing and fenced no ticket.

Not done:

- **`Drainer::last_fenced()`.** Two fences between two reads lose the
  first ticket. A return value cannot lose one.
- **Docs only.** The host must work out the ticket. This is easy to get
  wrong.
- **A new `Result` field or callback.** More API for the same data.

## Consequences

- A host that matches `SweepOutcome` without a wildcard must add one
  arm. In that arm, the host sweeps again. The host also proves the
  writer is dead and calls `force_release_slot(ticket)`.
- The host still decides when death is proven. The drainer never
  releases a slot (SPEC §6).
- Only a sweep that finds no published ticket fences. A dead ticket
  inside a batch comes from the ring as `Skipped`. The sweep counts it in
  `Swept` and does not name it. The gate of its slot is already past the
  ticket: the writer or the host released the slot.

## References

- Issue #64.
- `src/drainer.rs` (`SweepOutcome::Fenced`, `sweep`),
  `tests/drainer.rs` (three `fenced` tests at the end),
  multiwriter-spec §6.
