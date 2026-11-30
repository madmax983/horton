# ADR-0043: `sweep` names the fenced ticket

Status: Accepted (unreleased, 2026-11-30)

## Context

A writer can die between its claim and its publish. The drainer then
fences the ticket (SPEC §6). The slot stays `FENCED(t)` until the host
calls `Ring::force_release_slot(t)`.

`sweep` returned `Idle` for a fence. The host did not learn `t`. It
could only infer `t` from the move of `durable`. Each fence that was
not released kept one ring slot for good. After `N` of them, every
`try_claim` returned `RingFull` (issue #64).

## Decision

`SweepOutcome::Fenced { ticket }` replaces `Idle` when a sweep fences a
ticket. `Idle` now means that nothing changed.

Not done:

- **`Drainer::last_fenced()`.** Two fences between two reads lose the
  first ticket. A return value cannot lose one.
- **Docs only.** The host must infer the ticket, and the inference is
  easy to get wrong.
- **A new `Result` field or callback.** More API for the same data.

## Consequences

- A host that matches `SweepOutcome` without a wildcard must add one
  arm. A host that treats `Idle` as "poll again" must treat `Fenced`
  the same way.
- The host still decides when death is proven. The drainer never
  releases a slot (SPEC §6).
- Only an idle sweep fences, so a dead ticket inside a batch is still
  counted in `Swept` and is not named. Such a ticket was already
  released: the drainer got `Skipped`, not a fence.

## References

- Issue #64.
- `src/drainer.rs` (`SweepOutcome::Fenced`, `sweep`),
  `tests/drainer.rs` (three `fenced` tests at the end),
  multiwriter-spec §6.
