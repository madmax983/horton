# ADR-0049: The drainer's stall count starts at the claim

Status: Accepted (v0.21, 2026-12-06)

## Context

The drainer fences the ticket at its cursor once `sweep` has found
nothing published for more than its stall budget of polls (ADR-0036,
multiwriter-spec §6). The count, `stall_polls`, grew on every sweep that
found nothing published, sweeps of an empty ring included, and reset only
when a sweep drained a ticket or the budget ran out.

A host that sweeps in a loop while idle therefore spent the budget before
anything was claimed. A new claim got anywhere from 1 to `budget + 1`
sweeps of grace, not `budget + 1` (issue #74). In a Snag session with
real writer threads, 5,642 of 21,405 fences (26%) hit writers that were
alive and only descheduled. No write was lost, since `Writer::put`
re-claims, but tickets were wasted and `SweepOutcome::Fenced` was
reported for live writers. v0.20 documented the behaviour rather than
change it.

## Decision

A sweep that finds the cursor caught up to the head (nothing claimed;
`Ring::caught_up`) resets the stall count and returns `Idle` without
counting. The count therefore starts at the first sweep that sees a
claim, and the ticket at the cursor is fenced on the `budget + 1`th
sweep that finds it claimed and unpublished.

The fence itself is unchanged: `fence_cursor` still refuses an unclaimed
head, and the CAS on the slot's gate decides a race with a publish, so
the protocol's safety does not rest on the count (multiwriter-spec §6).

## Consequences

- `Writer::put`'s guarantee is back to a plain one: a writer that
  publishes within the budget of sweeps after its claim is never fenced.
- Fewer false fences under an idle-then-busy load, and fewer wasted
  tickets. A writer descheduled for longer than the budget is still
  fenced while alive, so `Fenced` alone still does not prove a death.
- Behaviour only; no format or API change. A host that relied on an
  early fence after idle sweeps (none is known) waits up to the full
  budget instead.

## References

- Issue #74 (the digest entry), ADR-0036 (the stall budget), ADR-0043
  (`Fenced` names the ticket).
- multiwriter-spec §6.
- `src/drainer.rs` (`Drainer::sweep`, `set_stall_budget`),
  `src/ring.rs` (`Ring::caught_up`), `src/writer.rs`.
- `tests/drainer.rs`: `idle_sweeps_do_not_spend_the_stall_budget`,
  `a_claim_published_within_the_budget_is_never_fenced`.
