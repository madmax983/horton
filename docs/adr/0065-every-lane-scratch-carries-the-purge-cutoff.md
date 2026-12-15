# ADR-0065: Every lane's scratch carries the purge cutoff

Status: Accepted (2026-12-14)

## Context

Issue #114 (a Snag session over two compaction lanes and TTL purges)
found no bug, but one gap between the README and how two lanes behave.
The README's remedy for space held by expired values sets
`scratch.purge_before`, requests a compaction and drives
`compact_step`. A host that steps two lanes (ADR-0025) has two
scratches, and each job applies the `purge_before` of the scratch it
runs in. A host that sets the cutoff only on the scratch it thinks of
as "the compactor" runs about half of the requested jobs with
`purge_before = 0`. Those jobs move expired values down a level instead
of dropping them, and the remedy gives back far less: Snag measured 6
free slots of 28 instead of 25 at 10% live data.

The `Compaction::purge_before` field and the `Db::compact_step_in` docs
did not say this, so the behaviour was correct but easy to misuse.

## Decision

Keep the cutoff on the scratch, and document it where a two-lane host
looks:

- The README's remedy gains a two-lane form that sets the cutoff on
  both scratches and steps both lanes.
- `Db::compact_step_in`, `Db::request_compaction`,
  `Compaction::purge_before` and `Error::RegionFull` say that each
  lane's scratch needs its own cutoff.
- `tests/reclaim.rs::the_remedy_needs_the_cutoff_on_every_lanes_scratch`
  runs the remedy through two lanes from `RegionFull`: with the cutoff
  on both scratches the whole region comes back (28 of 28 slots), with
  it on one fewer slots do (23 in this shape), expired keys read as
  missing and writes resume.

Moving the cutoff onto the `Db` (one clock for every lane) was
considered and rejected for now. It would change a public field that
`compact_step` callers and the drainer already set, the cutoff is a
promise about the caller's reads that the caller owns, and one sentence
in the docs closes the gap the issue found.

## Consequences

- No code or format change. Hosts that already set the cutoff on both
  scratches see nothing new.
- A host can still set the cutoff on one lane only. The result is
  correct (every read is unchanged) but frees less space, and the docs
  now say so.
- The test pins the contrast between one and both cutoffs. If a later
  change made jobs share a cutoff, its `one < both` assertion would
  fail and should be revisited with that decision.

## References

- ADR-0025 (two compaction jobs at a time), ADR-0015 (requested
  compaction), README "Errors" (the remedy), SPEC.md F16 (expired values
  become tombstones).
