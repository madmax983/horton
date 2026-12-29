# ADR-0079: The archive review covers expiring values

Status: Accepted (2026-12-28)

Index: `archive_commit` refuses (`WouldResurrect`) exactly the tables whose removal could turn a missing key into an older value at some `now`: a value with an expiry over an older one that outlives it counts, like a tombstone (#139). A plain overwrite still archives and is documented; signature and format unchanged

## Context

`archive_commit` refuses (`WouldResurrect`) a table whose removal would
bring deleted data back (ADR-0005). The review looked only at
tombstones, on v0.12's argument that a table with no tombstones is
always safe to archive. v0.15 added TTLs, a second way for a key to read
as missing, and the review did not follow.

So a table holding `k = "new"`, expired, over another table's
`k = "old"` archived with `Ok(true)`, and `k` went from missing to
`"old"` for good (issue #139). SPEC §2 says an expired value never falls
through to an older version.

horton owns no clock, and `archive_commit` takes no `now`.

## Decision

**Refuse a table exactly when some `now` would read a key as missing
with the table and as a value without it**, in the live view or in any
held snapshot. For each tombstone and each value with an expiry in the
table, compare the key's visible value with the table (`before`) and
without it (`after`):

| `before` | `after` | Archive |
|---|---|---|
| any | missing | allowed |
| missing | a value | refused, as before |
| a value that never expires | a value | allowed |
| a value expiring at E | a value that never expires, or expires after E | refused |
| a value expiring at E | a value expiring at E or before | allowed |

- The rule needs no clock, so the signature does not change. It also
  covers a value that has not expired yet: the archive cannot be undone
  when the value expires later.
- It refuses only what it must. A value with a TTL written once, and a
  TTL renewed to a later tick, still archive.
- `model::model_archive_reveals` is the rule, and the review calls it.
  A unit test checks it against the definition for every small pair of
  expiries and every `now`.
- The review reads without the table first. A key written once finds
  nothing there, which settles it with one read instead of two.

**A plain overwrite still archives.** If the table's version replaced an
older one that another table holds, reads return the older value once
the table is gone. The key had a value and still has one; the caller
moved the newer one to cold storage by choice. The docs of
`archive_commit` now say so, with the ways to avoid it: compact the
versions together first, or archive the deepest level first and the
lowest `max_seq` first within a level. In a store that ingested nothing
a key's older versions lie deeper, or in an older level-0 table.

The lowest `max_seq` alone, which issue #139 found no failure for, is
not enough. A deep table merged from several can hold an old version of
one key beside a newer version of another, so its `max_seq` is above
that of a shallower table with the first key's newer version. A sweep of
600 stores up to seven levels deep went back to an older version in 221
of them in that order, and in none with the deepest level first.

## Not done

- **Treating every expiry as a tombstone.** Simpler, but it refuses a
  renewed TTL, the ordinary use of a cache.
- **A `now` parameter.** It changes the API, and is exact only for what
  has expired at the commit: a value that expires a tick later would
  still fall through.
- **Refusing plain overwrites.** Every rewritten key would block its
  newer table, and the review would have to probe every entry of the
  table instead of the tombstones and expiring values.
- **Range tombstones** keep their conservative review: any other table
  that overlaps the range refuses.

## Consequences

- A host that archives tables in any order may now get `WouldResurrect`
  for a table with TTL values over older, longer-lived versions. The
  remedy is the same as for tombstones: `request_compaction(0)`,
  compact, then archive.
- The review costs up to two point reads per live view for each value
  with an expiry, where it cost none. For a key written once it is one
  read, which the key ranges and blooms usually answer with no block
  read.
- Format unchanged. A store that already archived such a table reads the
  older value; re-ingesting the archived table hides it again.

## References

- SPEC §2 (visibility) and §4.9 (archive and ingest).
- ADR-0005 (archive and ingest).
- `tests/archive_expired.rs`; issue #139.
