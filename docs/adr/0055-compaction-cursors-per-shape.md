# ADR-0055: A `Compaction` holds as many merge cursors as its shape needs

Status: Accepted (2026-12-10); the bottom-rewrite cap is amended by ADR-0062

## Context

After ADR-0054 the ESP32-S3 profile peaked at 97,920 bytes, and
`Compaction`, at 53,648, was the largest struct by far. Eight merge
cursors made up 34,240 of it: one logical block (4 KiB) plus a key and
some state each, 4,280 bytes per cursor.

`COMPACTION_KMAX = 8` is the most tables one job reads. Two kinds of
job read several:

- **A level-0 job** reads every level-0 table, at most `TABLES`, plus
  one concatenating cursor over the level below. The `Db` requires
  `TABLES < COMPACTION_KMAX` for that reason.
- **A bottom-level consolidation**, run only for
  `request_compaction`, rewrites a due bottom table in place together
  with its small neighbours, up to `COMPACTION_KMAX - 1` tables.

Every other job reads one source. The profile has 4 tables per level,
so its level-0 jobs need 5 cursors; the other three serve only a
consolidation of more than 4 small bottom tables.

Cutting `COMPACTION_KMAX` to 5 for everyone would save the same bytes
everywhere, but every shape with 5 to 7 tables per level would stop
compiling (two of the repository's own tests use one), a breaking
change for a saving only small shapes want.

## Decision

- `Compaction` takes a fifth const parameter, `CURSORS`, defaulting to
  `COMPACTION_KMAX`. It must be 2 to 8 (the retired-source bitmask is a
  `u8`); `Compaction::new` checks that at compile time. The inputs, the
  cursors and the range-tombstone merge's heads are `CURSORS` long.
- `compact_step` and `compact_step_in` are generic over it and check
  `TABLES < CURSORS` at compile time: a level-0 job still reads every
  level-0 table.
- A bottom-level consolidation takes at most `CURSORS - 1` tables. Its
  remaining small neighbours wait for a later request.
- `db_types!` takes `compaction_cursors:` (default 8), and the
  ESP32-S3 profile sets 5.
- `Compaction::sources()` reports the tables the current job reads.

## Consequences

| ESP32-S3 profile | before | after |
|---|---|---|
| `Compaction` | 53,648 | 39,896 |
| **Structs** | **90,504** | **76,752** |
| **Peak** | **97,920** | **84,168** |

30,520 bytes under the unchanged 112 KiB budget. `compact_step()`'s
future is unchanged (3,072): its dry-run tombstone merge keeps 8 heads.

- **Behaviour, profile only:** a requested consolidation merges at most
  4 small bottom tables per job instead of 7, so a bottom level with
  long runs of small tables takes more requests to consolidate fully.
  Automatic compaction never runs that job. Over 18 workload runs on
  the profile (random keys over 2k to 100k-key pools, sequential keys,
  30 to 50% deletes, devices from the minimum size to 8 times it),
  5 and 8 cursors gave identical device writes, jobs and capacity.
- **Every other shape is unchanged:** the default is 8.
- **API: additive.** Existing four-parameter spellings name the
  8-cursor form. A firmware shape picks its count with
  `compaction_cursors:`.
- `tests/compaction_cursors.rs` runs a shape with one table per level
  at 2 and at 8 cursors: with 8 a purge request merges two small
  bottom tables into one, with 2 every job reads one table, and both
  stores answer every key as the model does.
