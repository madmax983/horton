# ADR-0058: Deterministic simulation testing, and a failed manifest commit is settled before the next write

Status: Accepted (2026-12-11)

## Context

horton's tests each pin one kind of trouble. The crash injectors
(`crash_flush.rs`, `crash_torn.rs`, `group_commit_crash.rs`) cut the
power at every write of a fixed script. The differential fuzzer
(`fuzz_differential.rs`) runs long random op streams against the model,
with no faults. The twin tests for detached reads and merges
(ADR-0018, ADR-0024) run them beside the `Db`, with no faults and in a
fixed order. `write_error_landed.rs` covers one error path.

No test runs a random workload, random faults and a random
interleaving together. That is where bugs that need two things to go
wrong hide: an error on one path, then a power cut on another, or a
future suspended mid-I/O while another task writes. Writing one test
per pair does not scale.

## Decision

### The simulator: `tests/dst.rs` and `tests/dst/`

Every decision of a run comes from its seed: the store's shape, the
medium, which faults are on and how often (swarm testing), the
workload, which task the scheduler polls next, where each power cut
falls and how each torn write tears. The same seed replays the same
run, byte for byte. A failing seed prints its plan, the last 200 events
(ops, answers, faults) and a one-line replay command:

```text
HORTON_DST_SEED=0x1234 HORTON_DST_STEPS=1500 cargo test --test dst replay -- --nocapture
```

```mermaid
flowchart LR
    seed((seed)) --> plan[Plan: shape, medium, fault rates]
    seed --> work[workload rng]
    plan --> world[World: medium + faults]
    work --> sched[scheduler]
    sched -->|polls| W[writer op: owns the Db]
    sched -->|polls| R[detached reads]
    sched -->|polls| M[detached merge quantum]
    W & R & M -->|handles| world
    W -->|acks| model[(model)]
    R & W -->|answers| check{agrees with model?}
    model --> check
```

- **The world** (`dst/world.rs`) is one medium shared by every device
  handle. It is a block device, with or without a volatile write cache,
  or NOR flash. On NOR the library's own `FlashBlockDevice` runs over a
  simulated chip that refuses a program which would set a bit.
- **Faults.** Every device call may return `Pending` first. Reads,
  writes (and NOR erases and programs) and device flushes fail
  transiently; a failed write lands nothing, all of it, or part of it.
  A power cut falls on a seeded media write. The cut write is lost,
  lands, tears into erased bytes, or tears in place. Each unflushed
  cached write lands, tears or is lost. A cut NOR erase leaves a
  partly erased sector, and a cut program leaves a partly programmed
  one. Read flips flip one bit of what a read returns.
- **Three shapes:** a host store (4 KiB blocks, seven levels, a block
  cache), firmware (4 KiB blocks, short keys and values, a manifest
  ring of four) and an SD-card store (512-byte blocks, batches that
  span WAL blocks). The NOR medium runs with the two 4 KiB shapes.
- **Tasks.** Writer ops (put, TTL put, delete, range delete, batch,
  flush, compaction step, attached read) own the `Db` while they run.
  Detached point reads and detached merge quanta run beside them on
  handles of their own. A seeded scheduler polls one ready task at a
  time, so the store's futures are suspended at any I/O and interleaved.
  The harness keeps the rules ADR-0018 and ADR-0024 give callers: no
  table writes while a detached reader holds a manifest copy, and no
  `compact_step` while its scratch is out merging.
- **The oracle** (`dst/model.rs`) records every acknowledged mutation
  and answers reads through `horton::model::model_visible_value`.
  - An acknowledged write reads back.
  - Every attached or detached read agrees with the model at its
    watermark, at the instant of its probe.
  - After every reopen, every key agrees and `check_invariants` holds.
  - A mutation whose fate is open, because it was in flight at the cut
    or failed with a device error, landed whole or not at all.
    Candidates are checked against both models, and values carry
    unique tags so they can't be confused.
  - A clean reopen at the end changes nothing.
- **The harness is not vacuous.** Two tests plant a device that breaks
  its contract: a flush that lands nothing, and a write that says it
  landed and did not. Each must fail some seed.

### Where it runs

- `cargo test` sweeps a fixed seed range: in debug, 4 × 24 seeds of
  300 ops; in release, 4 × 200 seeds of 1,500 ops. This takes seconds,
  so every PR runs it. The seeds that found bugs run as regressions.
- `cargo xtask dst [--seeds N] [--from S] [--steps K]` soaks fresh
  seeds. With no `--from`, it draws one from the clock and prints it.
  `.github/workflows/dst.yml` runs it nightly and on demand, so random
  seeds never gate a PR. Since ADR-0059 a failing nightly seed also
  files a GitHub issue.

### What it found: a failed manifest commit that landed

`Manifest::commit_edit` leaves the manifest in RAM unchanged when a
block write or the device flush fails, and the `Db` went on as if
nothing had reached the medium. A write that reports an error may still
land, which is ADR-0029's premise for the WAL: EIO after the write, a
NOR program that failed after its last byte, or a cache flush that
landed some blocks. The copy being written can then hold the whole
commit, the newest on the device. It names the flushed table's slot,
which RAM still calls free. The retried flush wrote its table into that
slot, and a cut part way through left recovery picking the failed
commit's manifest over a half-overwritten table: acknowledged writes
read back as `CorruptBlock`. The first 1,000-seed sweep found it four
times: on NOR, on a volatile cache with a failing flush, and with torn
write errors.

**Fix.** A manifest commit that fails with a device error sets
`Db::manifest_unsure`. Before any call that writes to the device
(`flush`, `compact_step`, `put` and the other mutations, `write`,
`write_group`, `ingest_table`), `settle_manifest` commits the manifest
in RAM, unchanged, through `Manifest::recommit_after_failure`. That
commit goes to the copy the failed commit was writing, so it overwrites
whatever of that commit landed.

It does not reuse the failed commit's sequence number. It skips
`copies` numbers instead, which lands on the same copy. Review found
why: with a manifest that spans blocks, a same-number rewrite torn
after its first block leaves blocks of two manifests with the same
`seq` and `count`, and they pass as one copy. Under a fresh number, a
torn settle mixes two numbers, which recovery rejects, and it takes the
previous copy, which is the manifest in RAM. A settle that fails keeps
its skip, so every attempt has a number of its own. Any successful
commit clears the flag.

`tests/manifest_commit_error.rs` holds the regression tests:
- The `Db` test failed with `CorruptBlock` before the fix.
- The `Manifest` test cuts the settle at every block. It shows that a
  same-number retry mixes the two manifests and that the settle never
  does.

## Consequences

- **One harness covers fault × workload × interleaving.** A sweep of
  1,000 seeds × 1,500 ops runs about 35,000 power cuts and 40,000
  transient faults through every public write path, detached reads and
  merges, three shapes and three media. With the fix it is green.
- **The fix costs only on error paths.** The happy path does nothing
  new: the flag is a `bool`, and the check is a branch. After a failed
  manifest commit, the next write makes one extra manifest commit,
  which is one more erase on NOR. The on-disk format is unchanged.
- **Read glitches during `open`** (issue #112): recovery could not
  tell a bit flipped on the bus from a torn block and stopped the log
  there, silently losing acknowledged writes, so the harness first kept
  read flips out of `open`. ADR-0060 fixed it (recovery reads a failing
  block again), and flips now strike during `open` too. Everywhere else
  they always surfaced as `Corrupt*` errors, never wrong bytes.
- **Not covered yet:** scans, the second compaction lane
  (`compact_step_in`), archive and ingest, the `multiwriter` drainer,
  and bit rot at rest (a flip that stays on the medium, which no
  double-buffered manifest survives). Each is a new task kind or fault
  class for the same scheduler and model.
- **Seeds are tied to the harness.** Changing the workload or the plan
  gives a seed a different run. A bug a seed found therefore also gets
  its own focused regression test, as this one did.

## References

- `tests/dst.rs`, `tests/dst/{world,model,run,rng,trace}.rs`,
  `tests/manifest_commit_error.rs`
- `src/db/mod.rs` (`commit_manifest`, `settle_manifest`)
- ADR-0003 and ADR-0011 (the manifest commit), ADR-0018, ADR-0024 (the
  rules for detached tasks), ADR-0028 and ADR-0029 (a failed write may
  land)
- SPEC.md §4.5 (the manifest), §8 (testing)
