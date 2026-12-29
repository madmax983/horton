# ADR-0088: A dropped call is a failed call

Status: Accepted (2026-12-28)

Index: A `Db` future dropped at a device wait leaves what a call that failed there leaves, and the next call cleans up: numbers and memtable room are charged before a WAL commit's first wait, `manifest_unsure` is set before a manifest commit, and a scratch left `InStep` gives its job up (issue #141)

## Context

An async host puts a timeout around its storage calls (embassy's
`with_timeout`, or `select`), so a `Db` future is sometimes dropped at a
device wait, and the host carries on with the same `Db`. The `Db` cleaned
up after a call that *returned* an error. A dropped call returns nothing,
and no code after the wait runs, so nothing cleaned up after it.

Snag's report (issue #141) drove three losses of acknowledged writes with
a healthy device:

1. **A write.** `commit_mutation` staged its record under `next_seq + 1`
   and advanced `next_seq` after the commit. A drop left the record staged
   and the number free; the next write took the same number, in the same
   block, after the dropped record. Recovery takes records in a block only
   while their numbers rise, so it kept the dropped write and rejected the
   acknowledged one.
2. **A compaction step.** `seal_block` compresses the writer's buffer in
   place, so the step that ran again compressed it twice and committed a
   corrupt table. That is one of several: a step changes its cursors
   before each read (`open_next_target` counts a target as opened before
   it has read it), and `compact_seal_output` moves `out_lo` before it
   writes the footer. A merge cut at a wait cannot go on.
3. **A manifest commit.** `manifest_unsure` was set when a commit returned
   a device error. A dropped commit that had landed left it clear, so the
   next flush wrote over the table slot the landed manifest named: the
   hazard of ADR-0058, reached without an error.

The choices were to make the calls safe to drop, to refuse every call
after a drop until `open()`, or to document that a future must be polled
to its end. Rust async code expects a dropped future to be harmless, and a
host that breaks a documented rule here finds out after a reboot, from
missing data.

## Decision

Every `Db` call may be dropped at any device wait. What it leaves is what
a call that failed with `Error::Device` at that wait leaves, and the next
call cleans up the same way. To get there, the state a failure would leave
is written *before* the first wait, and taken back when the call returns:

- **WAL commits** (`put`, `put_with_ttl`, `delete`, `delete_range`,
  `write`, `write_group`): `begin_commit` consumes the sequence numbers and
  counts the records as `Unapplied` (ADR-0028) up front. `finish_commit`
  takes the count back once the commit is durable; `rollback_commit` takes
  all of it back when nothing can have reached the device. Every commit
  that returns leaves the WAL stage empty, so records found in it are a
  dropped commit's, and are discarded.
- **Manifest commits**: `manifest_unsure` is set before the commit and
  cleared when it lands, so `settle_manifest` (ADR-0058) runs after a drop
  too. `stamp_table` and `archive_commit` now settle first as well; they
  were the two manifest writers that did not.
- **Compaction**: the scratch is `State::InStep` while a step or a detached
  quantum (`merge_detached`) runs. The next `compact_step` that finds it so
  abandons the job, as after an error, and selects afresh. A request
  (`request_compaction`) keeps the job's tables due: an error would come
  again, a timeout need not.

```mermaid
flowchart LR
    b["charge: numbers used, records unapplied,<br/>manifest unsure, scratch InStep"] --> w{device waits}
    w -->|call returns Ok| ok[take the charge back]
    w -->|"call returns Err"| e[keep what may have landed]
    w -->|future dropped| d[the charge stays]
    d --> n[next call settles it]
    e --> n
```

The charge needs no new field in `Db`, and costs no device call when no
call is dropped.

`BlockDevice` states its half: an operation whose caller stopped polling
may or may not take effect, but not after a later operation on the same
storage has started.

## Consequences

- A dropped write is not visible, and may appear after a reopen, whole or
  not at all, until a flush succeeds. That was already the contract of a
  write that failed with a device error. A host that needs to know writes
  the value again.
- A dropped write counts against the memtable until the next flush, so a
  host that times out often sees `TableFull` or `ArenaFull` sooner. The
  write after a dropped one costs one more device flush.
- A dropped `compact_step` loses the merge work since the job's last
  committed output. A host whose timeout is always shorter than one step
  makes no progress; a step writes about one block, plus an output's
  metadata and a manifest commit at an output's end.
- A `write_group` that fails after some blocks landed consumes the whole
  group's sequence numbers, not only those it had appended.
- `WalWriter`, `TableWriter` and `Manifest`, used without a `Db`, make no
  such promise.
- No proof: the Verus toolchain is not part of this repository's checks.
  The rule is covered by dropping each call at every device call it makes,
  and by simulation.

## References

- Issue #141; ADR-0028 (unapplied records), ADR-0058 (settling the
  manifest), ADR-0024 (detached merges).
- `src/db/mod.rs` (`begin_commit`, `commit_manifest`), `src/compact.rs`
  (`State::InStep`), `src/device.rs`.
- `tests/dropped_call.rs`; `tests/dst.rs` (`Plan::drop_call`).
- SPEC.md, "Dropped calls".
