# ADR-0059: A failing nightly simulation seed files a GitHub issue

Status: Accepted (2026-12-12)

## Context

ADR-0058 added `cargo xtask dst`, which `.github/workflows/dst.yml`
runs every night over seeds nobody has run. A failing seed turned the
run red and printed its replay command in the log, and that was all.
Nobody reads a nightly log unless something sends them there, logs
expire after 90 days, and a red scheduled run notifies only whoever
last edited the cron line. A bug the soak found could sit unseen.

The run also stopped at the first failing seed of each sweep, so a run
could not say whether one seed failed or forty.

## Decision

`cargo xtask dst --file-issues` (the nightly workflow passes it) turns
every failing seed into a GitHub issue, then still fails the job.

```mermaid
flowchart TD
    sweep["cargo test --release --test dst sweep<br/>HORTON_DST_KEEP_GOING=1"] -->|log| log[target/dst.log]
    sweep -->|passed| done((green))
    log --> parse["gates::dst_failures:<br/>one report per failing seed"]
    parse --> group["group by signature:<br/>first panic line, numbers as #"]
    group --> open{"an open `dst` issue names<br/>a seed or the signature?"}
    open -->|yes| comment[comment: seeds, run, replay]
    open -->|no| file["file an issue: seed, run, replay,<br/>plan, failure, trace (first 3 groups)"]
    parse -->|no report| noreport[file or comment on<br/>'failed without a seed report']
    comment --> red((job red))
    file --> red
    noreport --> red
```

- **The harness keeps going.** With `HORTON_DST_KEEP_GOING` set, a
  sweep runs every seed, collects the failures and fails once at the
  end. Each failing seed prints one self-contained report, from
  `DST seed <seed> failed: <plan>` to `DST end of seed <seed>`, with the
  panic message, the replay command and the last events. One
  `eprintln!` writes it, so the four sweeps running at once cannot
  interleave lines into it.
- **The xtask parses the log.** The sweep's stdout and stderr go to
  the terminal and to `target/dst.log`. `gates::dst_failures` reads the
  reports back; a report cut short (the process died mid-print) is
  skipped. Parsing is a pure function with unit tests, per ADR-0057.
- **One issue per distinct failure.** Fresh seeds every night mean a
  seed almost never fails twice, so matching on the seed alone would
  file the same bug every night. A failure's *signature* is its first
  panic line with every run of digits (and `0x` hex) replaced by `#`:
  `compact_step: CorruptBlock { id: 102 }` and `{ id: 424 }` are one
  signature. Seeds of a run that share a signature go into one issue.
  Each issue carries its signature in a hidden
  `<!-- dst-signature: … -->` line.
- **Open issues are reused.** Before filing, the xtask lists the open
  issues labelled `dst`. If one's title names a failing seed, or its
  body carries the signature, it gets a comment with the seeds, the run
  link and a replay command instead of a new issue. A closed issue is
  never reused: a failure after the fix is news.
- **At most three new issues a run.** A change that breaks many
  signatures at once is still most likely one bug. The first three
  groups get issues, and each lists the seeds of the rest.
- **An issue holds what a fix needs.** The title names the seed and
  the first panic line. The body has the run link, the replay command,
  the plan, the failure, and the trace (its newest lines, cut to fit
  GitHub's 65,536-character body limit), plus the CLAUDE.md reminder
  that a fix also gets a focused regression test.
- **A failure with no report** (a build error, a crash outside a seed)
  files or comments on one issue titled "DST nightly run failed without
  a seed report".
- **The job still goes red** after filing, and a filing error fails it
  too, so the failure is never only an issue.

The workflow grants `issues: write` and passes `GH_TOKEN`; the xtask
calls the REST API through `gh api`, which GitHub's runners carry. A
manual run can switch filing off with the `file_issues` input; the
scheduled run always files. Without `--file-issues`, `cargo xtask dst`
behaves as before.

## Consequences

- A soak failure reaches the issue list with everything needed to
  reproduce it, and a recurring bug collects comments on one issue
  instead of opening a new one each night.
- The signature is a heuristic. Two bugs with the same words in their
  first panic line share an issue; one bug that fails at different
  checks (a read mismatch on one seed, `CorruptBlock` from a compaction
  on another) files up to three issues. Both are cheap to fix by hand:
  close the duplicate, or split the issue.
- A hang is not a failure the xtask sees: the workflow's 60-minute
  timeout kills it before it can file. The harness already fails a
  future that never finishes (`POLL_LIMIT` polls) as a seed failure, so
  only a loop inside a single poll can hang the run.
- Closing an issue re-arms filing for its signature, so an issue should
  close only once a regression test pins the fix.

## References

- ADR-0057 (CI jobs in the xtask), ADR-0058 (the simulator).
- `xtask/src/dst.rs`, `xtask/src/gates.rs` (`dst_failures`,
  `dst_signature`, `dst_issue_*`), `tests/dst.rs` (`try_seed`,
  `HORTON_DST_KEEP_GOING`), `.github/workflows/dst.yml`.
- SPEC §8 (testing).
