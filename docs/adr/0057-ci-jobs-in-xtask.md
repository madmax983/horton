# ADR-0057: Every CI job's steps live in a `cargo xtask` built on smop

Status: Accepted (2026-12-11)

## Context

CI's steps were shell: about 160 lines of bash inside
`.github/workflows/ci.yml` (the kvstore command-line checks, the
two-opener race, the ground station's SIGKILL loop, the review-finding
gate), a Python one-liner and a `curl` in `release.yml`, the esptool
steps in `xtensa.yml`, plus `xtensa-check.sh` and
`examples/ground_station/build.sh`. That has three costs:

- **Not runnable as CI runs it.** CLAUDE.md copied the commands out by
  hand and drifted from `ci.yml`; nothing checked the copy.
- **Not portable.** The kvstore job runs on Windows only because the
  workflow forces `shell: bash`. The board runbook is for Windows, where
  `build.sh` and `xtensa-check.sh` do not run.
- **Not checked.** Bash in YAML has no compiler, no clippy and no tests.
  A typo in a check that should fail (`test "$(kv get a)" = 1`) passes
  silently in other shells.

## Decision

- **`xtask/`, one subcommand per CI job**: `fmt`, `clippy`, `test
  [--release]`, `features`, `kvstore`, `ground-station [--no-browser]`,
  `wasm-build`, `miri`, `bench-build`, `msrv`, `package`,
  `xtensa-check`, `board`, `release`, and `ci`, which runs every job that
  needs only the pinned stable toolchain. `cargo xtask` is an alias in
  `.cargo/config.toml`.
- **Workflows only set up and call.** A job installs its toolchains,
  caches and Node, then runs `cargo xtask <job>`. What a job checks is
  in Rust; what it runs on is in YAML.
- **smop (`sh`, `fs`, `path`, `cli`, `json`, `script`) is the scripting
  layer**: command builders with echo, capture, exit codes, timeouts and
  background children; clap for the command line. `print` and `http` are
  left off: they pull in terminal and TLS stacks that every job would
  compile. The crates.io probe in `release` calls `curl`, as before.
- **The xtask is its own workspace**, like `examples/ground_station` and
  `xtensa-board`, not a member of a workspace at the root. The library
  stays a lone package: its build, `cargo test`, `cargo publish` and the
  1.88 MSRV check never resolve smop's dependency tree, and the nested
  crates need no `[workspace]` changes.
- **Toolchains are named, not inherited.** The xtask always builds on the
  pinned stable toolchain (miri's job builds it on nightly) and calls
  `cargo +nightly`, `cargo +<rust-version>` (read from `cargo metadata`)
  and `cargo +esp` (`HORTON_ESP_TOOLCHAIN`). The MSRV job no longer sets
  `RUSTUP_TOOLCHAIN=1.88`, which would build the xtask on 1.88 (smop
  needs 1.89). The xtensa jobs install the pinned toolchain too.
- **Pure checks are unit-tested** (`gates.rs`: the `#[ignore]` scan, the
  tag-version match, the DRAM segment check, the env dump parser); the
  `clippy` job runs them and lints the xtask at CI's level.
- `xtensa-check.sh` and `examples/ground_station/build.sh` are gone;
  `cargo xtask xtensa-check` keeps the script's environment variables
  (sourcing `ESP_EXPORT_SCRIPT` on Unix by dumping its environment), and
  `cargo xtask wasm-build` does what `build.sh` did.

## Consequences

- One command per job, the same locally and in CI, on Linux, macOS and
  Windows. CLAUDE.md's pre-push list is `cargo xtask ci` plus the jobs
  that need other toolchains.
- Every job compiles the xtask first (smop with these features is about
  a dozen small crates; rust-cache keeps `xtask/target`). The fmt job
  gains a cache for it.
- The kvstore checks are stricter than the bash: the two-opener race
  reads each put's stderr from memory instead of files, and the killed
  recorder loop fails if the recorder exits with an error before it is
  killed (bash ignored any failure with `|| true`).
- Outside the CI scope: `xtensa-smoke/run-smoke.sh` (local QEMU smoke,
  not run by CI), `push_main.py` (a maintainer helper) and the Node test
  scripts (tests, not glue) stay as they are.
- `xtask/` and `.cargo/` are not in the published package.

## References

- `xtask/src/` (one module per job group), `.github/workflows/`.
- ADR-0056 (board smoke image, DRAM check), issues 44 and 46 (kvstore
  checks).
