# horton

A `no_std`, no-alloc, zero-dependency LSM-tree key-value store for
firmware. Start with `README.md` (what it is, sizing), `SPEC.md` (format
and protocol) and `docs/adr/` (why it is the way it is).

## How we work

- **One maintainer.** It is Mark and his agents; there is no one else to
  wait on. Do not ask permission to fix something that is broken.
- **Never let red sit.** A red CI job on a PR you are working on is the
  next thing you do, whether or not your change caused it. Fix it in the
  current PR and say so in the PR.
- **Trunk breakage gets fixed where you find it.** If `main` is red, carry
  the fix in your PR. Do not wait for a separate one.
- **Red does not merge.** A PR is done when every CI job is green.
- **Assume your change reaches further than you think.** Code behind a
  feature flag (`multiwriter`) or the `horton_loom` cfg and the separate crates
  (`examples/ground_station`, `xtensa-smoke`, `xtensa-board`, `xtask`) are not built by a plain
  `cargo clippy` or `cargo test`. Run `cargo xtask ci` (and the jobs below
  it) before you call anything clean.

## Before pushing: what CI runs

Every CI job is a subcommand of `cargo xtask` (`xtask/`, built on the
`smop` crate, ADR-0057); the workflows only install toolchains and call
it. Run the same commands from the repository root:

```sh
cargo xtask ci          # fmt, clippy, features (multiwriter + loom), test
                        # (debug and release), kvstore, bench-build, package
cargo xtask --help      # every job; each also runs on its own
```

The jobs that need more than the pinned stable toolchain:

```sh
rustup target add wasm32-unknown-unknown
cargo xtask ground-station        # wasm lint, record, build, Node tests and
                                  # Playwright (--no-browser to skip those)
cargo xtask dst                   # deterministic simulation over fresh seeds
                                  # (nightly in dst.yml; cargo test sweeps
                                  # fixed seeds)
cargo xtask miri                  # needs nightly with miri
cargo xtask msrv                  # needs the rust-version toolchain (1.88)
cargo xtask xtensa-check          # ESP fork: espup install --targets esp32s3
cargo xtask board                 # the ESP32-S3 firmware and its flash image
```

`clippy` also lints and unit-tests the xtask itself. A CI check belongs
in the xtask, not in workflow YAML: add it to the job's module in
`xtask/src/`, and give a pure check a unit test in `gates.rs`.

A failing `tests/dst.rs` seed prints its plan, its last events and a
replay command (`HORTON_DST_SEED=… cargo test --test dst replay --
--nocapture`). A bug a seed finds also gets a focused regression test:
seeds are tied to the harness and change meaning when it changes.
The nightly run (`cargo xtask dst --file-issues`, ADR-0059) files those
failures as GitHub issues labelled `dst`, one per distinct failure.
Close one only once a regression test pins the fix: an open issue
absorbs later failures with the same signature.

The kvstore (`examples/kvstore`) runs on Linux, macOS and Windows in CI.
Its `FileDevice` has `cfg(unix)` and `cfg(windows)` halves; only one of
them builds on your machine. Keep them in step.

The ESP32-S3 firmware (`xtensa-board/`, ADR-0056) builds only with the
ESP toolchain. `.github/workflows/xtensa.yml` runs `xtensa-check` and
`board` on pull requests that touch the port (or the xtask) and
publishes the flashable image; the board's workload runs on the host in
`tests/board_workload.rs`, which plain `cargo test` covers.

`xtask/src/` is the source of truth for what a job checks, and
`.github/workflows/` for where it runs. If this file disagrees, they win;
update this file.

## Changelog and ADR index

Parallel pull requests used to conflict in `CHANGELOG.md` and
`docs/adr/README.md` on every merge (ADR-0093). So a pull request edits
neither:

- Put the changelog entry in a new file, `changelog.d/<issue or ADR>-<slug>.md`
  (`changelog.d/README.md` has the shape).
- Put a new ADR's index text in its `Index:` line.
- `cargo xtask fmt` checks both, and that no two ADRs share a number.
- Preparing a release: run `cargo xtask fold-notes`, then rename
  `[Unreleased]` as before. The release job refuses a tag with notes left
  in `changelog.d/`.

## Rules the code keeps

- The library uses only `core`: no dependencies (except the optional,
  test-only `loom`, behind `--cfg horton_loom`), no `alloc`, `#![forbid(unsafe_code)]`, no panics.
  Every failure is an `Error` variant.
- Every architecture-review finding has a regression test in
  `tests/review_findings.rs`; CI fails if one is `#[ignore]`d.
- The on-disk format may change between minor versions before 1.0, but
  old images must be rejected, never misread.
- `examples/flight_recorder/format.rs` is shared with the ground station's
  two modules. Change the recorder's shape or archive format there, and
  all three follow.
