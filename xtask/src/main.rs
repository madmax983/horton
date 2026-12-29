//! horton's CI jobs, written in Rust on [`smop`] (ADR-0057).
//!
//! Each subcommand is one job of `.github/workflows/*.yml`, which only
//! installs toolchains and calls `cargo xtask <job>`. Run the same command
//! on your machine to run what CI runs. `cargo xtask ci` runs every job
//! that needs nothing but the pinned stable toolchain.

mod dst;
mod gates;
mod ground_station;
mod jobs;
mod kvstore;
mod notes;
mod release;
mod run;
mod xtensa;

use smop::prelude::*;

/// horton's CI jobs. Run from the repository root.
#[derive(Parser)]
#[command(name = "xtask", bin_name = "cargo xtask", about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    job: Job,
}

/// One CI job each. The names match the job names in `ci.yml`.
#[derive(Subcommand)]
enum Job {
    /// `cargo fmt --check` on the library and on this xtask, and the shape
    /// of the changelog files and ADRs (ADR-0093).
    Fmt,
    /// Clippy (pedantic, nursery) and rustdoc with warnings as errors; also
    /// lints and unit-tests this xtask.
    Clippy,
    /// `cargo test`, then the quickstart (debug) or the flight recorder's
    /// power-cut torture (`--release`).
    Test {
        /// Build and test with `--release`.
        #[arg(long)]
        release: bool,
    },
    /// The default-off `multiwriter` feature and the loom models.
    Features,
    /// The host key-value store: unit tests, the command line, two openers
    /// at once, crash tests and a benchmark.
    Kvstore,
    /// The wasm ground station: lint, record, build, Node and browser tests.
    GroundStation {
        /// Skip the Playwright browser tests (they install Chromium).
        #[arg(long)]
        no_browser: bool,
    },
    /// Build the ground station's two wasm modules into its `web/`.
    WasmBuild,
    /// A fast subset of the tests under miri (needs the nightly toolchain).
    Miri,
    /// `cargo build --release --benches`.
    BenchBuild,
    /// Deterministic simulation testing over fresh seeds (ADR-0058). The
    /// test suite sweeps fixed seeds; this soaks new ones.
    Dst {
        /// Seeds per sweep (the suite runs four sweeps at once).
        #[arg(long, default_value_t = 250)]
        seeds: u64,
        /// First seed, decimal or `0x` hex. Default: drawn from the clock
        /// and printed, so a failure names a seed to replay.
        #[arg(long, value_parser = gates::parse_seed)]
        from: Option<u64>,
        /// Writer ops per seed.
        #[arg(long, default_value_t = 1500)]
        steps: u64,
        /// Run every seed even after one fails, then file a GitHub issue
        /// per failing seed (or comment on the open one that names it).
        /// Needs `gh` and `GITHUB_REPOSITORY`; the nightly workflow sets it.
        #[arg(long)]
        file_issues: bool,
    },
    /// The library builds on its declared `rust-version`.
    Msrv,
    /// `cargo publish --dry-run`: the package builds from its own tarball.
    Package,
    /// The library compiles for `xtensa-esp32s3-none-elf` (ESP toolchain).
    XtensaCheck,
    /// Build the ESP32-S3 board smoke firmware and its flashable image.
    Board,
    /// Publish the tagged version to crates.io (CI, on a `v*` tag).
    Release,
    /// Move the `changelog.d/` files into `CHANGELOG.md` and list new ADRs
    /// in the index. Run it when preparing a release (ADR-0093).
    FoldNotes,
    /// Every job that needs only the pinned stable toolchain: fmt, clippy,
    /// features, test (debug and release), kvstore, bench-build, package.
    Ci,
}

fn main() {
    script::main(|| {
        let cli = Cli::parse();
        match cli.job {
            Job::Fmt => jobs::fmt(),
            Job::Clippy => jobs::clippy(),
            Job::Test { release } => jobs::test(release),
            Job::Features => jobs::features(),
            Job::Kvstore => kvstore::job(),
            Job::GroundStation { no_browser } => ground_station::job(!no_browser),
            Job::WasmBuild => ground_station::wasm_build(),
            Job::Miri => jobs::miri(),
            Job::BenchBuild => jobs::bench_build(),
            Job::Dst {
                seeds,
                from,
                steps,
                file_issues,
            } => dst::job(seeds, from, steps, file_issues),
            Job::Msrv => jobs::msrv(),
            Job::Package => jobs::package(),
            Job::XtensaCheck => xtensa::check(),
            Job::Board => xtensa::board(),
            Job::Release => release::job(),
            Job::FoldNotes => notes::fold(),
            Job::Ci => jobs::ci(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use smop::cli::clap::CommandFactory;

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }
}
