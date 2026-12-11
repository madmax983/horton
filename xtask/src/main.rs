//! horton's CI jobs, written in Rust on [`smop`] (ADR-0057).
//!
//! Each subcommand is one job of `.github/workflows/*.yml`, which only
//! installs toolchains and calls `cargo xtask <job>`. Run the same command
//! on your machine to run what CI runs. `cargo xtask ci` runs every job
//! that needs nothing but the pinned stable toolchain.

mod gates;
mod ground_station;
mod jobs;
mod kvstore;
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
    /// `cargo fmt --check` on the library and on this xtask.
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
            Job::Msrv => jobs::msrv(),
            Job::Package => jobs::package(),
            Job::XtensaCheck => xtensa::check(),
            Job::Board => xtensa::board(),
            Job::Release => release::job(),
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
