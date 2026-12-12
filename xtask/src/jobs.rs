//! The jobs that only drive cargo on the library.

use smop::prelude::*;

use crate::gates;
use crate::run::{self, cargo, cargo_in, clippy_in, root, step};

/// `fmt`: the library and this xtask are formatted.
pub fn fmt() -> Result<()> {
    step("cargo fmt --check (library)", || {
        cargo().args(["fmt", "--all", "--check"]).run()
    })?;
    step("cargo fmt --check (xtask)", || {
        cargo_in("xtask").args(["fmt", "--check"]).run()
    })
}

/// `clippy`: the library's lints and docs, then this xtask's lints and
/// unit tests.
pub fn clippy() -> Result<()> {
    step("clippy", || run::clippy(&["--all-targets"]).run())?;
    step("rustdoc (warnings are errors)", || {
        cargo()
            .args(["doc", "--no-deps"])
            .env("RUSTDOCFLAGS", "-D warnings")
            .run()
    })?;
    step("clippy (xtask)", || {
        clippy_in("xtask", &["--all-targets"]).run()
    })?;
    step("xtask unit tests", || cargo_in("xtask").arg("test").run())
}

/// `test`: the test suite, then the example that fits the profile.
pub fn test(release: bool) -> Result<()> {
    let profile: &[&str] = if release { &["--release"] } else { &[] };
    step(&format!("cargo test {}", profile.join(" ")), || {
        cargo().arg("test").args(profile).run()
    })?;
    if release {
        step("flight recorder power-cut test", || {
            cargo()
                .args(["run", "--release", "--example", "flight_recorder"])
                .args(["--", "torture", "300"])
                .run()
        })
    } else {
        step("quickstart example", || {
            cargo().args(["run", "--example", "quickstart"]).run()
        })?;
        step("no ignored review-finding tests", no_ignored_findings)
    }
}

/// Every architecture-review finding's regression test must run.
fn no_ignored_findings() -> Result<()> {
    let path = root().join("tests/review_findings.rs");
    if !path.exists() {
        return Ok(());
    }
    let ignored = gates::ignored_tests(&fs::read_string(&path)?);
    ensure!(
        ignored.is_empty(),
        "unfixed review findings remain in tests/review_findings.rs:\n{}",
        ignored.join("\n")
    );
    Ok(())
}

/// `features`: `multiwriter` and the loom models, which no other job builds.
pub fn features() -> Result<()> {
    let loom = "--cfg horton_loom";
    step("clippy (multiwriter)", || {
        run::clippy(&["--all-targets", "--features", "multiwriter"]).run()
    })?;
    step("clippy (loom)", || {
        run::clippy(&["--all-targets", "--features", "multiwriter"])
            .env("RUSTFLAGS", loom)
            .run()
    })?;
    step("rustdoc (multiwriter, warnings are errors)", || {
        cargo()
            .args(["doc", "--no-deps", "--features", "multiwriter"])
            .env("RUSTDOCFLAGS", "-D warnings")
            .run()
    })?;
    step("cargo test --features multiwriter", || {
        cargo().args(["test", "--features", "multiwriter"]).run()
    })?;
    step("loom models", || {
        cargo()
            .args(["test", "--release", "--features", "multiwriter"])
            .args(["--test", "loom_ring"])
            .env("RUSTFLAGS", loom)
            .run()
    })
}

/// `miri`: a fast subset (about 35 s of miri time). The full suite takes
/// too long for every push; `tests/compress.rs` alone takes about 6 minutes
/// because of its decoder fuzz, so it is left out.
pub fn miri() -> Result<()> {
    step("miri setup", || {
        cargo().args(["+nightly", "miri", "setup"]).run()
    })?;
    step("miri test", || {
        let mut command = cargo().args(["+nightly", "miri", "test"]);
        for test in ["crc", "wal", "memtable", "manifest", "write_batch", "slots"] {
            command = command.args(["--test", test]);
        }
        command.env("MIRIFLAGS", "-Zmiri-strict-provenance").run()
    })
}

/// `bench-build`: the benches compile.
pub fn bench_build() -> Result<()> {
    step("cargo build --release --benches", || {
        cargo().args(["build", "--release", "--benches"]).run()
    })
}

/// `msrv`: the library builds on its declared `rust-version`. Run with the
/// pinned toolchain; this calls `cargo +<rust-version>`, which must be
/// installed.
pub fn msrv() -> Result<()> {
    let msrv = run::package_field("rust_version")?;
    let plus = format!("+{msrv}");
    step(&format!("cargo {plus} check --lib"), || {
        cargo().args([plus.as_str(), "check", "--lib"]).run()
    })?;
    step(
        &format!("cargo {plus} check --lib --features multiwriter"),
        || {
            cargo()
                .args([plus.as_str(), "check", "--lib", "--features", "multiwriter"])
                .run()
        },
    )
}

/// `package`: what crates.io gets builds from its own tarball.
pub fn package() -> Result<()> {
    step("cargo publish --dry-run", || {
        cargo().args(["publish", "--dry-run"]).run()
    })
}

/// `dst`: the deterministic simulation (`tests/dst.rs`, ADR-0058) over
/// `seeds` seeds per sweep from `from`, in release. `cargo test` already
/// sweeps a fixed range; this explores new seeds. A failure prints its
/// seed and the command that replays it.
pub fn dst(seeds: u64, from: Option<u64>, steps: u64) -> Result<()> {
    let from = from.unwrap_or_else(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        gates::fresh_seed(nanos)
    });
    let title = format!("dst: {seeds} seeds x 4 sweeps from {from:#x}, {steps} ops each");
    step(&title, || {
        cargo()
            .args([
                "test",
                "--release",
                "--test",
                "dst",
                "sweep",
                "--",
                "--nocapture",
            ])
            .env("HORTON_DST_SEEDS", seeds.to_string())
            .env("HORTON_DST_FROM", format!("{from:#x}"))
            .env("HORTON_DST_STEPS", steps.to_string())
            .run()
    })
}

/// `ci`: every job that needs only the pinned stable toolchain.
pub fn ci() -> Result<()> {
    fmt()?;
    clippy()?;
    features()?;
    test(false)?;
    test(true)?;
    crate::kvstore::job()?;
    bench_build()?;
    package()?;
    println!("every stable-toolchain CI job passed");
    Ok(())
}
