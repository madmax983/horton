//! What every job shares: where the repository is, how cargo is called,
//! and how steps show up in the CI log.

use std::path::{Path, PathBuf};

use smop::prelude::*;
use smop::sh::CommandBuilder;

/// The lint level CI holds every crate to.
pub const LINTS: [&str; 6] = [
    "-D",
    "warnings",
    "-W",
    "clippy::pedantic",
    "-W",
    "clippy::nursery",
];

/// The repository root (this crate lives in `<root>/xtask`).
pub fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

/// `cargo` from `PATH` (the rustup proxy, so `+toolchain` and
/// `rust-toolchain.toml` work), run in the repository root, echoed.
pub fn cargo() -> CommandBuilder {
    sh::cmd("cargo").dir(root()).echo()
}

/// `cargo` run in `dir` (relative to the root), for the crates that are not
/// the library: the ground station, the board firmware, this xtask.
pub fn cargo_in(dir: &str) -> CommandBuilder {
    sh::cmd("cargo").dir(root().join(dir)).echo()
}

/// `cargo clippy <args> -- <LINTS>`.
pub fn clippy(args: &[&str]) -> CommandBuilder {
    cargo().arg("clippy").args(args).arg("--").args(LINTS)
}

/// The same, in another crate's directory.
pub fn clippy_in(dir: &str, args: &[&str]) -> CommandBuilder {
    cargo_in(dir).arg("clippy").args(args).arg("--").args(LINTS)
}

/// True on GitHub Actions.
pub fn on_ci() -> bool {
    std::env::var_os("GITHUB_ACTIONS").is_some()
}

/// Runs one named step. On GitHub Actions the step's output folds into a
/// group; a failed step's error names it.
pub fn step(name: &str, f: impl FnOnce() -> Result<()>) -> Result<()> {
    if on_ci() {
        println!("::group::{name}");
    } else {
        eprintln!("==> {name}");
    }
    let result = f().with_context(|| format!("step failed: {name}"));
    if on_ci() {
        println!("::endgroup::");
    }
    result
}

/// The path of an example binary that cargo built with `--release`.
pub fn release_example(name: &str) -> PathBuf {
    root()
        .join("target/release/examples")
        .join(format!("{name}{}", std::env::consts::EXE_SUFFIX))
}

/// A field of the library's package, from `cargo metadata` (for example
/// `version` or `rust_version`).
pub fn package_field(field: &str) -> Result<String> {
    let json = cargo()
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .quiet()
        .output()?;
    let meta: smop::serde_json::Value =
        smop::serde_json::from_str(&json).context("cargo metadata printed bad JSON")?;
    meta["packages"]
        .as_array()
        .and_then(|packages| packages.iter().find(|p| p["name"] == "horton"))
        .and_then(|p| p[field].as_str())
        .map(str::to_owned)
        .with_context(|| format!("cargo metadata has no horton.{field}"))
}
