//! `release`: publish the tagged version to crates.io. CI runs it when a
//! `vX.Y.Z` tag is pushed; it needs `CARGO_REGISTRY_TOKEN`.

use smop::prelude::*;

use crate::gates;
use crate::run::{cargo, package_field, step};

/// Checks the tag and that the release notes are folded, tests, then publishes unless the version is already on
/// crates.io (published by hand, or by an earlier run of this tag), which
/// is not an error.
pub fn job() -> Result<()> {
    let version = package_field("version")?;
    let tag = std::env::var("GITHUB_REF_NAME")
        .context("GITHUB_REF_NAME is not set: run this from the release workflow")?;
    if !gates::tag_names_version(&tag, &version) {
        println!("::error::tag {tag} is not v{version}");
        bail!("tag {tag} is not v{version}");
    }
    crate::notes::ensure_folded()?;
    step("cargo test --release", || {
        cargo().args(["test", "--release"]).run()
    })?;
    if on_crates_io(&version)? {
        println!("::notice::horton {version} is already on crates.io; skipping cargo publish");
        return Ok(());
    }
    step("cargo publish", || cargo().arg("publish").run())
}

/// Whether crates.io has this version of horton.
fn on_crates_io(version: &str) -> Result<bool> {
    let code = sh::cmd("curl")
        .args(["-s", "-o", "/dev/null", "-w", "%{http_code}"])
        .args(["-A", "horton-release (github.com/madmax983/horton)"])
        .arg(format!("https://crates.io/api/v1/crates/horton/{version}"))
        .output()?;
    println!("crates.io answered {code} for horton {version}");
    Ok(code == "200")
}
