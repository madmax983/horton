//! `ground-station`: the flight recorder's horton compiled to wasm. The dump
//! viewer reads real recordings, and the live logger survives power cuts, a
//! killed Worker and a crashed tab. In Node, then in headless Chromium.

use std::time::Duration;

use smop::prelude::*;
use smop::sh::CommandError;

use crate::run::{cargo, cargo_in, clippy_in, release_example, root, step};

const GS: &str = "examples/ground_station";
const LIVE: &str = "examples/ground_station/live";

/// Runs the whole job. `browser` adds the Playwright tests, which install
/// Chromium.
pub fn job(browser: bool) -> Result<()> {
    for krate in [GS, LIVE] {
        step(&format!("fmt and clippy (wasm32): {krate}"), || {
            cargo_in(krate).args(["fmt", "--check"]).run()?;
            clippy_in(krate, &["--release", "--target", "wasm32-unknown-unknown"]).run()
        })?;
    }
    step("record a flight", || {
        cargo()
            .args(["run", "--release", "--example", "flight_recorder"])
            .args(["--", "--fresh", "--fast", "--ticks", "12000"])
            .run()
    })?;
    step("the recorder refuses to record zero ticks", zero_ticks)?;
    step("build the modules", wasm_build)?;
    step("read the recording", || {
        node(&[
            "examples/ground_station/test.mjs",
            "target/flight_recorder/flash.img",
            "--newest",
            "11999",
        ])
    })?;
    step("read a recording killed mid-write", killed_mid_write)?;
    step("live logger power-cut test", || {
        node(&[
            "examples/ground_station/live-test.mjs",
            "300",
            "--export",
            "target/live-export",
        ])
    })?;
    step(
        "the native recorder restores the live logger's archive",
        || {
            cargo()
                .args(["run", "--release", "--example", "flight_recorder"])
                .args(["--", "restore", "--dir", "target/live-export"])
                .run()
        },
    )?;
    if browser {
        step("browser tests", browser_tests)?;
    }
    Ok(())
}

/// Builds the two wasm modules into `web/`, where the pages and the tests
/// load them: `ground_station.wasm` (the dump viewer) and `live.wasm` (the
/// live logger). Copies the latest recording next to the page, for its
/// "Open the latest recording" button. Needs the `wasm32-unknown-unknown`
/// target.
pub fn wasm_build() -> Result<()> {
    let web = root().join(GS).join("web");
    for (krate, built, module) in [
        (GS, "horton_ground_station.wasm", "ground_station.wasm"),
        (LIVE, "horton_live_logger.wasm", "live.wasm"),
    ] {
        cargo_in(krate)
            .args(["build", "--release", "--target", "wasm32-unknown-unknown"])
            .run()?;
        let from = root()
            .join(krate)
            .join("target/wasm32-unknown-unknown/release")
            .join(built);
        let to = web.join(module);
        fs::copy(&from, &to)?;
        println!(
            "built web/{module} ({} bytes)",
            std::fs::metadata(&to)?.len()
        );
    }
    let img = root().join("target/flight_recorder/flash.img");
    if img.exists() {
        fs::copy(&img, web.join("flash.img"))?;
        println!("copied the latest recording to web/flash.img");
    }
    Ok(())
}

/// `--ticks 0` is a usage error (exit code 2), reported before `--fresh`
/// erases the recording.
fn zero_ticks() -> Result<()> {
    let image = root().join("target/flight_recorder/flash.img");
    let status = std::process::Command::new(release_example("flight_recorder"))
        .args(["--fresh", "--fast", "--ticks", "0"])
        .current_dir(root())
        .status()?;
    ensure!(
        status.code() == Some(2),
        "--ticks 0 ended with {status}, not a usage error"
    );
    ensure!(image.exists(), "--ticks 0 erased the recording");
    Ok(())
}

/// A paced recording, killed (SIGKILL) three times: each run resumes the
/// image the last one left. Then the viewer must read it.
fn killed_mid_write() -> Result<()> {
    let recorder = release_example("flight_recorder");
    for i in 1..=3 {
        let result = sh::cmd(&recorder)
            .args(["--dir", "target/gs-cut"])
            .dir(root())
            .echo()
            .timeout(Duration::from_millis(1000 + 100 * i))
            .run();
        if let Err(err) = result {
            // Being killed at the limit is the point; any other failure
            // is a recorder bug.
            let killed = err
                .chain()
                .find_map(|e| e.downcast_ref::<CommandError>())
                .is_some_and(CommandError::timed_out);
            if !killed {
                return Err(err);
            }
        }
    }
    node(&[
        "examples/ground_station/test.mjs",
        "target/gs-cut/flash.img",
    ])
}

/// Installs the pinned Playwright and Chromium, then runs both pages.
fn browser_tests() -> Result<()> {
    let dir = root().join(GS);
    let npm = |args: &[&str]| {
        sh::cmd(npm_program("npm"))
            .args(args)
            .dir(&dir)
            .echo()
            .run()
    };
    let npx = |args: &[&str]| {
        sh::cmd(npm_program("npx"))
            .args(args)
            .dir(&dir)
            .echo()
            .run()
    };
    npm(&["install", "--no-save", "playwright@1.56.1"])?;
    if crate::run::on_ci() {
        npx(&["playwright", "install", "--with-deps", "chromium"])?;
    } else {
        npx(&["playwright", "install", "chromium"])?;
    }
    for test in ["browser-test.mjs", "live-browser-test.mjs"] {
        sh::cmd("node").arg(test).dir(&dir).echo().run()?;
    }
    Ok(())
}

/// `node <args>` in the repository root.
fn node(args: &[&str]) -> Result<()> {
    sh::cmd("node").args(args).dir(root()).echo().run()
}

/// npm and npx are `.cmd` scripts on Windows.
fn npm_program(name: &str) -> String {
    if cfg!(windows) {
        format!("{name}.cmd")
    } else {
        name.to_owned()
    }
}
