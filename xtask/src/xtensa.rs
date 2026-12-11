//! The ESP32-S3 port: the library's build gate for
//! `xtensa-esp32s3-none-elf` and the board smoke firmware (ADR-0056). Both
//! need the ESP Rust fork that `espup install --targets esp32s3` installs.
//!
//! Every machine-specific path is an environment variable:
//!
//! - `HORTON_ESP_TOOLCHAIN`: the rustup toolchain of the ESP fork.
//!   Default `esp`.
//! - `ESP_EXPORT_SCRIPT`: espup's environment script, whose variables the
//!   builds get (Unix only). Default `$HOME/export-esp.sh`. Skipped with a
//!   note when it does not exist: in CI the toolchain action set `PATH`.
//! - `HORTON_XTENSA_CARGO_HOME`: a private `CARGO_HOME` for the library's
//!   gate. Default `<root>/xtensa-smoke/.cargo-home`.
//! - `HORTON_XTENSA_OFFLINE`: `1` (default) passes `--offline` to the gate,
//!   which needs that `CARGO_HOME` to hold build-std's crates already. Set
//!   it to `0` on a fresh machine (CI does) so cargo can fetch them.

use smop::prelude::*;
use smop::sh::CommandBuilder;

use crate::gates;
use crate::run::{root, step};

const BOARD: &str = "xtensa-board";
const TARGET: &str = "xtensa-esp32s3-none-elf";

/// `xtensa-check`: the library compiles for the ESP32-S3 with core built
/// from source. The crate is `no_std` and depends on nothing but core, so
/// this is the whole port surface.
pub fn check() -> Result<()> {
    let cargo_home = std::env::var_os("HORTON_XTENSA_CARGO_HOME").map_or_else(
        || root().join("xtensa-smoke/.cargo-home"),
        std::path::PathBuf::from,
    );
    fs::create_dir_all(&cargo_home)?;
    let offline = std::env::var("HORTON_XTENSA_OFFLINE").map_or(true, |v| v != "0");
    step(&format!("cargo build --target {TARGET} --lib"), || {
        let mut build = esp_cargo(&root())?
            .args(["build", "-Z", "build-std=core", "--target", TARGET, "--lib"])
            .env("CARGO_HOME", &cargo_home);
        if offline {
            build = build.arg("--offline");
        }
        build.run()
    })?;
    println!("XTENSA OK: horton builds for {TARGET}");
    Ok(())
}

/// `board`: build the firmware, make the flashable image and check that it
/// loads data through DRAM, test the serial monitor's power-cut checker.
/// Leaves `horton-board.bin`, `horton-board.elf` and `image-info.txt` in
/// `xtensa-board/`, which CI publishes with `monitor.py`.
pub fn board() -> Result<()> {
    let dir = root().join(BOARD);
    step("build the firmware", || {
        esp_cargo(&dir)?.args(["build", "--release"]).run()
    })?;
    step("make the flash image", || {
        if !python()
            .args(["-m", "esptool", "version"])
            .quiet()
            .success()?
        {
            python()
                .args(["-m", "pip", "install", "--quiet", "esptool>=5,<6"])
                .run()?;
        }
        let elf = format!("target/{TARGET}/release/horton-board");
        python()
            .args(["-m", "esptool", "--chip", "esp32s3", "elf2image"])
            .args(["--flash-mode", "dio", "--flash-freq", "80m"])
            .args(["--flash-size", "4MB", "-o", "horton-board.bin", &elf])
            .run()?;
        fs::copy(dir.join(&elf), dir.join("horton-board.elf"))?;
        let info = python()
            .args(["-m", "esptool", "--chip", "esp32s3", "image-info"])
            .arg("horton-board.bin")
            .output()?;
        println!("{info}");
        fs::write_string(dir.join("image-info.txt"), &info)?;
        ensure!(
            gates::image_has_dram_segment(&info),
            "the image has no DRAM segment: byte-accessed data must load \
             through the data bus (ADR-0056)"
        );
        Ok(())
    })?;
    step("test the serial monitor's power-cut checker", || {
        python()
            .args(["-m", "unittest", "-v", "test_monitor"])
            .run()
    })
}

/// Python in the board directory.
fn python() -> CommandBuilder {
    let program = if cfg!(windows) { "python" } else { "python3" };
    sh::cmd(program).dir(root().join(BOARD)).echo()
}

/// `cargo +<esp toolchain>` in `dir`, with espup's environment and no
/// incremental builds (the ESP fork's incremental cache breaks build-std).
fn esp_cargo(dir: &std::path::Path) -> Result<CommandBuilder> {
    let toolchain = std::env::var("HORTON_ESP_TOOLCHAIN").unwrap_or_else(|_| "esp".to_owned());
    let mut cargo = sh::cmd("cargo")
        .arg(format!("+{toolchain}"))
        .dir(dir)
        .echo()
        .env("CARGO_INCREMENTAL", "0");
    for (key, value) in espup_env()? {
        cargo = cargo.env(key, value);
    }
    Ok(cargo)
}

/// The variables that espup's export script sets, read by sourcing it in
/// `sh` and dumping the environment. Empty when there is no script.
fn espup_env() -> Result<Vec<(String, String)>> {
    let script = std::env::var_os("ESP_EXPORT_SCRIPT").map_or_else(
        || path::home().join("export-esp.sh"),
        std::path::PathBuf::from,
    );
    if !script.exists() {
        eprintln!(
            "note: {} not found; assuming the ESP toolchain is already on PATH",
            script.display()
        );
        return Ok(Vec::new());
    }
    if cfg!(windows) {
        eprintln!("note: run espup's export script yourself on Windows; skipping it");
        return Ok(Vec::new());
    }
    let dump = sh::cmd("sh")
        .args(["-c", ". \"$0\" >/dev/null && env -0"])
        .arg(&script)
        .output_raw()?;
    ensure!(
        dump.status.success(),
        "sourcing {} failed: {}",
        script.display(),
        String::from_utf8_lossy(&dump.stderr)
    );
    Ok(gates::parse_env0(&dump.stdout))
}
