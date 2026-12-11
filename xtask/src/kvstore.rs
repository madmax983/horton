//! `kvstore`: the host key-value store, horton the way `LevelDB` is used, on
//! a real file, from many threads, killed mid-write. CI runs it on Linux,
//! macOS and Windows, since the file device is platform code.

use std::path::{Path, PathBuf};

use smop::prelude::*;
use smop::sh::{Captured, CommandBuilder};

use crate::run::{cargo, release_example, root, step};

/// Runs the whole job.
pub fn job() -> Result<()> {
    step("store unit tests", || {
        cargo()
            .args(["test", "--release", "--example", "kvstore"])
            .run()
    })?;
    step("build", || {
        cargo()
            .args(["build", "--release", "--example", "kvstore"])
            .run()
    })?;
    step("demo", || kv().arg("demo").run())?;
    step("command line", command_line)?;
    step(
        "bad input fails before the store writes (issue 46)",
        bad_input,
    )?;
    step("two openers at once (issue 44)", two_openers)?;
    step("crash test (fdatasync on)", || {
        kv().args(["crash", "25"]).run()
    })?;
    step(
        "crash test (no fdatasync, so more flushes and compactions per kill)",
        || kv().args(["--no-sync", "crash", "25"]).run(),
    )?;
    // Unsynced, as a smoke test: runners' fsync (F_FULLFSYNC on macOS) is
    // too slow to time here.
    step("benchmark", || {
        kv().args(["--no-sync", "bench", "--num", "30000"]).run()
    })
}

/// The built kvstore binary, run in the repository root.
fn kv() -> CommandBuilder {
    sh::cmd(release_example("kvstore")).dir(root()).echo()
}

/// The binary on one database file.
fn kv_on(db: &Path) -> CommandBuilder {
    kv().arg("--db").arg(db)
}

/// Runs and gets stdout; the command must succeed.
fn out(db: &Path, args: &[&str]) -> Result<String> {
    kv_on(db).args(args).output()
}

/// Runs and gets the result, whatever the exit code.
fn try_kv(db: &Path, args: &[&str]) -> Result<Captured> {
    kv_on(db).args(args).capture()
}

/// The scratch directory, with every `<name>*` file in it removed.
fn fresh(name: &str) -> Result<PathBuf> {
    let dir = root().join("target/kvstore");
    fs::create_dir_all(&dir)?;
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
        if path
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(name))
        {
            fs::remove(&path)?;
        }
    }
    Ok(dir.join(name))
}

/// Checks that a command printed exactly `want`.
fn expect(db: &Path, args: &[&str], want: &str) -> Result<()> {
    let got = out(db, args)?;
    ensure!(got == want, "kvstore {args:?}: want {want:?}, got {got:?}");
    Ok(())
}

/// Checks the exit code (2 is a usage error, 1 any other error) and that
/// stderr says `says`, when given.
fn fails(db: &Path, args: &[&str], code: u8, says: Option<&str>) -> Result<()> {
    let result = try_kv(db, args)?;
    ensure!(
        result.code() == code,
        "kvstore {args:?}: want exit code {code}, got {}\n{}",
        result.code(),
        result.stderr()
    );
    if let Some(says) = says {
        ensure!(
            result.stderr().contains(says),
            "kvstore {args:?}: stderr does not say {says:?}:\n{}",
            result.stderr()
        );
    }
    Ok(())
}

/// put, get, scan, del, delrange and compact through the command line.
fn command_line() -> Result<()> {
    let db = fresh("cli.db")?;
    out(&db, &["put", "hello", "world"])?;
    expect(&db, &["get", "hello"], "world")?;
    for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        out(&db, &["put", k, v])?;
    }
    expect(&db, &["scan", "a", "c"], "a = 1\nb = 2")?;
    expect(&db, &["scan", "--reverse", "--limit", "1"], "hello = world")?;
    out(&db, &["del", "hello"])?;
    ensure!(
        !try_kv(&db, &["get", "hello"])?.success(),
        "a deleted key is still found"
    );
    out(&db, &["delrange", "a", "c"])?;
    expect(&db, &["scan"], "c = 3")?;
    out(&db, &["compact"])?;
    expect(&db, &["scan"], "c = 3")
}

/// Bad input fails before the store writes anything (issue 46).
fn bad_input() -> Result<()> {
    let db = fresh("cli.db")?;
    out(&db, &["put", "c", "3"])?;
    fails(&db, &["put", "a", "1", "2"], 2, None)?;
    fails(&db, &["delrange", "c", "a"], 1, Some("swap the bounds"))?;
    fails(&db, &["scan", "c", "a"], 1, Some("swap the bounds"))?;
    expect(&db, &["scan"], "c = 3")?;

    // On a database that does not exist yet: no file is made.
    let bad = fresh("bad.db")?;
    fails(&bad, &["get"], 2, None)?;
    fails(&bad, &["delrange", "c", "a"], 1, None)?;
    ensure!(!bad.exists(), "a refused command made {}", bad.display());
    let result = try_kv(&bad, &["--size-mb", "8", "put", "a", "1"])?;
    ensure!(
        result.code() == 1 && says_size_floor(result.stderr()),
        "a too-small --size-mb: want exit 1 naming the floor, got {}:\n{}",
        result.code(),
        result.stderr()
    );
    let len = std::fs::metadata(&bad).map_or(0, |m| m.len());
    ensure!(len == 0, "a refused --size-mb wrote {len} bytes");
    out(&bad, &["put", "a", "1"])?;
    expect(&bad, &["get", "a"], "1")
}

/// Whether stderr names the size floor, as `--size-mb <n> or more`.
fn says_size_floor(stderr: &str) -> bool {
    stderr.split("--size-mb ").skip(1).any(|rest| {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        rest[digits..].starts_with(" or more")
    })
}

/// Pairs of puts at the same time. A put that exits 0 is in the store; a
/// put that fails gives the lock error. No pair at the same time is not a
/// failure: the unit tests check the lock without timing.
fn two_openers() -> Result<()> {
    let db = fresh("race.db")?;
    kv_on(&db)
        .args(["--size-mb", "128", "stats"])
        .quiet()
        .run()?;
    let mut refused = 0;
    for i in 1..=20 {
        let keys = [format!("a{i}"), format!("b{i}")];
        let children = keys
            .iter()
            .map(|key| {
                kv_on(&db)
                    .args(["put", key, "1"])
                    .quiet()
                    .keep_output()
                    .spawn()
            })
            .collect::<Result<Vec<_>>>()?;
        // Wait for both before any check: a check's own open would race
        // the other put for the lock.
        let puts = children
            .into_iter()
            .map(smop::sh::ChildProcess::wait_with_output)
            .collect::<Result<Vec<_>>>()?;
        for (key, put) in keys.iter().zip(puts) {
            if put.success() {
                expect(&db, &["get", key], "1")?;
            } else {
                ensure!(
                    put.stderr().contains("open already"),
                    "put {key} failed without the lock error:\n{}",
                    put.stderr()
                );
                refused += 1;
            }
        }
    }
    println!("{refused} of 40 puts refused by the lock");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::says_size_floor;

    #[test]
    fn size_floor_message() {
        assert!(says_size_floor("error: use --size-mb 16 or more"));
        assert!(!says_size_floor("error: use --size-mb or more"));
        assert!(!says_size_floor("error: too small"));
    }
}
