//! `dst`: the deterministic simulation over fresh seeds (ADR-0058), and
//! the issues a nightly failure files (ADR-0059).

use smop::prelude::*;
use smop::serde_json::{self, Value};

use crate::gates::{self, DstFailure};
use crate::run::{cargo, root, step};

/// The label every issue this job files carries; a later run looks for an
/// open issue to reuse among these only.
const LABEL: &str = "dst";

/// The most new issues one run files. A change that breaks many seeds at
/// once is one bug far more often than many: the first few seeds get an
/// issue each, the rest are listed in them.
const MAX_NEW_ISSUES: usize = 3;

/// The title of the issue a failed run with no seed report files: a build
/// error, a crash outside a seed, or a report cut short.
const NO_REPORT_TITLE: &str = "DST nightly run failed without a seed report";

/// Runs the simulation over `seeds` seeds per sweep from `from`, in
/// release. `cargo test` already sweeps a fixed range; this explores new
/// seeds. A failure prints its seed and the command that replays it.
///
/// With `file_issues`, every seed runs even after one fails, and each
/// failing seed files a GitHub issue (or comments on the open one that
/// names it). The job still fails.
pub fn job(seeds: u64, from: Option<u64>, steps: u64, file_issues: bool) -> Result<()> {
    let from = from.unwrap_or_else(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        gates::fresh_seed(nanos)
    });
    let title = format!("dst: {seeds} seeds x 4 sweeps from {from:#x}, {steps} ops each");
    let sweep = cargo()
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
        .env("HORTON_DST_STEPS", steps.to_string());
    if !file_issues {
        return step(&title, || sweep.run());
    }

    let log_path = root().join("target/dst.log");
    if let Some(dir) = log_path.parent() {
        std::fs::create_dir_all(dir).context("creating target/")?;
    }
    let mut passed = false;
    step(&title, || {
        passed = sweep
            .env("HORTON_DST_KEEP_GOING", "1")
            .stderr_to_stdout()
            .log_stdout(&log_path)
            .status()?
            .success();
        Ok(())
    })?;
    if passed {
        return Ok(());
    }
    let log = std::fs::read_to_string(&log_path)
        .with_context(|| format!("reading {}", log_path.display()))?;
    let failures = gates::dst_failures(&log);
    step("dst: file issues", || file(&failures))?;
    if failures.is_empty() {
        bail!("dst: the sweep failed without a seed report (see the log above)");
    }
    let seeds: Vec<&str> = failures.iter().map(|f| f.seed.as_str()).collect();
    bail!("dst: {} seed(s) failed: {}", seeds.len(), seeds.join(", "))
}

/// Files or updates one issue per failing seed (or one for a failure with
/// no seed report).
fn file(failures: &[DstFailure]) -> Result<()> {
    let gh = Gh::from_env()?;
    gh.ensure_label();
    let open = gh.open_issues()?;
    let run_url = gh.run_url.clone();

    if failures.is_empty() {
        let body = format!(
            "The nightly deterministic simulation (`tests/dst.rs`, ADR-0058) failed, but \
             printed no seed report: a build error, a crash outside a seed, or a report cut \
             short.\n\n**Run:** {run_url}\n"
        );
        return open
            .iter()
            .find(|i| i.title == NO_REPORT_TITLE)
            .map_or_else(
                || gh.create(NO_REPORT_TITLE, &body),
                |i| gh.comment(i.number, &format!("Failed again: {run_url}")),
            );
    }

    // One issue per distinct failure: seeds that fail the same way,
    // numbers aside, are one bug far more often than several.
    let mut groups: Vec<(String, Vec<&DstFailure>)> = Vec::new();
    for f in failures {
        let sig = gates::dst_signature(f);
        match groups.iter_mut().find(|(s, _)| *s == sig) {
            Some((_, seeds)) => seeds.push(f),
            None => groups.push((sig, vec![f])),
        }
    }
    let mut new = Vec::new();
    for (_, group) in groups {
        let seen = open.iter().find(|i| {
            group
                .iter()
                .any(|f| gates::dst_issue_matches(&i.title, &i.body, f))
        });
        if let Some(issue) = seen {
            let seeds: Vec<String> = group.iter().map(|f| format!("`{}`", f.seed)).collect();
            let first = group[0].panic.lines().next().unwrap_or("failed");
            gh.comment(
                issue.number,
                &format!(
                    "Failed again on seed(s) {}: {run_url}\n\n```text\n{first}\n```\n\n\
                     Replay: `{}`",
                    seeds.join(", "),
                    group[0].replay
                ),
            )?;
        } else {
            new.push(group);
        }
    }
    let (filed, rest) = new.split_at(new.len().min(MAX_NEW_ISSUES));
    let others: Vec<String> = rest.iter().flatten().map(|f| f.seed.clone()).collect();
    for group in filed {
        let same: Vec<String> = group[1..].iter().map(|f| f.seed.clone()).collect();
        gh.create(
            &gates::dst_issue_title(group[0]),
            &gates::dst_issue_body(group[0], &run_url, &same, &others),
        )?;
    }
    Ok(())
}

/// An open issue with the label.
struct Issue {
    number: u64,
    title: String,
    body: String,
}

/// The GitHub REST API through `gh api`, for this run's repository.
struct Gh {
    repo: String,
    run_url: String,
}

impl Gh {
    /// The repository and run from the variables GitHub Actions sets. `gh`
    /// takes its token from `GH_TOKEN`.
    fn from_env() -> Result<Self> {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let repo = var("GITHUB_REPOSITORY")
            .context("--file-issues needs GITHUB_REPOSITORY (owner/name)")?;
        let server = var("GITHUB_SERVER_URL").unwrap_or_else(|| "https://github.com".into());
        let run_url = var("GITHUB_RUN_ID").map_or_else(
            || "(not run on GitHub Actions)".into(),
            |id| format!("{server}/{repo}/actions/runs/{id}"),
        );
        Ok(Self { repo, run_url })
    }

    /// Makes the label; it already existing is fine.
    fn ensure_label(&self) {
        let made = sh::cmd("gh")
            .args(["api", &format!("repos/{}/labels", self.repo)])
            .args(["-f", &format!("name={LABEL}"), "-f", "color=d93f0b"])
            .args([
                "-f",
                "description=Found by the nightly deterministic simulation",
            ])
            .quiet()
            .success();
        if !matches!(made, Ok(true)) {
            eprintln!("label {LABEL:?} not made (it most likely exists already)");
        }
    }

    /// The open issues with the label.
    fn open_issues(&self) -> Result<Vec<Issue>> {
        let mut out = Vec::new();
        for page in 1.. {
            let json = sh::cmd("gh")
                .args(["api", "-X", "GET", &format!("repos/{}/issues", self.repo)])
                .args(["-f", "state=open", "-f", &format!("labels={LABEL}")])
                .args(["-f", "per_page=100", "-f", &format!("page={page}")])
                .quiet()
                .output()?;
            let items: Value =
                serde_json::from_str(&json).context("gh api printed bad JSON for issues")?;
            let items = items
                .as_array()
                .context("the issues list is not an array")?;
            out.extend(items.iter().filter_map(|i| {
                // The issues endpoint lists pull requests too.
                if i.get("pull_request").is_some() {
                    return None;
                }
                Some(Issue {
                    number: i["number"].as_u64()?,
                    title: i["title"].as_str()?.to_owned(),
                    body: i["body"].as_str().unwrap_or_default().to_owned(),
                })
            }));
            if items.len() < 100 {
                break;
            }
        }
        Ok(out)
    }

    /// Files a new issue with the label.
    fn create(&self, title: &str, body: &str) -> Result<()> {
        let payload = serde_json::json!({ "title": title, "body": body, "labels": [LABEL] });
        let made = sh::cmd("gh")
            .args([
                "api",
                &format!("repos/{}/issues", self.repo),
                "--input",
                "-",
            ])
            .stdin(payload.to_string())
            .quiet()
            .output()?;
        let url = serde_json::from_str::<Value>(&made)
            .ok()
            .and_then(|v| v["html_url"].as_str().map(str::to_owned))
            .unwrap_or_default();
        println!("filed: {title} {url}");
        Ok(())
    }

    /// Comments on an open issue.
    fn comment(&self, number: u64, body: &str) -> Result<()> {
        let payload = serde_json::json!({ "body": body });
        sh::cmd("gh")
            .args([
                "api",
                &format!("repos/{}/issues/{number}/comments", self.repo),
                "--input",
                "-",
            ])
            .stdin(payload.to_string())
            .quiet()
            .run()?;
        println!("commented on #{number}");
        Ok(())
    }
}
