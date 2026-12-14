//! Pure checks the jobs make on text, kept apart so they have unit tests.

use std::fmt::Write as _;
/// The `#[ignore` attribute lines of `tests/review_findings.rs`, as
/// `line: text`. Only attribute lines count: the module docs mention the
/// attribute.
pub fn ignored_tests(source: &str) -> Vec<String> {
    source
        .lines()
        .enumerate()
        .filter(|(_, line)| line.trim_start().starts_with("#[ignore"))
        .map(|(i, line)| format!("{}: {}", i + 1, line.trim()))
        .collect()
}

/// Whether a pushed tag (`GITHUB_REF_NAME`) names this package version.
pub fn tag_names_version(tag: &str, version: &str) -> bool {
    tag.strip_prefix('v') == Some(version)
}

/// Whether `esptool image-info` shows a segment on the data bus. The board
/// firmware's byte-accessed data must load through DRAM (ADR-0056).
pub fn image_has_dram_segment(image_info: &str) -> bool {
    image_info.contains("DRAM")
}

/// A seed from the command line: decimal, or hex after `0x`.
pub fn parse_seed(s: &str) -> Result<u64, String> {
    let s = s.trim();
    s.strip_prefix("0x")
        .map_or_else(|| s.parse(), |hex| u64::from_str_radix(hex, 16))
        .map_err(|e| format!("{s:?} is not a seed: {e}"))
}

/// A first seed for a fresh simulation sweep, from the clock's
/// nanoseconds: spread out (so two runs a second apart share no seeds)
/// and below `2^48`, so a sweep's seeds never wrap.
pub const fn fresh_seed(nanos: u128) -> u64 {
    // The low 64 bits carry all the variation a clock has.
    #[allow(clippy::cast_possible_truncation)]
    let n = nanos as u64;
    n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 16
}

/// One failing seed's report from `tests/dst.rs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DstFailure {
    /// The seed, as the report spells it (`0x…`).
    pub seed: String,
    /// The plan the seed drew (`Plan { … }`).
    pub plan: String,
    /// What failed: the panic message, possibly several lines.
    pub panic: String,
    /// The command that replays the seed.
    pub replay: String,
    /// The run's last events, oldest first.
    pub trace: String,
}

/// Every failing seed's report in a `cargo test --test dst` log. A
/// report runs from `DST seed <seed> failed: <plan>` to `DST end of seed
/// <seed>`; a report cut short is skipped.
pub fn dst_failures(log: &str) -> Vec<DstFailure> {
    let mut out = Vec::new();
    let mut lines = log.lines();
    while let Some(line) = lines.next() {
        let Some(rest) = line.trim_start().strip_prefix("DST seed ") else {
            continue;
        };
        let Some((seed, plan)) = rest.split_once(" failed: ") else {
            continue;
        };
        let end = format!("DST end of seed {seed}");
        let (mut panic, mut replay, mut trace) = (Vec::new(), String::new(), Vec::new());
        let mut in_trace = false;
        let mut ended = false;
        for line in lines.by_ref() {
            if line.trim() == end {
                ended = true;
                break;
            }
            if in_trace {
                trace.push(line.strip_prefix("    ").unwrap_or(line));
            } else if let Some(p) = line.strip_prefix("panic: ") {
                panic.push(p.trim());
            } else if let Some(r) = line.strip_prefix("replay: ") {
                r.trim().clone_into(&mut replay);
            } else if line.starts_with("last events") {
                in_trace = true;
            } else if !line.trim().is_empty() && replay.is_empty() {
                // A panic message's continuation lines.
                panic.push(line.trim());
            }
        }
        if ended {
            out.push(DstFailure {
                seed: seed.trim().to_owned(),
                plan: plan.trim().to_owned(),
                panic: panic.join("\n"),
                replay,
                trace: trace.join("\n"),
            });
        }
    }
    out
}

/// The title of the issue a failing seed files. It names the seed, which
/// is how a later run finds the issue already open.
pub fn dst_issue_title(f: &DstFailure) -> String {
    let first = f.panic.lines().next().unwrap_or("failed");
    let mut why: String = first.chars().take(90).collect();
    if why.len() < first.len() {
        why.push('…');
    }
    format!("DST seed {} fails: {why}", f.seed)
}

/// Whether an open issue titled `title` is already about `seed`.
pub fn dst_issue_names_seed(title: &str, seed: &str) -> bool {
    title
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|word| word.eq_ignore_ascii_case(seed))
}

/// What a failure looks like with its numbers taken out: the first line
/// of its panic, every run of digits (and a `0x` before one) made `#`. Two
/// fresh seeds that trip the same bug usually fail with the same words and
/// different keys, ids and sequence numbers, so this is how a nightly run
/// recognises a bug it filed before under another seed.
pub fn dst_signature(f: &DstFailure) -> String {
    let first = f.panic.lines().next().unwrap_or("").trim();
    let mut out = String::with_capacity(first.len());
    let mut chars = first.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '0' && chars.peek() == Some(&'x') {
            chars.next();
            while chars.next_if(char::is_ascii_hexdigit).is_some() {}
            out.push('#');
        } else if c.is_ascii_digit() {
            while chars.next_if(char::is_ascii_digit).is_some() {}
            out.push('#');
        } else {
            out.push(c);
        }
    }
    out
}

/// The hidden line an issue's body carries its failure's signature in.
pub fn dst_signature_marker(f: &DstFailure) -> String {
    format!(
        "<!-- dst-signature: {} -->",
        dst_signature(f).replace("--", "- -")
    )
}

/// Whether an open issue (its title and body) is already about `f`: its
/// title names the seed, or its body carries the same signature.
pub fn dst_issue_matches(title: &str, body: &str, f: &DstFailure) -> bool {
    dst_issue_names_seed(title, &f.seed) || body.contains(&dst_signature_marker(f))
}

/// The most of a panic message an issue quotes, in bytes. GitHub caps an
/// issue body at 65,536 characters; the replay command reproduces all of it.
const DST_PANIC_MAX: usize = 8_000;
/// The most of a trace an issue quotes, in bytes: its newest lines.
const DST_TRACE_MAX: usize = 40_000;

/// The first whole lines of `s` that fit in `max` bytes.
fn head_lines(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut out = String::new();
    for line in s.lines() {
        if out.len() + line.len() + 1 > max {
            break;
        }
        out.push_str(line);
        out.push('\n');
    }
    out.push_str("… (cut; the replay prints all of it)");
    out
}

/// The last whole lines of `s` that fit in `max` bytes.
fn tail_lines(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut kept = Vec::new();
    let mut len = 0;
    for line in s.lines().rev() {
        if len + line.len() + 1 > max {
            break;
        }
        len += line.len() + 1;
        kept.push(line);
    }
    kept.reverse();
    format!(
        "… (older events cut; the replay prints all of them)\n{}",
        kept.join("\n")
    )
}

/// The body of the issue a failing seed files. `same` are the other seeds
/// of the run that failed with the same signature; `others` are the seeds
/// that failed differently and were not filed.
pub fn dst_issue_body(f: &DstFailure, run_url: &str, same: &[String], others: &[String]) -> String {
    let mut body = format!(
        "The nightly deterministic simulation (`tests/dst.rs`, ADR-0058) failed on seed \
         `{seed}`.\n\n\
         **Run:** {run_url}\n\n\
         **Replay:**\n\n```sh\n{replay}\n```\n\n\
         **Plan:** `{plan}`\n\n\
         **Failure:**\n\n```text\n{panic}\n```\n\n\
         <details><summary>Last events, oldest first</summary>\n\n```text\n{trace}\n```\n\n</details>\n",
        seed = f.seed,
        replay = f.replay,
        plan = f.plan,
        panic = head_lines(&f.panic, DST_PANIC_MAX),
        trace = tail_lines(&f.trace, DST_TRACE_MAX),
    );
    if !same.is_empty() {
        let _ = writeln!(
            body,
            "\nThe same failure (numbers aside) also hit {} more seed(s): {}",
            same.len(),
            same.join(", ")
        );
    }
    if !others.is_empty() {
        let _ = writeln!(
            body,
            "\nThe same run also failed on {} more seed(s), not filed separately: {}",
            others.len(),
            others.join(", ")
        );
    }
    body.push_str(
        "\nA bug a seed finds also gets a focused regression test (CLAUDE.md): seeds are \
         tied to the harness and change meaning when it changes.\n",
    );
    body.push('\n');
    body.push_str(&dst_signature_marker(f));
    body.push('\n');
    body
}

/// Turns `env -0` output into pairs.
pub fn parse_env0(dump: &[u8]) -> Vec<(String, String)> {
    dump.split(|&b| b == 0)
        .filter_map(|entry| {
            let entry = String::from_utf8_lossy(entry);
            let (key, value) = entry.split_once('=')?;
            (!key.is_empty()).then(|| (key.to_owned(), value.to_owned()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignore_attributes_are_found_and_doc_mentions_are_not() {
        let src =
            "//! A finding is never `#[ignore]`d.\n#[test]\n  #[ignore = \"open\"]\nfn f() {}\n";
        assert_eq!(ignored_tests(src), vec!["3: #[ignore = \"open\"]"]);
        assert!(ignored_tests("#[test]\nfn g() {}\n").is_empty());
    }

    const DST_LOG: &str = "\
running 1 test
thread 'sweep_0' panicked at tests/dst/run.rs:942:5:
after reopen: key k01: store Err(..), model Some(..)

DST seed 0xd570004 failed: Plan { seed: 223805444, shape: Host }
panic: after reopen: key k01: store Err(..)
         with it: key k02
replay: HORTON_DST_SEED=0xd570004 HORTON_DST_STEPS=1500 cargo test --release --test dst replay -- --nocapture
last events, oldest first:
    power on; cut after Some(12) media writes
    > put k11 (83 B)
DST end of seed 0xd570004

DST seed 0xd570008 failed: Plan { seed: 9 }
panic: cut short
";

    #[test]
    fn dst_signatures_drop_numbers_only() {
        let f = |panic: &str| DstFailure {
            seed: "0x1".into(),
            plan: String::new(),
            panic: panic.into(),
            replay: String::new(),
            trace: String::new(),
        };
        assert_eq!(
            dst_signature(&f(
                "delete_range k19..k22: CorruptBlock { id: 297 } at 0xff1A\nx"
            )),
            "delete_range k#..k#: CorruptBlock { id: # } at #"
        );
        assert_ne!(
            dst_signature(&f("get: absent")),
            dst_signature(&f("get: value"))
        );
        assert_eq!(
            dst_signature_marker(&f("a --> b 1")),
            "<!-- dst-signature: a - -> b # -->"
        );
    }

    #[test]
    fn dst_issue_bodies_fit_github() {
        let f = DstFailure {
            seed: "0x1".into(),
            plan: "Plan".into(),
            panic: "boom\n".repeat(10_000),
            replay: "replay".into(),
            trace: (0..20_000).fold(String::new(), |mut t, i| {
                let _ = writeln!(t, "event {i}");
                t
            }),
        };
        let body = dst_issue_body(&f, "https://run", &[], &[]);
        assert!(body.chars().count() < 65_536, "{}", body.len());
        assert!(body.contains("event 19999"), "the newest events are kept");
        assert!(!body.contains("event 0\n"), "the oldest are cut");
        assert!(body.contains("boom\nboom"));
        assert!(body.contains("older events cut"));
        let short = dst_issue_body(
            &DstFailure {
                trace: "e".into(),
                panic: "p".into(),
                ..f
            },
            "u",
            &[],
            &[],
        );
        assert!(!short.contains("cut"));
    }

    #[test]
    fn dst_reports_are_parsed_whole_and_cut_ones_skipped() {
        let f = dst_failures(DST_LOG);
        assert_eq!(f.len(), 1);
        let f = &f[0];
        assert_eq!(f.seed, "0xd570004");
        assert_eq!(f.plan, "Plan { seed: 223805444, shape: Host }");
        assert_eq!(
            f.panic,
            "after reopen: key k01: store Err(..)\nwith it: key k02"
        );
        assert!(f.replay.starts_with("HORTON_DST_SEED=0xd570004 "));
        assert_eq!(
            f.trace,
            "power on; cut after Some(12) media writes\n> put k11 (83 B)"
        );
        assert!(dst_failures("all green\n").is_empty());
    }

    #[test]
    fn dst_issues_name_their_seed() {
        let f = &dst_failures(DST_LOG)[0];
        let title = dst_issue_title(f);
        assert_eq!(
            title,
            "DST seed 0xd570004 fails: after reopen: key k01: store Err(..)"
        );
        assert!(dst_issue_names_seed(&title, "0xd570004"));
        assert!(!dst_issue_names_seed(&title, "0xd57000"));
        assert!(!dst_issue_names_seed(
            "DST seed 0xd5700041 fails",
            "0xd570004"
        ));
        let body = dst_issue_body(f, "https://run", &["0x2".into()], &["0x1".into()]);
        assert!(body.contains(&f.replay) && body.contains("https://run"));
        assert!(body.contains("1 more seed(s), not filed separately: 0x1"));
        assert!(body.contains("also hit 1 more seed(s): 0x2"));
        assert!(dst_issue_matches(&title, &body, f));
        // Another seed that fails the same way, numbers aside, matches by
        // the signature in the body; one that fails differently does not.
        let twin = DstFailure {
            seed: "0x99".into(),
            panic: "after reopen: key k73: store Err(..)\nmore".into(),
            ..f.clone()
        };
        assert!(dst_issue_matches("DST seed 0xd570004 fails", &body, &twin));
        let other = DstFailure {
            panic: "compact_step: CorruptBlock { id: 4 }".into(),
            ..twin
        };
        assert!(!dst_issue_matches(
            "DST seed 0xd570004 fails",
            &body,
            &other
        ));
        let long = DstFailure {
            panic: "x".repeat(200),
            ..f.clone()
        };
        assert!(dst_issue_title(&long).ends_with('…'));
    }

    #[test]
    fn seeds_parse_in_decimal_and_hex() {
        assert_eq!(parse_seed("42"), Ok(42));
        assert_eq!(parse_seed("0xd570000"), Ok(0xD57_0000));
        assert_eq!(parse_seed(" 0x10 "), Ok(16));
        assert!(parse_seed("0xzz").is_err());
        assert!(parse_seed("seed").is_err());
    }

    #[test]
    fn fresh_seeds_differ_and_leave_room_for_a_sweep() {
        let a = fresh_seed(1_765_000_000_000_000_000);
        let b = fresh_seed(1_765_000_000_000_000_001);
        assert_ne!(a, b);
        assert!(a < 1 << 48 && b < 1 << 48);
    }

    #[test]
    fn the_tag_must_be_v_and_the_exact_version() {
        assert!(tag_names_version("v0.22.0", "0.22.0"));
        assert!(!tag_names_version("0.22.0", "0.22.0"));
        assert!(!tag_names_version("v0.22.1", "0.22.0"));
        assert!(!tag_names_version("v0.22.0-rc1", "0.22.0"));
    }

    #[test]
    fn dram_segment_check() {
        assert!(image_has_dram_segment(
            "2  0x00100  0x3fc88000  DRAM, BYTE_ACCESSIBLE"
        ));
        assert!(!image_has_dram_segment("1  0x01000  0x40370000  IRAM"));
    }

    #[test]
    fn env_dump_parses_values_with_equals_and_skips_junk() {
        let dump = b"PATH=/a:/b\0OPT=x=y\0\0=bad\0noequals\0";
        assert_eq!(
            parse_env0(dump),
            vec![
                ("PATH".to_owned(), "/a:/b".to_owned()),
                ("OPT".to_owned(), "x=y".to_owned())
            ]
        );
    }
}
