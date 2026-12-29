//! Release notes that parallel pull requests can write without conflicts
//! (ADR-0093). A pull request adds a file to `changelog.d/` and, for a
//! decision, an ADR with an `Index:` line. `check` holds both to a shape
//! that `fold` can read; `fold` moves them into `CHANGELOG.md` and the
//! ADR index when a release is prepared.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;

use smop::prelude::*;

use crate::run::root;

/// The sections an entry may go in, in the order a new one is placed.
const SECTIONS: [&str; 7] = [
    "Added",
    "Changed",
    "Deprecated",
    "Removed",
    "Fixed",
    "Security",
    "Documentation",
];

/// A changelog section and the entries under it.
type Entries = Vec<(&'static str, String)>;

/// Every fragment and ADR can be folded, and no two ADRs share a number.
pub fn check() -> Result<()> {
    for (path, text) in fragments()? {
        parse_fragment(&text).map_err(|e| anyhow!("{}: {e}", path.display()))?;
    }
    let index = std::fs::read_to_string(index_path())?;
    fold_index(&index, &adrs()?).map_err(|e| anyhow!("docs/adr: {e}"))?;
    Ok(())
}

/// Fails if a release would leave notes behind.
pub fn ensure_folded() -> Result<()> {
    let left = fragments()?.len();
    let index = std::fs::read_to_string(index_path())?;
    let folded = fold_index(&index, &adrs()?).map_err(|e| anyhow!("docs/adr: {e}"))?;
    ensure!(
        left == 0 && folded == index,
        "release notes are not folded ({left} file(s) in changelog.d/): run `cargo xtask fold-notes`"
    );
    Ok(())
}

/// Moves every fragment into `CHANGELOG.md`'s Unreleased section and lists
/// every new ADR in the index. Nothing is written unless all of it reads.
pub fn fold() -> Result<()> {
    let changelog_path = root().join("CHANGELOG.md");
    let mut changelog = std::fs::read_to_string(&changelog_path)?;
    let fragments = fragments()?;
    for (path, text) in &fragments {
        let entries = parse_fragment(text).map_err(|e| anyhow!("{}: {e}", path.display()))?;
        changelog =
            fold_changelog(&changelog, &entries).map_err(|e| anyhow!("CHANGELOG.md: {e}"))?;
    }
    let index = std::fs::read_to_string(index_path())?;
    let index = fold_index(&index, &adrs()?).map_err(|e| anyhow!("docs/adr: {e}"))?;

    std::fs::write(&changelog_path, changelog)?;
    std::fs::write(index_path(), index)?;
    for (path, _) in &fragments {
        std::fs::remove_file(path)?;
    }
    println!("folded {} changelog file(s)", fragments.len());
    Ok(())
}

fn index_path() -> PathBuf {
    root().join("docs/adr/README.md")
}

/// The Markdown files of `dir` but its README, sorted by name.
fn markdown_in(dir: &str) -> Result<Vec<(PathBuf, String)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(root().join(dir)).with_context(|| format!("reading {dir}"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "md") && !path.ends_with("README.md") {
            let text = std::fs::read_to_string(&path)?;
            out.push((path, text));
        }
    }
    out.sort();
    Ok(out)
}

fn fragments() -> Result<Vec<(PathBuf, String)>> {
    markdown_in("changelog.d")
}

/// Every ADR's file name and text.
fn adrs() -> Result<Vec<(String, String)>> {
    Ok(markdown_in("docs/adr")?
        .into_iter()
        .filter_map(|(path, text)| Some((path.file_name()?.to_str()?.to_owned(), text)))
        .collect())
}

/// A fragment's entries: `### <Section>` headings with a list under each.
fn parse_fragment(text: &str) -> Result<Entries, String> {
    let mut out: Entries = Vec::new();
    for line in text.lines().map(str::trim_end) {
        if let Some(name) = line.strip_prefix("### ") {
            let section = SECTIONS
                .into_iter()
                .find(|s| *s == name)
                .ok_or_else(|| format!("unknown section {name:?}; use one of {SECTIONS:?}"))?;
            out.push((section, String::new()));
        } else if line.starts_with('#') {
            return Err(format!(
                "only `### <Section>` headings are allowed: {line:?}"
            ));
        } else if let Some((_, body)) = out.last_mut() {
            if !body.is_empty() || !line.is_empty() {
                body.push_str(line);
                body.push('\n');
            }
        } else if !line.is_empty() {
            return Err("text before the first `### <Section>` heading".into());
        }
    }
    if out.is_empty() {
        return Err("no `### <Section>` heading".into());
    }
    for (section, body) in &mut out {
        body.truncate(body.trim_end().len());
        if !body.starts_with("- ") {
            return Err(format!("section {section} must start with a `- ` entry"));
        }
    }
    Ok(out)
}

/// `changelog` with `entries` at the end of their Unreleased sections.
fn fold_changelog(changelog: &str, entries: &Entries) -> Result<String, String> {
    const UNRELEASED: &str = "## [Unreleased]\n";
    let start = changelog
        .find(UNRELEASED)
        .ok_or("no `## [Unreleased]` heading")?
        + UNRELEASED.len();
    let end = changelog[start..]
        .find("\n## ")
        .map_or(changelog.len(), |i| start + i + 1);
    let mut body = changelog[start..end].trim_end().to_owned();
    for (section, entry) in entries {
        // The section's end: the next heading, or the end of Unreleased.
        // A section may appear twice; the last one takes the entry.
        let heading = format!("\n### {section}\n");
        if !body.is_empty() {
            body.push('\n');
        }
        let at = if let Some(i) = body.rfind(&heading) {
            let from = i + heading.len();
            body[from..].find("\n### ").map_or(body.len(), |n| from + n)
        } else {
            let rank = |name: &str| SECTIONS.iter().position(|s| *s == name);
            let at = body
                .match_indices("\n### ")
                .find(|(i, _)| rank(body[i + 5..].lines().next().unwrap_or("")) > rank(section))
                .map_or(body.len(), |(i, _)| i);
            body.insert_str(at, &heading);
            at + heading.len()
        };
        let (before, after) = body.split_at(at);
        body = format!("{}\n\n{entry}\n\n{}", before.trim_end(), after.trim_start());
        body.truncate(body.trim_end().len());
    }
    Ok(format!(
        "{}{body}\n\n{}",
        &changelog[..start],
        &changelog[end..]
    ))
}

/// The ADR index with a row for every ADR it does not list yet, taken from
/// the ADR's `Index:` line, in number order. An error if two ADRs share a
/// number or one is neither listed nor has the line.
fn fold_index(index: &str, adrs: &[(String, String)]) -> Result<String, String> {
    let is_row = |line: &str| line.starts_with("| [");
    let mut rows: BTreeMap<&str, String> = BTreeMap::new();
    for line in index.lines().filter(|l| is_row(l)) {
        let number = line[3..].split(']').next().unwrap_or("");
        if rows.insert(number, line.to_owned()).is_some() {
            return Err(format!("the index lists ADR-{number} twice"));
        }
    }
    let mut files: BTreeMap<&str, &str> = BTreeMap::new();
    for (name, text) in adrs {
        let number = name.split('-').next().unwrap_or("");
        if number.len() != 4 || !number.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("{name} does not start with a four-digit number"));
        }
        if let Some(other) = files.insert(number, name) {
            return Err(format!("{other} and {name} share a number"));
        }
        if rows.contains_key(number) {
            continue;
        }
        let summary = index_line(text)
            .ok_or_else(|| format!("{name} has no `Index:` line under its status"))?;
        if summary.replace("\\|", "").contains('|') {
            return Err(format!("{name}: write `|` as `\\|` in the `Index:` line"));
        }
        rows.insert(number, format!("| [{number}]({name}) | {summary} |"));
    }
    let table = rows.values().fold(String::new(), |mut out, row| {
        let _ = writeln!(out, "{row}");
        out
    });
    let mut out = String::with_capacity(index.len() + table.len());
    let mut placed = false;
    for line in index.lines() {
        if is_row(line) {
            if !placed {
                out.push_str(&table);
                placed = true;
            }
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    if placed {
        Ok(out)
    } else {
        Err("the index has no table rows".into())
    }
}

/// The text of an ADR's `Index:` paragraph, joined to one line. It counts
/// only in the header, before the first `## ` section.
fn index_line(adr: &str) -> Option<String> {
    let mut lines = adr
        .lines()
        .take_while(|l| !l.starts_with("## "))
        .skip_while(|l| !l.starts_with("Index: "));
    let mut out = lines.next()?.strip_prefix("Index: ")?.trim().to_owned();
    for line in lines.take_while(|l| !l.trim().is_empty()) {
        out.push(' ');
        out.push_str(line.trim());
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOG: &str = "# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- old fix\n\n\
                       ### Changed\n\n- old change\n\n## [0.1.0]\n\n### Fixed\n\n- shipped\n";

    fn entry(section: &'static str, text: &str) -> Entries {
        vec![(section, text.to_owned())]
    }

    #[test]
    fn a_fragment_is_sections_of_entries() {
        let got = parse_fragment("### Added\n\n- a\n  more\n\n- b\n\n### Fixed\n- c\n").unwrap();
        assert_eq!(
            got,
            vec![
                ("Added", "- a\n  more\n\n- b".to_owned()),
                ("Fixed", "- c".to_owned())
            ]
        );
    }

    #[test]
    fn a_fragment_that_cannot_fold_is_refused() {
        for bad in [
            "",
            "- no section\n",
            "### Fixes\n\n- typo\n",
            "### Fixed\n",
            "### Fixed\n\nprose\n",
            "## [Unreleased]\n\n### Fixed\n\n- x\n",
        ] {
            assert!(parse_fragment(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn an_entry_joins_the_end_of_its_unreleased_section() {
        assert_eq!(
            fold_changelog(LOG, &entry("Fixed", "- new")).unwrap(),
            LOG.replace("- old fix\n", "- old fix\n\n- new\n")
        );
        assert_eq!(
            fold_changelog(LOG, &entry("Changed", "- new")).unwrap(),
            LOG.replace("- old change\n", "- old change\n\n- new\n")
        );
    }

    #[test]
    fn a_missing_section_is_added_before_the_later_ones() {
        assert_eq!(
            fold_changelog(LOG, &entry("Added", "- new")).unwrap(),
            LOG.replace(
                "### Fixed\n\n- old",
                "### Added\n\n- new\n\n### Fixed\n\n- old"
            )
        );
        assert_eq!(
            fold_changelog(LOG, &entry("Security", "- new")).unwrap(),
            LOG.replace("- old change\n", "- old change\n\n### Security\n\n- new\n")
        );
    }

    #[test]
    fn an_empty_or_last_unreleased_section_takes_entries() {
        let empty = "## [Unreleased]\n\n## [0.1.0]\n\n- shipped\n";
        assert_eq!(
            fold_changelog(empty, &entry("Fixed", "- new")).unwrap(),
            "## [Unreleased]\n\n### Fixed\n\n- new\n\n## [0.1.0]\n\n- shipped\n"
        );
        let last = fold_changelog("## [Unreleased]\n", &entry("Fixed", "- new")).unwrap();
        assert!(last.starts_with("## [Unreleased]\n\n### Fixed\n\n- new\n"));
        assert!(fold_changelog("# Changelog\n", &entry("Fixed", "- new")).is_err());
    }

    const INDEX: &str = "# ADRs\n\n| ADR | Decision |\n|---|---|\n\
                         | [0001](0001-a.md) | A |\n| [0003](0003-c.md) | C |\n\n## Adding\n";

    fn adr(name: &str, text: &str) -> (String, String) {
        (name.to_owned(), text.to_owned())
    }

    #[test]
    fn a_new_adr_is_listed_in_number_order() {
        let adrs = [
            adr("0001-a.md", "# ADR-0001\n"),
            adr(
                "0002-b.md",
                "# ADR-0002\n\nStatus: Accepted\n\nIndex: B, on\ntwo lines\n\n## Context\n",
            ),
            adr("0003-c.md", "# ADR-0003\n"),
        ];
        let folded = fold_index(INDEX, &adrs).unwrap();
        assert_eq!(
            folded,
            INDEX.replace(
                "| [0003]",
                "| [0002](0002-b.md) | B, on two lines |\n| [0003]"
            )
        );
        assert_eq!(fold_index(&folded, &adrs).unwrap(), folded, "idempotent");
    }

    #[test]
    fn an_adr_that_cannot_be_listed_is_refused() {
        let with = |name: &str, text: &str| fold_index(INDEX, &[adr(name, text)]);
        assert!(with("0002-b.md", "# ADR-0002\n\n## Context\n").is_err());
        assert!(with("0002-b.md", "# B\n\n## Context\n\nIndex: late\n").is_err());
        assert!(with("0002-b.md", "Index: a | b\n").is_err());
        assert!(with("0002-b.md", "Index: a \\| b\n").is_ok());
        assert!(with("two-b.md", "Index: b\n").is_err());
        let twins = [
            adr("0002-b.md", "Index: b\n"),
            adr("0002-c.md", "Index: c\n"),
        ];
        assert!(fold_index(INDEX, &twins).unwrap_err().contains("share"));
    }
}
