//! Pure checks the jobs make on text, kept apart so they have unit tests.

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
