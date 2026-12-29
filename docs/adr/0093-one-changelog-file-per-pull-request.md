# ADR-0093: One changelog file per pull request

Status: Accepted (2026-12-29)

Index: A pull request adds a file to `changelog.d/` and an `Index:` line to its ADR instead of editing `CHANGELOG.md` and this table; `cargo xtask fold-notes` folds both in at release, so parallel pull requests no longer conflict there

## Context

Work on horton runs as many pull requests at once. Nearly every one adds
an entry at the top of `CHANGELOG.md`, and most add a row at the end of
the ADR index. Both are insertions at the same place, so each merge put
the other open pull requests in conflict. On 2026-12-28 fifteen were
open: after two merges, twelve branches had to merge `main` again and run
all of CI again, though few of them touched the same code.

Git's `merge=union` attribute would resolve these in a local merge, but
GitHub does not use `.gitattributes` merge settings when it decides
whether a pull request conflicts or when it merges one
([discussion 9288](https://github.com/orgs/community/discussions/9288)).
It also joins lines blindly, which can interleave two entries.

## Decision

- A pull request does not edit `CHANGELOG.md`. It adds a file to
  `changelog.d/` with its entries under `### <Section>` headings.
- A pull request does not edit the ADR index. A new ADR carries its
  row's text in an `Index:` line above its first section.
- `cargo xtask fold-notes`, run when a release is prepared, appends the
  entries to the Unreleased sections, deletes the files, and adds the
  missing index rows in number order.
- `cargo xtask fmt` fails on a file or an ADR that would not fold, and on
  two ADRs with one number. `cargo xtask release` fails if anything is
  left to fold.

## Consequences

- Two pull requests conflict only where they change the same code or
  prose.
- Between releases the changelog and the index lag. What is new is in
  `changelog.d/` and in the directory listing of `docs/adr/`.
- Two pull requests that pick the same ADR number no longer conflict in
  the index. Each passes alone; the check fails once the second has
  `main` merged in, or on `main` itself. Look at the open pull requests
  before picking a number.
- An existing index row is not updated from the ADR's `Index:` line. Edit
  the row when a record's status changes, as before.
- `SPEC.md` and `README.md` are still shared; edits near each other there
  still conflict.

## References

- `xtask/src/notes.rs`, `changelog.d/README.md`, ADR-0057.
