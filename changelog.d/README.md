# Changelog entries not released yet

Each pull request with something to say in the changelog adds one file
here and leaves [`CHANGELOG.md`](../CHANGELOG.md) alone, so parallel pull
requests do not conflict
([ADR-0093](../docs/adr/0093-one-changelog-file-per-pull-request.md)).

Name it after the issue or ADR and the change, for example
`issue-133-lent-slots.md`. Write what goes in the changelog, under the
section it goes in:

```markdown
### Fixed

- **What was wrong, in one sentence** (issue #133, ADR-0069). What it
  did, and what happens now. Format unchanged.
```

Sections: `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`,
`Security`, `Documentation`. A file may have more than one.

`cargo xtask fmt` checks the files. `cargo xtask fold-notes` moves them
into `CHANGELOG.md` when a release is prepared.
