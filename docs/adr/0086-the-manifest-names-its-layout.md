# ADR-0086: The manifest names its layout, and `open()` refuses another

Status: Accepted (v0.23, 2026-12-28)

Index: Every manifest copy carries a digest of the layout (`hrtman12`), the first `open()` of a blank device commits one, and a store written under another layout is refused with `LayoutChanged` instead of opening empty or reading as corrupt (issue #148); `hrtman11` images still open

## Context

`block`, `key_max`, `levels`, `tables_per_level`, the manifest copies and
the device size decide where a store's data is. The README said that
changing one moves the layout. Nothing on the device said which layout
wrote it, so `open()` could only notice a change by tripping over it.

Snag's report of 2026-12-25 (issue #148, digest 2) counted how often it
does. Before the first flush, 7 of 17 changes opened a store of three
acknowledged keys as empty and 2 more returned one key of three: there
was no manifest at all, and the write-ahead log was not where the new
layout looked. After a flush, the same change was refused at some moments
and opened normally at others, depending on which copy the new layout
found. A store opened as empty takes new writes over the old data.

When it was refused, the error was `CorruptManifest`, whose remedy in the
README is to erase the store. The data was intact.

## Decision

- **A layout digest in every manifest copy (format `hrtman12`).** It is
  the CRC-32 of the block size, `KEY_MAX`, `LEVELS`, `TABLES`, the number
  of manifest copies, the first two copies' blocks and the WAL and table
  region bounds, after `Config::whole_device` is resolved. It takes the
  place of the body's level count (`nlevels`, which it covers), so a copy
  is as long as before and no shape's layout moves.
- **The first `open()` of a blank device commits a manifest**, to copy 0,
  after recovery and before it returns. The layout is on the device
  before the first write is acknowledged.
- **A mismatch is `Error::LayoutChanged`**, a new variant whose remedy is
  the old settings. One intact first block of a copy is enough proof. The
  refused open writes nothing.
- **No manifest is not yet an empty store.** When no copy is intact,
  `open()` reads its manifest copies and its WAL
  region for a first block with another digest, or one too long for this
  block size. That covers a power cut that tore copy 0, or came between
  its erase and its rewrite, just before the update, and a store written in larger blocks.
- **v0.20 to v0.22 images still open.** `hrtman11` differs only in that
  one field, so it is read, without a comparison. The next commits
  replace its copies. A manifest committed without a `Db`
  (`Manifest::commit_to`) has no layout to name and stays `hrtman11`.
- **`val_max` is not part of the layout.** It may be raised at any time.
  A stored value longer than a lowered `val_max` now fails `get` with
  `ValueTooLarge { len, max }`, as it already failed compaction, instead
  of `BufferTooSmall`, which no buffer satisfied (digest 1).

### Torn commits on both sides of a reopen

A deterministic-simulation seed that this change shifted (`0xd57011c`)
found an older bug. A power cut tore a manifest commit, and after the
reopen the next commit took the same number, on the same copy. When the
power failed there too, one block of each commit passed as one intact
copy: a manifest that was never committed, and acknowledged writes behind
its `wal_head` were gone. ADR-0058 had fixed this for a commit that fails
without a reopen. Recovery now reads the copy the next commit will
overwrite and numbers that commit above every block it finds there, by
skipping whole rounds of the copies.

### Alternatives

- *Store the fields, not a digest.* The error could name the setting.
  But the body would grow by about 60 bytes, and for some shapes the
  largest copy would then need one more block. That moves the WAL, so
  those stores would not open after the update.
- *A superblock of its own.* It costs a block and moves every layout.
- *Documentation only.* It leaves an acknowledged store opening as empty.

## Consequences

- The first `open()` of a blank device reads its manifest and WAL regions
  (about an eighth of a whole-device layout), writes one block and
  flushes the device. An `open()` of a store that holds a manifest writes no more
  than before, and reads one manifest copy more. A device that refuses writes can no longer be opened
  blank.
- An older build refuses an image (`CorruptManifest`) once this version
  has committed to it, so a firmware downgrade needs the data read out
  first.
- The comparison is strict: a hand-placed `Config` whose WAL region only
  grew, or a larger `key_max` that happened to need no more manifest
  blocks, opened before and is refused now. The old settings open it.
- What is still not caught: a `Config::new` that moves every manifest
  copy to blocks outside the store's old manifest and WAL regions (there
  is nothing to find where it looks); a v0.20 to v0.22 image until its
  copies have been rewritten, two commits for the default pair; and,
  after a torn or erased copy 0, an old second copy that lies outside the new
  layout's manifest and WAL regions, or that starts inside a larger block
  at an offset that is not a multiple of 512 (block sizes such as 768).
- In those cases `open()` takes the store for empty, as before, but now
  also writes its own manifest there, so the old settings are refused
  afterwards. For a v0.20 to v0.22 store, update horton first and change
  the layout in a later build.
- Two layouts share a digest by chance once in 2^32. The checks from
  before (table slots, key bounds) still run after the digest.

## References

- Issue #148 (Snag report, digests 1 and 2); `tests/changed_layout.rs`,
  `tests/manifest_commit_error.rs`.
- SPEC §4.5 (manifest), §6 (errors), §7 (region layout).
- ADR-0011 (multi-block manifest), ADR-0058 (failed commits), ADR-0061 (recovery rereads).
