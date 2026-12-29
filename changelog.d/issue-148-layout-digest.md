### Changed

- **`open()` refuses a store written under another layout, every time**
  (issue #148, ADR-0086). After a change of `block`, `key_max`, `levels`,
  `tables_per_level`, the manifest copies or the device size, a store
  that had not flushed yet could open as empty, and one that had was
  refused at some moments and not at others. Every manifest copy now
  carries a digest of the layout, and a mismatch is the new
  `Error::LayoutChanged`: nothing is damaged or written, and the old
  settings still open the store. The first `open()` of a blank device now
  reads the manifest and WAL regions once and writes one manifest block.
- **The manifest format is `hrtman12`.** Images from v0.20 to v0.22 open
  and keep their data. Those versions refuse an image once this one has
  committed to it.
- `get` of a stored value longer than a lowered `val_max` returns
  `ValueTooLarge { len, max }`, not a `BufferTooSmall` that no buffer
  satisfied. The README now says that `val_max` may grow and must not
  shrink below a stored value (issue #148).

### Fixed

- **Two power cuts in a row, each inside a manifest commit, no longer
  lose acknowledged writes** (ADR-0086). After the reopen between them,
  the second commit reused the number of the torn first one, and blocks
  of both could pass as one manifest. Only shapes whose manifest spans
  several blocks were affected. Recovery now numbers past what a torn
  commit left.
