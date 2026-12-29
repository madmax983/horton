### Fixed

- **The live logger's reset works with a second tab open** (issue #146).
  A second tab, refused the flash, still held the IndexedDB archive open:
  the page logged "erased the flash and the archive" with the archive
  still there, then hung until that tab closed. Only the logger that has
  the flash opens the archive now, and a reset reports the erase once it
  has happened. Example only.

- **`flight_recorder --ticks 0` is a usage error** (issue #146). It
  panicked in a debug build and printed tick 18446744073709551615 in a
  release build. Example only.
