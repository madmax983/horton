### Fixed

- **The flight recorder starts again after a stop at any tick.** Its boot
  counter's `put` did not make room, so a stop that left the memtable or
  the WAL full (8 of the first 400 ticks) made every later start fail
  with `put: TableFull` or `put: WalFull`. Example only.

- **The dump viewer reports a damaged dump.** When a table block failed
  its check only in the integrity scan, the page showed no error, and
  kept the previous dump's "Intact" report under the new dump's name.
  Example only.
