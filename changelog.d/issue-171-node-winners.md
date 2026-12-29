### Fixed

- **`get` and a scan could return different values for a key that two
  nodes wrote** (issue #171, ADR-0094). It took a node whose older version
  carried the later seal wall, from a clock that stepped back or from a
  merge; the winner then depended on the order the tables were visited.
  Reads now take each node's newest version first and compare those, and
  `archive_commit` refuses a table that holds back its node's older
  version from outranking another node's tombstone. Keys with one writer
  read as before. Format unchanged.
