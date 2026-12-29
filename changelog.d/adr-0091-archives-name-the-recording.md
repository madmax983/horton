### Fixed

- **The flight recorder no longer drops tables when a new flash meets an
  old archive** (issue #145, ADR-0091). A blank flash (a new chip, or
  `--fresh` with a used S3 prefix) numbers its tables from the start
  again, and the recorder took the old recording's objects for its own.
  Each recording now has an id, stored on its flash and part of its
  objects' names; an object found under a table's name is compared with
  the table before the table leaves the flash; and `restore` rebuilds
  each recording in the archive. Example only.
