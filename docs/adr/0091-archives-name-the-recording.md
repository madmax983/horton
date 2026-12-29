# ADR-0091: The flight recorder's archive names the recording

Status: Accepted (2026-12-28)

Index: Each flight recorder recording has an id, stored on its flash and part of its objects' names, so a new flash never takes an old archive's objects for its own; an object found under a table's name is compared with the table before the table leaves the flash (issue #145). Example only

## Context

The flight recorder example archived a table as `tables/<table id>.hrt`
and skipped the upload when that name was already listed: "ids never
repeat, so the object is this table". That holds for one flash. A blank
flash numbers its tables from the start again, so a new chip, or `--fresh`
with an S3 prefix that an earlier run had used, met the old recording's
names. It dropped its own tables without uploading them (issue #145).

Uploading always would only move the loss: the new recording would
overwrite the old one's objects. Refusing a blank flash on a non-empty
archive loses nothing, but then `--fresh` cannot start over on the same
prefix, and two recorders sharing one still collide.

## Decision

- A **recording** is everything one flash holds from blank to erased. On
  a blank flash the recorder stores a new 64-bit id under `\xFFrec`,
  before the boot counter and the first frame. The id is the time in
  seconds and 32 random bits, so names sort by start time.
- Objects are named `tables/<recording, 16 hex digits>-<table id>.hrt`.
  `format.rs` defines the name; the object's bytes are unchanged.
- A name found in the archive at start is not trusted. Before the
  recorder commits such a table away it reads the object back and compares
  it with the table, byte for byte. If they differ, the recorder stops
  with the table still on flash.
- Verification counts only the flash's own recording. `restore` rebuilds
  each recording separately, because every one starts at tick 0.
- A flash that has booted without an id keeps the old names, so a
  recording made before this change finds its archive again. The live
  logger also keeps them: its archive is its own, and *reset* erases it
  together with the flash.

## Consequences

- Any number of recordings and recorders can share an archive.
- Two flashes with one name space (two from before this change, or a
  copied `flash.img`) stop at the first table that differs. Nothing is
  lost, but the second needs another archive to go on. The check covers
  objects listed when the recorder started: two copies of one image that
  run at the same time can still overwrite each other.
- The comparison costs one download, only for a table whose upload was
  cut before its commit.
- `--fresh` with S3 leaves the earlier recordings in the bucket. Deleting
  them is up to the user.

## References

- Issue #145; the tests in `examples/flight_recorder/recorder.rs`.
- `examples/flight_recorder/format.rs` (`Recording`, `ObjectName`).
