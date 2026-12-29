### Fixed

- **The live telemetry page no longer acknowledges frames it failed to
  store** (issue #144; the ground station example, not the library). When
  a write failed mid-stream, as when the browser ran out of storage, the
  logger went on to record and acknowledge the frames behind it, or the
  stream froze with its window full. The logger now records nothing after
  a failed frame, and starting the stream again restarts it and resends
  every unacknowledged frame. The error also names its cause.
