//! The only I/O boundary: an async, poll-based block device trait.
//!
//! Poll-based rather than `async fn` in the trait so hosts can implement it
//! by hand without an executor or unstable features. Callers bridge with
//! [`core::future::poll_fn`] — still `core`-only.

use core::task::{Context, Poll};

/// How many times recovery (`Db::open`) reads a block that fails its
/// check before it believes the failure (ADR-0061, issue #112).
///
/// Recovery cannot tell a block that read wrong once (a bit flipped on the
/// bus during a brown-out) from a block a power cut tore: both fail their
/// CRC. A torn block fails every read, a glitch almost never repeats. So a
/// WAL block that reads as torn, a manifest copy that probes corrupt, and a
/// block that fails while it is replayed or decoded are read again, and the
/// first read that passes is taken. A read can only make a block fail its
/// check, never pass one it would fail (the CRC), so taking a passing read
/// is safe. A really torn block costs `RECOVERY_READS - 1` extra reads, and
/// only at open; nothing changes on the write path.
pub const RECOVERY_READS: usize = 3;

/// A fixed-block storage device. All I/O is whole blocks.
///
/// Implementors must guarantee that `buf.len() == Self::BLOCK` on every call
/// (the crate upholds this with a compile-time assertion); anything else is
/// a caller bug.
pub trait BlockDevice {
    /// The device's own error type, passed through as [`crate::Error::Device`].
    type Error;

    /// Block size in bytes (e.g. 4096). Must be at least 512.
    const BLOCK: usize;

    /// Reads block `id` into `buf`.
    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>>;

    /// Writes `buf` to block `id`.
    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>>;

    /// Makes all preceding writes durable.
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>>;
}
