//! The board smoke's workload: what `main.rs` runs on a real
//! ESP32-S3 against its SPI flash, kept free of registers so the host
//! can run it too (`tests/board_workload.rs` drives it over a simulated
//! NOR chip with power cuts).
//!
//! Every boot does the same four things (ADR-0056):
//!
//! 1. **Open** the database on flash and report what recovery found.
//! 2. **Verify** the record stream the previous boots wrote: every slot
//!    must hold exactly the value the model predicts from the highest
//!    record found, so a lost or resurrected write is a failure.
//! 3. **Suite**: put, get, overwrite, delete, range delete, snapshot
//!    reads, flush, a requested compaction, forward and reverse scans,
//!    then clean up. Prints `BOARD PASS` when all of it holds.
//! 4. **Stream**: `ops` more records, one durable `put` each, printing
//!    `ack <n>` after each returns. Cutting power while acks scroll is
//!    the power-loss test: the next boot's `recovered` must be at least
//!    the last ack the host saw (`monitor.py` checks it).
//!
//! It uses only `core` and horton, and no `unsafe`.

use core::fmt::Write;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use horton::profile::{Esp32S3Compaction, Esp32S3Db, Esp32S3RevScan, Esp32S3Scan};
use horton::{BlockDevice, Error, KeyBound, SealedTable, WriteBatch};

/// Records cycle through this many keys, so the live data stays bounded
/// however long the stream runs.
pub const SLOTS: u64 = 256;
/// Bytes per record value: the record number, then a pattern derived
/// from it, so a torn or misplaced value fails its own check.
pub const VAL_LEN: usize = 48;
/// The workload's own errors are reported in text, then this is returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Failed;

/// Microseconds since boot. The board reads the system timer; the host
/// passes anything monotonic.
pub type Clock = fn() -> u64;

/// What one boot found and did, for the host test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootSummary {
    /// The boot counter after this boot incremented it (1 on a fresh chip).
    pub boot: u32,
    /// The highest record number recovered, if any.
    pub recovered: Option<u64>,
    /// The highest record number acknowledged this boot, if any.
    pub last_ack: Option<u64>,
}

/// Drives `fut` to completion. horton's flash stack is always `Ready`,
/// so this spins only on a device that returns `Pending`.
pub fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        core::hint::spin_loop();
    }
}

/// Prints `BOARD FAIL: <message>` and returns [`Failed`].
macro_rules! fail {
    ($con:expr, $($arg:tt)*) => {{
        let _ = write!($con, "BOARD FAIL: ");
        let _ = writeln!($con, $($arg)*);
        return Err(Failed);
    }};
}

/// The key of record slot `slot`: `r/000` .. `r/255`.
#[must_use]
pub fn record_key(slot: u64) -> [u8; 5] {
    let d = |p: u64| b'0' + u8::try_from((slot / p) % 10).unwrap_or(0);
    [b'r', b'/', d(100), d(10), d(1)]
}

/// The value of record `n`: `n` little-endian, then a pattern of `n`.
#[must_use]
pub fn record_value(n: u64) -> [u8; VAL_LEN] {
    let mut v = [0u8; VAL_LEN];
    v[..8].copy_from_slice(&n.to_le_bytes());
    for (j, b) in v[8..].iter_mut().enumerate() {
        let j = j as u64;
        *b = (n.wrapping_mul(31).wrapping_add(j.wrapping_mul(7)) & 0xFF) as u8;
    }
    v
}

/// The record number a slot must hold when `max` is the highest record
/// written, or `None` when no record has reached it yet. Records are
/// written in order, record `n` to slot `n % SLOTS`.
#[must_use]
pub const fn expected_in_slot(slot: u64, max: Option<u64>) -> Option<u64> {
    match max {
        Some(m) if m >= slot => Some(m - (m - slot) % SLOTS),
        _ => None,
    }
}

/// Decodes a record value, or `None` when it is not one `record_value`
/// could have written.
#[must_use]
pub fn decode_record(val: &[u8]) -> Option<u64> {
    let n = u64::from_le_bytes(val.get(..8)?.try_into().ok()?);
    (val == record_value(n)).then_some(n)
}

const fn ms(us: u64) -> u64 {
    us / 1000
}

/// Runs one boot of the workload: open, verify, suite, then `ops`
/// stream records. Prints its progress to `con`.
///
/// # Errors
///
/// [`Failed`] after printing `BOARD FAIL: <why>`.
pub fn boot<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
    now: Clock,
    ops: u64,
) -> Result<BootSummary, Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let t = now();
    let report = match block_on(db.open()) {
        Ok(r) => r,
        Err(e) => fail!(con, "open: {e:?}"),
    };
    let _ = writeln!(
        con,
        "open: {} ms, recovered_records={} max_seq={} l0_tables={}",
        ms(now().saturating_sub(t)),
        report.recovered_records,
        report.max_seq,
        report.l0_tables
    );
    invariants(db, con, "after open")?;

    let boot = bump_boot_counter(db, comp, con)?;
    let _ = writeln!(con, "boot #{boot}");

    let recovered = verify_stream(db, con, now)?;
    match recovered {
        Some(m) => {
            let _ = writeln!(con, "recovered {m}");
        }
        None => {
            let _ = writeln!(con, "recovered none");
        }
    }

    suite(db, comp, con, now, boot)?;
    let _ = writeln!(con, "BOARD PASS boot #{boot}");

    let last_ack = stream(db, comp, con, now, recovered, ops)?;
    if ops > 0 {
        let again = verify_stream(db, con, now)?;
        if again != last_ack {
            fail!(con, "stream ended at {last_ack:?} but reads back {again:?}");
        }
        let _ = writeln!(con, "stream done: {ops} records, verified; idle");
    }
    Ok(BootSummary {
        boot,
        recovered,
        last_ack,
    })
}

fn invariants<D, W>(db: &Esp32S3Db<D>, con: &mut W, when: &str) -> Result<(), Failed>
where
    D: BlockDevice,
    W: Write,
{
    if let Err(why) = db.check_invariants() {
        fail!(con, "invariants {when}: {why}");
    }
    Ok(())
}

fn bump_boot_counter<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
) -> Result<u32, Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let mut buf = [0u8; 64];
    let prev = match block_on(db.get(b"boot", &mut buf)) {
        Ok(Some(4)) => u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
        Ok(None) => 0,
        Ok(Some(n)) => fail!(con, "boot counter is {n} bytes, not 4"),
        Err(e) => fail!(con, "get boot: {e:?}"),
    };
    let boot = prev.wrapping_add(1);
    put(db, comp, con, b"boot", &boot.to_le_bytes())?;
    Ok(boot)
}

/// Scans every record slot and checks it against the model. Returns the
/// highest record found.
fn verify_stream<D, W>(db: &Esp32S3Db<D>, con: &mut W, now: Clock) -> Result<Option<u64>, Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let t = now();
    let mut seen = [u64::MAX; SLOTS as usize];
    let mut max: Option<u64> = None;
    let mut scan = Esp32S3Scan::new(db);
    if let Err(e) = block_on(scan.seek(b"r/", Some(b"r0"), u64::MAX)) {
        fail!(con, "verify seek: {e:?}");
    }
    let (mut kb, mut vb) = ([0u8; 32], [0u8; 64]);
    loop {
        let (kn, vn) = match block_on(scan.next(&mut kb, &mut vb)) {
            Ok(Some(x)) => x,
            Ok(None) => break,
            Err(e) => fail!(con, "verify next: {e:?}"),
        };
        let Some(slot) = parse_slot(&kb[..kn]) else {
            fail!(con, "verify: stray key {:?}", &kb[..kn]);
        };
        let Some(n) = decode_record(&vb[..vn]) else {
            fail!(con, "verify: slot {slot} holds a damaged value");
        };
        if n % SLOTS != slot {
            fail!(con, "verify: record {n} sits in slot {slot}");
        }
        seen[slot as usize] = n;
        max = Some(max.map_or(n, |m| m.max(n)));
    }
    for slot in 0..SLOTS {
        let got = seen[slot as usize];
        let got = (got != u64::MAX).then_some(got);
        let want = expected_in_slot(slot, max);
        if got != want {
            fail!(
                con,
                "verify: slot {slot} holds {got:?}, but the highest record {max:?} says {want:?} (a write was lost or came back)"
            );
        }
    }
    let _ = writeln!(
        con,
        "verify: {SLOTS} slots consistent in {} ms",
        ms(now().saturating_sub(t))
    );
    Ok(max)
}

fn parse_slot(key: &[u8]) -> Option<u64> {
    let [b'r', b'/', a, b, c] = *key else {
        return None;
    };
    let mut n = 0u64;
    for d in [a, b, c] {
        if !d.is_ascii_digit() {
            return None;
        }
        n = n * 10 + u64::from(d - b'0');
    }
    (n < SLOTS).then_some(n)
}

/// Does what a capacity error asks, or fails on any other error.
fn make_room<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
    e: Error<D::Error>,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    match e {
        Error::TableFull | Error::ArenaFull | Error::WalFull => flush(db, comp, con),
        Error::NeedsCompaction => compact_all(db, comp, con),
        e => fail!(con, "{e:?}"),
    }
}

/// `put`, making room as the error asks.
fn put<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
    key: &[u8],
    val: &[u8],
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    for _ in 0..8 {
        match block_on(db.put(key, val)) {
            Ok(_) => return Ok(()),
            Err(e) => make_room(db, comp, con, e)?,
        }
    }
    fail!(con, "put {key:?}: no room after 8 tries")
}

fn flush<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    for _ in 0..8 {
        match block_on(db.flush()) {
            Ok(()) => return Ok(()),
            Err(Error::NeedsCompaction) => compact_all(db, comp, con)?,
            Err(e) => fail!(con, "flush: {e:?}"),
        }
    }
    fail!(con, "flush: still no room after 8 compactions")
}

fn compact_all<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let mut steps = 0u32;
    while db.compaction_pending() {
        if let Err(e) = block_on(db.compact_step(comp)) {
            fail!(con, "compact_step: {e:?}");
        }
        steps += 1;
        if steps > 100_000 {
            fail!(con, "compaction did not finish in 100000 steps");
        }
    }
    Ok(())
}

fn expect_get<D, W>(
    db: &Esp32S3Db<D>,
    con: &mut W,
    key: &[u8],
    snap: u64,
    want: Option<&[u8]>,
    when: &str,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let mut buf = [0u8; 64];
    let got = match block_on(db.get_at(key, &mut buf, snap)) {
        Ok(n) => n.map(|n| &buf[..n]),
        Err(e) => fail!(con, "get {key:?} {when}: {e:?}"),
    };
    if got != want {
        fail!(con, "get {key:?} {when}: got {got:?}, want {want:?}");
    }
    Ok(())
}

/// Suite keys `t/0` .. `t/9`, and each one's first value this boot.
fn suite_kv(i: u8, boot: u32) -> ([u8; 3], [u8; 8]) {
    let mut v = [b'v', b'0' + i, b'@', 0, 0, 0, 0, 0];
    v[3..7].copy_from_slice(&boot.to_le_bytes());
    v[7] = b'.';
    ([b't', b'/', b'0' + i], v)
}

/// The functional suite, on keys `t/0` .. `t/9`.
fn suite<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
    now: Clock,
    boot: u32,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    const LIVE: u64 = u64::MAX;
    // Put and read back.
    let t = now();
    for i in 0..10 {
        let (k, v) = suite_kv(i, boot);
        put(db, comp, con, &k, &v)?;
    }
    let put_us = now().saturating_sub(t);
    for i in 0..10 {
        let (k, v) = suite_kv(i, boot);
        expect_get(db, con, &k, LIVE, Some(&v), "after put")?;
    }
    let _ = writeln!(
        con,
        "suite: put/get 10 keys ok ({} ms per put)",
        ms(put_us / 10)
    );

    // Snapshot, then overwrite, delete and range-delete under it.
    let snap = match db.snapshot() {
        Ok(s) => s,
        Err(e) => fail!(con, "snapshot: {e:?}"),
    };
    put(db, comp, con, b"t/0", b"NEW")?;
    let mut done = false;
    for _ in 0..8 {
        match block_on(db.delete(b"t/1")) {
            Ok(_) => {
                done = true;
                break;
            }
            Err(e) => make_room(db, comp, con, e)?,
        }
    }
    if !done {
        fail!(con, "delete t/1: no room");
    }
    done = false;
    for _ in 0..8 {
        match block_on(db.delete_range(b"t/5", b"t/8")) {
            Ok(_) => {
                done = true;
                break;
            }
            Err(e) => make_room(db, comp, con, e)?,
        }
    }
    if !done {
        fail!(con, "delete_range t/5..t/8: no room");
    }
    check_views(db, con, snap, boot, "before flush")?;
    let _ = writeln!(con, "suite: snapshot isolation ok");

    // Flush, then a requested compaction of level 0 down.
    let t = now();
    flush(db, comp, con)?;
    let flush_us = now().saturating_sub(t);
    if let Err(e) = db.request_compaction(0) {
        fail!(con, "request_compaction: {e:?}");
    }
    let t = now();
    compact_all(db, comp, con)?;
    let compact_us = now().saturating_sub(t);
    check_views(db, con, snap, boot, "after flush+compaction")?;
    invariants(db, con, "after compaction")?;
    let _ = writeln!(
        con,
        "suite: flush {} ms, compaction {} ms, snapshot still ok",
        ms(flush_us),
        ms(compact_us)
    );

    // Scans: 6 live keys (t/1 and t/5..t/7 are gone), both directions.
    let live = [0u8, 2, 3, 4, 8, 9];
    scan_both_ways(db, con, &live)?;
    let _ = writeln!(con, "suite: forward and reverse scans ok");

    db.release_snapshot(snap);
    done = false;
    for _ in 0..8 {
        match block_on(db.delete_range(b"t/", b"t0")) {
            Ok(_) => {
                done = true;
                break;
            }
            Err(e) => make_room(db, comp, con, e)?,
        }
    }
    if !done {
        fail!(con, "cleanup delete_range: no room");
    }
    for i in 0..10 {
        let (k, _) = suite_kv(i, boot);
        expect_get(db, con, &k, LIVE, None, "after cleanup")?;
    }
    invariants(db, con, "after suite")
}

fn check_views<D, W>(
    db: &Esp32S3Db<D>,
    con: &mut W,
    snap: u64,
    boot: u32,
    when: &str,
) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    for i in 0..10 {
        let (k, v) = suite_kv(i, boot);
        // The snapshot sees every first value.
        expect_get(db, con, &k, snap, Some(&v), when)?;
        let live: Option<&[u8]> = match i {
            0 => Some(b"NEW"),
            1 | 5..=7 => None,
            _ => Some(&v),
        };
        expect_get(db, con, &k, u64::MAX, live, when)?;
    }
    Ok(())
}

fn scan_both_ways<D, W>(db: &Esp32S3Db<D>, con: &mut W, live: &[u8]) -> Result<(), Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let (mut kb, mut vb) = ([0u8; 32], [0u8; 64]);
    let mut scan = Esp32S3Scan::new(db);
    if let Err(e) = block_on(scan.seek(b"t/", Some(b"t0"), u64::MAX)) {
        fail!(con, "scan seek: {e:?}");
    }
    for &want in live {
        match block_on(scan.next(&mut kb, &mut vb)) {
            Ok(Some((kn, _))) if kb[..kn] == [b't', b'/', b'0' + want] => {}
            Ok(other) => fail!(con, "scan: want t/{want}, got {other:?}"),
            Err(e) => fail!(con, "scan next: {e:?}"),
        }
    }
    match block_on(scan.next(&mut kb, &mut vb)) {
        Ok(None) => {}
        other => fail!(con, "scan: expected the end, got {other:?}"),
    }
    let mut rev = Esp32S3RevScan::new(db);
    if let Err(e) = block_on(rev.seek_prev(b"t0", Some(b"t/"), u64::MAX)) {
        fail!(con, "reverse seek: {e:?}");
    }
    for &want in live.iter().rev() {
        match block_on(rev.prev(&mut kb, &mut vb)) {
            Ok(Some((kn, _))) if kb[..kn] == [b't', b'/', b'0' + want] => {}
            Ok(other) => fail!(con, "reverse scan: want t/{want}, got {other:?}"),
            Err(e) => fail!(con, "reverse scan prev: {e:?}"),
        }
    }
    match block_on(rev.prev(&mut kb, &mut vb)) {
        Ok(None) => Ok(()),
        other => fail!(con, "reverse scan: expected the end, got {other:?}"),
    }
}

/// Writes `ops` records after `after`, acking each, with one compaction
/// step whenever a job is pending. Returns the last record acked.
fn stream<D, W>(
    db: &mut Esp32S3Db<D>,
    comp: &mut Esp32S3Compaction,
    con: &mut W,
    now: Clock,
    after: Option<u64>,
    ops: u64,
) -> Result<Option<u64>, Failed>
where
    D: BlockDevice,
    D::Error: core::fmt::Debug,
    W: Write,
{
    let first = after.map_or(0, |m| m + 1);
    let mut last = after;
    let (mut worst, mut total, mut window) = (0u64, 0u64, 0u64);
    for n in first..first + ops {
        let t = now();
        put(db, comp, con, &record_key(n % SLOTS), &record_value(n))?;
        let _ = writeln!(con, "ack {n}");
        last = Some(n);
        let step = if db.compaction_pending() {
            block_on(db.compact_step(comp)).map(|_| ())
        } else {
            Ok(())
        };
        if let Err(e) = step {
            fail!(con, "compact_step in stream: {e:?}");
        }
        let took = now().saturating_sub(t);
        worst = worst.max(took);
        total += took;
        window += 1;
        if window == 256 {
            let _ = writeln!(
                con,
                "stats: 256 records, {} ms avg, {} ms worst (put + any flush/compaction step)",
                ms(total / 256),
                ms(worst)
            );
            (worst, total, window) = (0, 0, 0);
        }
    }
    Ok(last)
}

/// A device that is never read: it only types the `ingest_table` future.
struct NullDevice<E>(core::marker::PhantomData<E>);

impl<E> BlockDevice for NullDevice<E> {
    type Error = E;
    const BLOCK: usize = 4096;
    fn poll_read_block(
        &self,
        _cx: &mut Context<'_>,
        _id: u64,
        _buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn poll_write_block(
        &mut self,
        _cx: &mut Context<'_>,
        _id: u64,
        _buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
}

/// horton's RAM on this target, counted the way `tests/profile.rs`
/// counts it on the host: the structs plus the largest set of futures
/// that can be live at once. The futures are created and dropped, never
/// polled. Returns the peak in bytes.
pub fn ram_report<D, W>(db: &mut Esp32S3Db<D>, comp: &mut Esp32S3Compaction, con: &mut W) -> usize
where
    D: BlockDevice,
    W: Write,
{
    use core::mem::{size_of, size_of_val};
    macro_rules! size {
        ($f:expr) => {{
            let f = $f;
            let n = size_of_val(&f);
            drop(f);
            n
        }};
    }
    let batch = WriteBatch::<32, 64, 8>::new();
    let sealed = SealedTable::<32> {
        id: 1,
        block_count: 4,
        first_key: KeyBound::EMPTY,
        last_key: KeyBound::EMPTY,
        max_seq: 1,
        min_seq: 1,
        entry_count: 1,
        rdel_blocks: 0,
        node_id: 0,
        seal_wall: 0,
    };
    let (mut k, mut v) = ([0u8; 32], [0u8; 64]);
    let null = NullDevice::<D::Error>(core::marker::PhantomData);
    let exclusive = [
        ("open", size!(db.open())),
        ("put", size!(db.put(b"k", b"v"))),
        ("delete", size!(db.delete(b"k"))),
        ("delete_range", size!(db.delete_range(b"a", b"b"))),
        ("put_with_ttl", size!(db.put_with_ttl(b"k", b"v", 9))),
        ("write", size!(db.write(&batch))),
        ("flush", size!(db.flush())),
        ("compact_step", size!(db.compact_step(comp))),
        ("archive_commit", size!(db.archive_commit(0, 1))),
        ("ingest_table", size!(db.ingest_table(&sealed, &null, 0))),
    ];
    let get = size!(db.get(b"k", &mut v));
    let (scan_struct, scans) = {
        let mut scan = Esp32S3Scan::new(db);
        let seek = size!(scan.seek(b"", None, u64::MAX));
        let next = size!(scan.next(&mut k, &mut v));
        (
            size_of_val(&scan),
            [("Scan::seek", seek), ("Scan::next", next)],
        )
    };
    let revs = {
        let mut rev = Esp32S3RevScan::new(db);
        let seek = size!(rev.seek_prev(b"", None, u64::MAX));
        let prev = size!(rev.prev(&mut k, &mut v));
        [("RevScan::seek_prev", seek), ("RevScan::prev", prev)]
    };
    let (db_struct, comp_struct) = (size_of::<Esp32S3Db<D>>(), size_of::<Esp32S3Compaction>());
    let _ = writeln!(
        con,
        "ram: Db={db_struct} Scan={scan_struct} Compaction={comp_struct}"
    );
    let mut max_ex = ("", 0);
    for (name, n) in exclusive {
        let _ = writeln!(con, "ram: future {name}={n}");
        if n > max_ex.1 {
            max_ex = (name, n);
        }
    }
    let _ = writeln!(con, "ram: future get={get}");
    let mut max_scan = 0;
    for (name, n) in scans.into_iter().chain(revs) {
        let _ = writeln!(con, "ram: future {name}={n}");
        max_scan = max_scan.max(n);
    }
    let structs = db_struct + scan_struct + comp_struct;
    let shared = get + max_scan;
    let peak = structs + max_ex.1.max(shared);
    let _ = writeln!(
        con,
        "ram: peak = structs {structs} + max({} {}, get+scan {shared}) = {peak} bytes",
        max_ex.0, max_ex.1
    );
    peak
}
