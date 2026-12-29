//! Issue #148: a store reopened under settings that move its layout.
//!
//! RED: `open()` had nothing on the device to compare its settings with.
//! Before the first flush there was no manifest at all, so a changed
//! layout opened an acknowledged store as an empty one; after a flush,
//! whether it was refused depended on which copy the new layout happened
//! to find. GREEN: every manifest copy carries a digest of the layout, the
//! first `open()` of a blank device writes one, and a mismatch is
//! `LayoutChanged`, every time (ADR-0086).

mod common;

use common::{MemDevice, block_on};
use horton::{BlockDevice, Config, Error, MANIFEST_MAGIC, Progress};

const N: u64 = 3200;

macro_rules! shape {
    ($m:ident, $block:literal, $key:literal, $val:literal, $levels:literal, $tables:literal) => {
        mod $m {
            horton::db_types! {
                block: $block, key_max: $key, val_max: $val, memtable_entries: 8,
                levels: $levels, tables_per_level: $tables, bloom_bytes: 64;
                pub type Db = Db; pub type Scan = Scan; pub type Compaction = Compaction;
            }
        }
    };
}
shape!(base, 512, 16, 64, 4, 4);
shape!(wide_keys, 512, 24, 64, 4, 4);
shape!(narrow_keys, 512, 8, 64, 4, 4);
shape!(three_levels, 512, 16, 64, 3, 4);
shape!(five_levels, 512, 16, 64, 5, 4);
shape!(three_tables, 512, 16, 64, 4, 3);
shape!(six_by_six, 512, 16, 64, 6, 6);
shape!(big_blocks, 1024, 16, 64, 4, 4);
shape!(big_blocks_three_tables, 1024, 16, 64, 4, 3);
shape!(big_vals, 512, 16, 96, 4, 4);
shape!(small_vals, 512, 16, 32, 4, 4);

/// `base` after a firmware update that shrank the memtable.
mod small_table {
    horton::db_types! {
        block: 512, key_max: 16, val_max: 64, memtable_entries: 2,
        levels: 4, tables_per_level: 4, bloom_bytes: 64;
        pub type Db = Db; pub type Scan = Scan; pub type Compaction = Compaction;
    }
}

const fn cfg() -> Config {
    Config::whole_device(N)
}

fn key(i: u32) -> [u8; 8] {
    let mut k = *b"key-0000";
    k[4..].copy_from_slice(format!("{i:04}").as_bytes());
    k
}

/// Blocks the manifest copies take: the WAL follows them.
fn manifest_blocks() -> usize {
    let db = base::Db::new(MemDevice::<512>::new(), cfg());
    usize::try_from(db.config().wal_start).unwrap()
}

/// What an old build leaves behind after `puts` acknowledged writes,
/// flushing whenever the memtable is full.
fn store(config: Config, puts: u32, compact: bool) -> MemDevice<512> {
    let mut db = Box::new(base::Db::new(MemDevice::new(), config));
    block_on(db.open()).unwrap();
    let mut scratch = Box::new(base::Compaction::new());
    for i in 0..puts {
        if i % 8 == 7 {
            loop {
                match block_on(db.flush()) {
                    Ok(()) => break,
                    Err(Error::NeedsCompaction) => {
                        while block_on(db.compact_step(&mut scratch)).unwrap() == Progress::More {}
                    }
                    Err(e) => panic!("{e:?}"),
                }
            }
        }
        block_on(db.put(&key(i % 50), &i.to_le_bytes())).unwrap();
    }
    if compact {
        db.request_compaction(0).unwrap();
        while block_on(db.compact_step(&mut scratch)).unwrap() == Progress::More {}
    }
    db.into_device()
}

/// `Ok` when `$shape` under `$config` opens `$dev`; the device comes back.
macro_rules! open_as {
    ($shape:ident, $dev:expr, $config:expr) => {{
        let mut db = Box::new($shape::Db::new($dev, $config));
        let r = block_on(db.open()).map(|r| r.recovered_records);
        (r, db.into_device())
    }};
}

/// Every changed setting is refused with `LayoutChanged`, whatever the
/// store has been through, and the refusal writes nothing: the settings
/// that wrote the store still read it.
#[test]
fn every_changed_layout_is_refused_at_every_age() {
    let ring = |n| cfg().with_manifest_ring(n);
    for (from, ages) in [(cfg(), 0..40), (ring(3), 0..12), (ring(5), 0..12)] {
        for puts in ages {
            for compact in [false, true] {
                let dev = store(from, puts, compact);
                let before = dev.blocks().to_vec();
                macro_rules! refused {
                    ($shape:ident, $config:expr) => {{
                        let (r, after) = open_as!($shape, dev.clone(), $config);
                        assert_eq!(
                            r,
                            Err(Error::LayoutChanged),
                            "{} under {:?}, {puts} puts from {from:?}",
                            stringify!($shape),
                            $config,
                        );
                        assert_eq!(after.blocks(), before, "a refused open wrote");
                    }};
                }
                refused!(wide_keys, from);
                refused!(narrow_keys, from);
                refused!(three_levels, from);
                refused!(five_levels, from);
                refused!(three_tables, from);
                refused!(six_by_six, from);
                for n in [2, 3, 4, 5, 8] {
                    if n != from.manifest_ring.max(2) {
                        refused!(base, ring(n));
                    }
                }
                for n in [N - 1, N + 1, N / 2, N * 2] {
                    let mut c = from;
                    c.device_blocks = n;
                    refused!(base, c);
                }
                let mut db = Box::new(base::Db::new(dev, from));
                block_on(db.open()).unwrap();
                let mut v = [0; 64];
                for i in puts.saturating_sub(50)..puts {
                    let got = block_on(db.get(&key(i % 50), &mut v)).unwrap();
                    assert_eq!(got, Some(4), "key {i} of {puts}");
                    assert_eq!(v[..4], i.to_le_bytes());
                }
            }
        }
    }
}

/// Two names for one placement are one layout: the default pair of a
/// whole-device layout is a ring of two.
#[test]
fn a_ring_of_two_is_the_default_pair() {
    let (r, _) = open_as!(base, store(cfg(), 3, false), cfg().with_manifest_ring(2));
    assert_eq!(r, Ok(3));
}

/// A device read in larger blocks than it was written in.
struct Regrouped(MemDevice<512>);

impl BlockDevice for Regrouped {
    type Error = core::convert::Infallible;
    const BLOCK: usize = 1024;

    fn poll_read_block(
        &self,
        cx: &mut core::task::Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> core::task::Poll<Result<(), Self::Error>> {
        let (a, b) = buf.split_at_mut(512);
        let _ = self.0.poll_read_block(cx, id * 2, a);
        self.0.poll_read_block(cx, id * 2 + 1, b)
    }

    fn poll_write_block(
        &mut self,
        _: &mut core::task::Context<'_>,
        _: u64,
        _: &[u8],
    ) -> core::task::Poll<Result<(), Self::Error>> {
        panic!("a refused open wrote");
    }

    fn poll_flush(
        &mut self,
        _: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Result<(), Self::Error>> {
        core::task::Poll::Ready(Ok(()))
    }
}

#[test]
fn larger_blocks_are_refused() {
    for puts in [0, 3, 20] {
        let dev = Regrouped(store(cfg(), puts, false));
        let mut db = Box::new(big_blocks::Db::new(dev, Config::whole_device(N / 2)));
        assert_eq!(block_on(db.open()).err(), Some(Error::LayoutChanged));
    }
}

/// The same with the first copy erased: the second starts in the middle of
/// a larger block.
#[test]
fn a_copy_inside_a_larger_block_is_found() {
    let mut db = Box::new(three_tables::Db::new(MemDevice::<512>::new(), cfg()));
    block_on(db.open()).unwrap();
    assert_eq!(
        db.config().manifest_b % 2,
        1,
        "copy 1 starts a larger block"
    );
    block_on(db.put(b"k", b"v")).unwrap();
    block_on(db.flush()).unwrap();
    let mut dev = db.into_device();
    dev.blocks_mut()[0].fill(0xFF);
    let config = Config::whole_device(N / 2);
    let mut db = Box::new(big_blocks_three_tables::Db::new(Regrouped(dev), config));
    assert_eq!(block_on(db.open()).err(), Some(Error::LayoutChanged));
}

/// The other way round, a manifest block longer than the new block size has
/// no checksum in reach; its length gives it away.
#[test]
fn smaller_blocks_are_refused() {
    let config = Config::whole_device(N / 2);
    let mut db = Box::new(big_blocks::Db::new(MemDevice::<1024>::new(), config));
    let mut scratch = Box::new(big_blocks::Compaction::new());
    block_on(db.open()).unwrap();
    let mut longest = 0;
    for i in 0..60 {
        // Two ends of the longest keys make a table's record longest.
        for end in *b"az" {
            let mut k = [end; 16];
            k[8..].copy_from_slice(&key(i));
            block_on(db.put(&k, &[1; 64])).unwrap();
        }
        while db.compaction_pending() {
            let _ = block_on(db.compact_step(&mut scratch)).unwrap();
        }
        block_on(db.flush()).unwrap();

        let bytes = db.device().blocks().as_flattened();
        longest = longest.max(u32::from_le_bytes(bytes[20..24].try_into().unwrap()));
        let mut dev = MemDevice::<512>::new();
        dev.blocks_mut().extend_from_slice(bytes.as_chunks().0);
        let (r, _) = open_as!(base, dev, cfg());
        assert_eq!(r, Err(Error::LayoutChanged), "after {i} flushes");
    }
    assert!(longest > 484, "every block fitted: {longest}");
}

/// A power cut tears a rewrite of the first copy, or stops it after the
/// erase, and the next boot is a firmware with another layout. The first
/// copy proves nothing and the second is not where the new layout looks;
/// it is still found, and the old settings still open the store.
#[test]
fn a_torn_first_copy_does_not_hide_the_old_layout() {
    for erased in [false, true] {
        a_lost_first_copy(erased);
    }
}

fn a_lost_first_copy(erased: bool) {
    let seq = |dev: &MemDevice<512>, copy: usize| {
        u64::from_le_bytes(dev.blocks()[copy][8..16].try_into().unwrap())
    };
    let mut torn = 0;
    for puts in 8..60 {
        let mut dev = store(cfg(), puts, false);
        // A commit tears the older copy, never the one in force.
        if seq(&dev, 0) > seq(&dev, manifest_blocks() / 2) {
            continue;
        }
        torn += 1;
        if erased {
            dev.blocks_mut()[0].fill(0xFF);
        } else {
            dev.blocks_mut()[0][30..].fill(0x5A);
        }
        let (old, _) = open_as!(base, dev.clone(), cfg());
        assert!(old.is_ok(), "the second copy carries the store: {old:?}");
        let (r, _) = open_as!(wide_keys, dev.clone(), cfg());
        assert_eq!(r, Err(Error::LayoutChanged), "key_max, {puts} puts");
        let (r, _) = open_as!(six_by_six, dev.clone(), cfg());
        assert_eq!(r, Err(Error::LayoutChanged), "levels, {puts} puts");
    }
    assert!(torn > 1, "copy 0 was never the older one");
}

/// A device whose read number `flip` of block `block` comes back with one
/// bit wrong.
struct Glitch {
    inner: MemDevice<512>,
    block: u64,
    flip: usize,
    reads: core::cell::Cell<usize>,
}

impl BlockDevice for Glitch {
    type Error = core::convert::Infallible;
    const BLOCK: usize = 512;

    fn poll_read_block(
        &self,
        cx: &mut core::task::Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> core::task::Poll<Result<(), Self::Error>> {
        let r = self.inner.poll_read_block(cx, id, buf);
        if id == self.block {
            if self.reads.get() == self.flip {
                buf[24] ^= 1;
            }
            self.reads.set(self.reads.get() + 1);
        }
        r
    }

    fn poll_write_block(
        &mut self,
        cx: &mut core::task::Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> core::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(
        &mut self,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_flush(cx)
    }
}

/// With the first copy erased, one bad read of the surviving copy does not
/// make the store an empty one (ADR-0061).
#[test]
fn a_read_glitch_does_not_hide_the_old_layout() {
    let mut inner = store(cfg(), 8, false);
    inner.blocks_mut()[0].fill(0xFF);
    for flip in 0..3 {
        let dev = Glitch {
            inner: inner.clone(),
            block: manifest_blocks() as u64 / 2,
            flip,
            reads: core::cell::Cell::new(0),
        };
        let mut db = Box::new(six_by_six::Db::new(dev, cfg()));
        assert_eq!(block_on(db.open()).err(), Some(Error::LayoutChanged));
    }
}

/// The first `open()` torn at its only manifest block leaves a device that
/// opens again, empty.
#[test]
fn a_torn_first_open_is_still_a_fresh_device() {
    let whole = store(cfg(), 0, false);
    let used = whole.blocks()[0].iter().rposition(|&b| b != 0).unwrap() + 1;
    for cut in 0..used {
        for erased in [0, 0xFF] {
            let mut dev = MemDevice::<512>::new();
            let mut block = [erased; 512];
            block[..cut].copy_from_slice(&whole.blocks()[0][..cut]);
            dev.blocks_mut().push(block);
            let (r, dev) = open_as!(base, dev, cfg());
            assert_eq!(r, Ok(0), "cut at {cut}");
            assert_eq!(open_as!(wide_keys, dev, cfg()).0, Err(Error::LayoutChanged));
        }
    }
}

/// Rewrites the store's manifest copies as v0.22 left them: magic
/// `hrtman11`, and the level count where the digest is now.
fn as_v022(mut dev: MemDevice<512>, copies: usize) -> MemDevice<512> {
    for block in dev.blocks_mut().iter_mut().take(copies) {
        if block[..8] != MANIFEST_MAGIC.to_le_bytes() {
            continue;
        }
        let len = u32::from_le_bytes(block[20..24].try_into().unwrap()) as usize;
        block[..8].copy_from_slice(b"hrtman11");
        if block[16..18] == [0, 0] {
            block[24 + 28..24 + 32].copy_from_slice(&4u32.to_le_bytes());
        }
        let crc = horton::crc32(&block[..24 + len]);
        block[24 + len..28 + len].copy_from_slice(&crc.to_le_bytes());
    }
    dev
}

/// An image v0.22 wrote carries no digest. It opens, keeps its data, and
/// is protected once both copies have been rewritten; one it never flushed
/// has no manifest and is protected from its first `open()`.
#[test]
fn a_v022_image_opens_and_is_then_protected() {
    let dev = as_v022(store(cfg(), 20, false), manifest_blocks());
    let mut db = Box::new(base::Db::new(dev, cfg()));
    block_on(db.open()).unwrap();
    let mut v = [0; 64];
    for i in 0..20u32 {
        assert_eq!(block_on(db.get(&key(i), &mut v)).unwrap(), Some(4));
        assert_eq!(v[..4], i.to_le_bytes());
    }
    for i in 0..2u32 {
        block_on(db.put(&key(i), b"new")).unwrap();
        block_on(db.flush()).unwrap();
    }
    let dev = db.into_device();
    assert_eq!(open_as!(wide_keys, dev, cfg()).0, Err(Error::LayoutChanged));

    let mut dev = store(cfg(), 3, false);
    dev.blocks_mut()[..manifest_blocks()].fill([0; 512]);
    let (r, dev) = open_as!(base, dev, cfg());
    assert_eq!(r, Ok(3), "a never-flushed log replays");
    assert_eq!(
        open_as!(wide_keys, dev.clone(), cfg()).0,
        Err(Error::LayoutChanged)
    );
    assert_eq!(open_as!(base, dev, cfg()).0, Ok(3));
}

/// A never-flushed v0.22 log that outgrows a smaller memtable goes into a
/// table (ADR-0085), and that commit already records the layout: `open()`
/// does not follow it with a second one.
#[test]
fn a_log_flushed_by_the_first_open_records_the_layout_once() {
    let mut dev = store(cfg(), 6, false);
    dev.blocks_mut()[..manifest_blocks()].fill([0; 512]);
    let mut db = Box::new(small_table::Db::new(dev, cfg()));
    assert_eq!(block_on(db.open()).unwrap().l0_tables, 1);
    let mut v = [0; 64];
    for i in 0..6u32 {
        assert_eq!(block_on(db.get(&key(i), &mut v)).unwrap(), Some(4));
        assert_eq!(v[..4], i.to_le_bytes());
    }
    let dev = db.into_device();
    let copies = dev.blocks()[..manifest_blocks()]
        .iter()
        .filter(|b| b[..8] == MANIFEST_MAGIC.to_le_bytes())
        .count();
    assert_eq!(copies, 1, "one commit, one copy");
    assert_eq!(
        open_as!(wide_keys, dev.clone(), cfg()).0,
        Err(Error::LayoutChanged)
    );
    assert_eq!(open_as!(base, dev, cfg()).0, Ok(0));
}

/// `val_max` moves nothing. Raising it reads everything; lowered below a
/// stored value it fails that value with `ValueTooLarge`, which names the
/// setting, not with a buffer size no buffer satisfies, and raising it
/// back reads the value again.
#[test]
fn val_max_may_grow_and_a_value_over_it_says_so() {
    let mut db = Box::new(base::Db::new(MemDevice::<512>::new(), cfg()));
    block_on(db.open()).unwrap();
    block_on(db.put(b"long", &[7; 60])).unwrap();
    block_on(db.put(b"short", &[8; 9])).unwrap();
    block_on(db.flush()).unwrap();
    let dev = db.into_device();

    let mut v = [0; 256];
    let mut big = Box::new(big_vals::Db::new(dev, cfg()));
    block_on(big.open()).unwrap();
    assert_eq!(block_on(big.get(b"long", &mut v)), Ok(Some(60)));

    let mut small = Box::new(small_vals::Db::new(big.into_device(), cfg()));
    block_on(small.open()).unwrap();
    let too_long = Error::ValueTooLarge { len: 60, max: 32 };
    assert_eq!(block_on(small.get(b"short", &mut v)), Ok(Some(9)));
    assert_eq!(block_on(small.get(b"long", &mut v)), Err(too_long));
    // A buffer that is short is still the caller's to grow.
    assert_eq!(
        block_on(small.get(b"short", &mut v[..4])),
        Err(Error::BufferTooSmall { need: 9 })
    );

    let mut back = Box::new(base::Db::new(small.into_device(), cfg()));
    block_on(back.open()).unwrap();
    assert_eq!(block_on(back.get(b"long", &mut v)), Ok(Some(60)));
}
