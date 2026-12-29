//! The simulated world: one storage medium, the faults that strike it,
//! and the device handles the store and its detached tasks use.
//!
//! Everything here is driven by one seeded generator, so a seed fixes
//! every fault, every torn byte and every `Pending` a device returns.

use core::cell::RefCell;
use core::fmt;
use core::task::{Context, Poll};
use std::rc::Rc;

use horton::BlockDevice;
use horton::flash::{Flash, FlashBlockDevice, FlashError};

use crate::rng::Rng;
use crate::trace;

/// What a simulated device reports when it fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimError {
    /// A transient I/O error. The device keeps working.
    Transient,
    /// The power is off. Nothing works until the world restarts.
    PowerLost,
    /// A NOR program tried to set a bit without an erase: a store bug,
    /// not a fault the simulator planted.
    ProgramRule,
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// How the medium is driven.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Medium {
    /// Whole-block writes, optionally behind a volatile write cache (an
    /// SD card, a file).
    Block {
        /// Writes sit in a cache until `poll_flush`; power loss lands an
        /// arbitrary subset of them.
        volatile: bool,
    },
    /// NOR flash through the library's own [`FlashBlockDevice`]: each
    /// block write is a sector erase then a program.
    Nor,
}

/// A device that breaks its contract, planted to show the harness
/// catches what a broken store would do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lie {
    /// `poll_flush` says the cache is durable and lands nothing.
    Flush,
    /// One block write in a hundred says it landed and does not.
    DropWrite,
}

/// The fault rates of one seed, in parts per thousand.
#[derive(Debug, Clone, Copy)]
pub struct Faults {
    /// A device call returns `Pending` before doing anything.
    pub pending: u32,
    /// A block write that returns `Pending` has started: all or part of
    /// it may be on the medium already, should its caller drop it.
    pub pending_starts: bool,
    /// A block read fails.
    pub read_err: u32,
    /// A block write (or a NOR erase or program) fails, landing nothing,
    /// all of it, or part of it.
    pub write_err: u32,
    /// A device flush fails, landing an arbitrary subset of the cache.
    pub flush_err: u32,
    /// A block read returns with one bit flipped (a glitch on the bus;
    /// the medium is fine).
    pub read_flip: u32,
    /// A contract the device breaks (self-tests only).
    pub lie: Option<Lie>,
}

impl Faults {
    pub const NONE: Self = Self {
        pending: 0,
        pending_starts: false,
        read_err: 0,
        write_err: 0,
        flush_err: 0,
        read_flip: 0,
        lie: None,
    };
}

/// How the write the power dies on lands.
#[derive(Debug, Clone, Copy)]
enum Cut {
    /// Nothing of it lands.
    Lost,
    /// All of it lands, but the call never returns.
    Landed,
    /// Its first bytes land; the rest is erased (zeros on a block
    /// device, `0xFF` on NOR).
    Torn,
    /// Its first bytes land; the rest keeps the old contents.
    TornInPlace,
}

/// The shared storage and fault state. Every handle points here.
pub struct World {
    /// Bytes per block (and per NOR sector).
    pub block: usize,
    /// The durable image.
    durable: Vec<u8>,
    /// Block writes not yet flushed (volatile block media only), in order.
    cache: Vec<(u64, Vec<u8>)>,
    pub medium: Medium,
    pub faults: Faults,
    /// Faults are off while the harness checks the store against its
    /// model; `Pending` stays on.
    pub armed: bool,
    rng: Rng,
    /// Media writes (block writes, NOR erases and programs) since the
    /// world began.
    pub writes: u64,
    /// The media write the power dies on, if it is due this run.
    pub cut_at: Option<u64>,
    pub powered: bool,
    /// Set when a NOR program tried to set a bit.
    pub program_rule_broken: bool,
    /// Counters for the run summary.
    pub stats: Stats,
}

/// What the world did, for the summary and for sanity checks that the
/// faults fired at all.
#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub reads: u64,
    pub writes: u64,
    pub pendings: u64,
    pub transient: u64,
    pub flips: u64,
    pub cuts: u64,
}

pub type Shared = Rc<RefCell<World>>;

impl World {
    pub fn new(block: usize, blocks: u64, medium: Medium, faults: Faults, seed: u64) -> Shared {
        let fill = if medium == Medium::Nor { 0xFF } else { 0 };
        let len = usize::try_from(blocks).expect("fits") * block;
        Rc::new(RefCell::new(Self {
            block,
            durable: vec![fill; len],
            cache: Vec::new(),
            medium,
            faults,
            armed: true,
            rng: Rng::new(seed),
            writes: 0,
            cut_at: None,
            powered: true,
            program_rule_broken: false,
            stats: Stats::default(),
        }))
    }

    const fn erased(&self) -> u8 {
        if matches!(self.medium, Medium::Nor) {
            0xFF
        } else {
            0
        }
    }

    fn roll(&mut self, per_mille: u32) -> bool {
        per_mille > 0 && self.rng.below(1000) < u64::from(per_mille)
    }

    /// Whether this device call should report `Pending` first.
    fn pending(&mut self) -> bool {
        let p = self.faults.pending;
        let hit = self.roll(p);
        if hit {
            self.stats.pendings += 1;
        }
        hit
    }

    /// A write of `buf` to block `id` is about to report `Pending`: half
    /// of them have landed something by then.
    fn start_write(&mut self, id: u64, buf: &[u8]) {
        if !self.faults.pending_starts || self.rng.below(2) == 0 {
            return;
        }
        let cut = self.random_cut();
        if matches!(self.medium, Medium::Nor) {
            let a = self.range(id).expect("in range").start;
            match cut {
                Cut::Lost => self.partial_erase(a),
                Cut::Landed => self.durable[a..a + self.block].copy_from_slice(buf),
                Cut::Torn | Cut::TornInPlace => self.land(id, buf, Cut::Torn),
            }
        } else if matches!(self.medium, Medium::Block { volatile: true }) {
            if matches!(cut, Cut::Landed) {
                self.cache.push((id, buf.to_vec()));
            }
        } else {
            self.land(id, buf, cut);
        }
    }

    fn range(&self, id: u64) -> Option<core::ops::Range<usize>> {
        let start = usize::try_from(id).ok()?.checked_mul(self.block)?;
        let end = start.checked_add(self.block)?;
        (end <= self.durable.len()).then_some(start..end)
    }

    /// Reads a block as the device sees it: the cache over the image.
    fn read_block(&self, id: u64, buf: &mut [u8]) -> bool {
        let Some(r) = self.range(id) else {
            return false;
        };
        buf.copy_from_slice(&self.durable[r]);
        for (bid, data) in &self.cache {
            if *bid == id {
                buf.copy_from_slice(data);
            }
        }
        true
    }

    /// Lands `data` on block `id`'s durable bytes, `torn` deciding how
    /// much of it.
    fn land(&mut self, id: u64, data: &[u8], cut: Cut) {
        let Some(r) = self.range(id) else {
            return;
        };
        let erased = self.erased();
        let keep = self.rng.index(self.block + 1);
        let dst = &mut self.durable[r];
        match cut {
            Cut::Lost => {}
            Cut::Landed => dst.copy_from_slice(data),
            Cut::Torn => {
                dst[..keep].copy_from_slice(&data[..keep]);
                dst[keep..].fill(erased);
            }
            Cut::TornInPlace => dst[..keep].copy_from_slice(&data[..keep]),
        }
    }

    const fn random_cut(&mut self) -> Cut {
        match self.rng.below(4) {
            0 => Cut::Lost,
            1 => Cut::Landed,
            2 => Cut::Torn,
            _ => Cut::TornInPlace,
        }
    }

    /// Counts one media write; returns true when the power dies on it.
    fn tick_write(&mut self) -> bool {
        self.writes += 1;
        self.stats.writes += 1;
        self.cut_at.is_some_and(|at| self.writes >= at)
    }

    /// The power dies now: each unflushed cached write lands, tears or
    /// is lost, in order, and nothing works until [`restart`].
    ///
    /// [`restart`]: World::restart
    fn power_off(&mut self) {
        let cache = core::mem::take(&mut self.cache);
        for (id, data) in cache {
            let cut = self.random_cut();
            self.land(id, &data, cut);
        }
        self.powered = false;
        self.cut_at = None;
        self.stats.cuts += 1;
        trace::note(format!("power cut at media write {}", self.writes));
    }

    /// The power dies between two device calls.
    pub fn power_off_now(&mut self) {
        self.power_off();
    }

    /// Power returns. The cache is empty; the image is what landed.
    pub fn restart(&mut self) {
        self.cache.clear();
        self.powered = true;
    }

    /// Schedules the next power cut `after` media writes from now.
    pub fn arm_cut(&mut self, after: Option<u64>) {
        self.cut_at = after.map(|n| self.writes + 1 + n);
    }

    /// The generator the faults draw from, for the harness's own
    /// fault decisions (when to cut).
    pub const fn rng(&mut self) -> &mut Rng {
        &mut self.rng
    }

    // ---- block media -------------------------------------------------

    fn block_read(&mut self, id: u64, buf: &mut [u8]) -> Poll<Result<(), SimError>> {
        if !self.powered {
            return Poll::Ready(Err(SimError::PowerLost));
        }
        if self.pending() {
            return Poll::Pending;
        }
        self.stats.reads += 1;
        if self.armed && self.roll(self.faults.read_err) {
            self.stats.transient += 1;
            trace::note(format!("read {id}: transient error"));
            return Poll::Ready(Err(SimError::Transient));
        }
        if self.read_block(id, buf) {
            self.maybe_flip(buf);
            Poll::Ready(Ok(()))
        } else {
            // Out of range: the store addressed past the device.
            panic!("read of block {id} past the end of the device");
        }
    }

    fn block_write(&mut self, id: u64, buf: &[u8]) -> Poll<Result<(), SimError>> {
        if !self.powered {
            return Poll::Ready(Err(SimError::PowerLost));
        }
        if self.pending() {
            self.start_write(id, buf);
            return Poll::Pending;
        }
        assert!(
            self.range(id).is_some(),
            "write of block {id} past the end of the device"
        );
        let volatile = matches!(self.medium, Medium::Block { volatile: true });
        if self.tick_write() {
            trace::note(format!("block write {id}: power dies"));
            if volatile {
                self.cache.push((id, buf.to_vec()));
            } else {
                let cut = self.random_cut();
                self.land(id, buf, cut);
            }
            self.power_off();
            return Poll::Ready(Err(SimError::PowerLost));
        }
        if self.armed && self.roll(self.faults.write_err) {
            self.stats.transient += 1;
            let cut = self.random_cut();
            trace::note(format!("block write {id}: transient error ({cut:?})"));
            if volatile {
                if !matches!(cut, Cut::Lost) {
                    let mut data = vec![0u8; self.block];
                    self.read_block(id, &mut data);
                    let keep = self.rng.index(self.block + 1);
                    data[..keep].copy_from_slice(&buf[..keep]);
                    if matches!(cut, Cut::Landed) {
                        data.copy_from_slice(buf);
                    }
                    self.cache.push((id, data));
                }
            } else {
                self.land(id, buf, cut);
            }
            return Poll::Ready(Err(SimError::Transient));
        }
        if self.faults.lie == Some(Lie::DropWrite) && self.rng.below(100) == 0 {
            return Poll::Ready(Ok(()));
        }
        if volatile {
            self.cache.push((id, buf.to_vec()));
        } else {
            let r = self.range(id).expect("checked");
            self.durable[r].copy_from_slice(buf);
        }
        Poll::Ready(Ok(()))
    }

    fn block_flush(&mut self) -> Poll<Result<(), SimError>> {
        if !self.powered {
            return Poll::Ready(Err(SimError::PowerLost));
        }
        if self.pending() {
            return Poll::Pending;
        }
        if self.armed && self.roll(self.faults.flush_err) {
            self.stats.transient += 1;
            trace::note("device flush: transient error".to_string());
            // Some of the cache lands; the rest stays cached.
            let cache = core::mem::take(&mut self.cache);
            for (id, data) in cache {
                if self.rng.below(2) == 0 {
                    self.land(id, &data, Cut::Landed);
                } else {
                    self.cache.push((id, data));
                }
            }
            return Poll::Ready(Err(SimError::Transient));
        }
        if self.faults.lie == Some(Lie::Flush) {
            return Poll::Ready(Ok(()));
        }
        let cache = core::mem::take(&mut self.cache);
        for (id, data) in cache {
            self.land(id, &data, Cut::Landed);
        }
        Poll::Ready(Ok(()))
    }

    // ---- NOR flash ---------------------------------------------------

    fn nor_read(&mut self, addr: u32, buf: &mut [u8]) -> Result<(), SimError> {
        if !self.powered {
            return Err(SimError::PowerLost);
        }
        self.stats.reads += 1;
        if self.armed && self.roll(self.faults.read_err) {
            self.stats.transient += 1;
            trace::note(format!("nor read {addr:#x}: transient error"));
            return Err(SimError::Transient);
        }
        let a = addr as usize;
        let src = self
            .durable
            .get(a..a + buf.len())
            .expect("NOR read past the end of the device");
        buf.copy_from_slice(src);
        self.maybe_flip(buf);
        Ok(())
    }

    /// Flips one bit of what a read returns, at the read-flip rate.
    fn maybe_flip(&mut self, buf: &mut [u8]) {
        if self.armed && !buf.is_empty() && self.roll(self.faults.read_flip) {
            let byte = self.rng.index(buf.len());
            buf[byte] ^= 1 << self.rng.below(8);
            self.stats.flips += 1;
            trace::note(format!("read: bit flipped in byte {byte}"));
        }
    }

    /// An interrupted or failed erase: a random run of the sector is
    /// erased, the rest keeps its bits.
    fn partial_erase(&mut self, a: usize) {
        let from = self.rng.index(self.block + 1);
        let to = from + self.rng.index(self.block - from + 1);
        self.durable[a + from..a + to].fill(0xFF);
    }

    fn nor_erase(&mut self, addr: u32) -> Result<(), SimError> {
        if !self.powered {
            return Err(SimError::PowerLost);
        }
        let a = addr as usize;
        assert!(
            a.is_multiple_of(self.block) && a + self.block <= self.durable.len(),
            "erase of a bad sector address {addr:#x}"
        );
        if self.tick_write() {
            trace::note(format!("nor erase {addr:#x}: power dies"));
            if self.rng.below(2) == 0 {
                self.partial_erase(a);
            }
            self.power_off();
            return Err(SimError::PowerLost);
        }
        if self.armed && self.roll(self.faults.write_err) {
            self.stats.transient += 1;
            trace::note(format!("nor erase {addr:#x}: transient error"));
            self.partial_erase(a);
            return Err(SimError::Transient);
        }
        self.durable[a..a + self.block].fill(0xFF);
        Ok(())
    }

    /// Programs `data[..len]` at `a`, clearing bits only.
    fn program_bits(&mut self, a: usize, data: &[u8], len: usize) {
        for (d, s) in self.durable[a..a + len].iter_mut().zip(&data[..len]) {
            *d &= *s;
        }
    }

    fn nor_program(&mut self, addr: u32, data: &[u8]) -> Result<(), SimError> {
        if !self.powered {
            return Err(SimError::PowerLost);
        }
        let a = addr as usize;
        assert!(
            a + data.len() <= self.durable.len(),
            "program past the end of the device at {addr:#x}"
        );
        if self.durable[a..a + data.len()]
            .iter()
            .zip(data)
            .any(|(old, new)| old & new != *new)
        {
            self.program_rule_broken = true;
            trace::note(format!("nor program {addr:#x}: sets a bit (store bug)"));
            return Err(SimError::ProgramRule);
        }
        if self.tick_write() {
            trace::note(format!("nor program {addr:#x}: power dies"));
            let len = self.rng.index(data.len() + 1);
            self.program_bits(a, data, len);
            self.power_off();
            return Err(SimError::PowerLost);
        }
        if self.armed && self.roll(self.faults.write_err) {
            self.stats.transient += 1;
            trace::note(format!("nor program {addr:#x}: transient error"));
            let len = self.rng.index(data.len() + 1);
            self.program_bits(a, data, len);
            return Err(SimError::Transient);
        }
        self.program_bits(a, data, data.len());
        Ok(())
    }

    /// Flips one random bit of the durable image (bit rot at rest) in
    /// `blocks`, returning the block hit.
    #[allow(dead_code)]
    pub fn rot(&mut self, blocks: core::ops::Range<u64>) -> u64 {
        let id = blocks.start + self.rng.below(blocks.end - blocks.start);
        let r = self.range(id).expect("in range");
        let byte = r.start + self.rng.index(self.block);
        let bit = self.rng.below(8);
        self.durable[byte] ^= 1 << bit;
        id
    }
}

/// A handle the store or a detached task opens on the world.
pub trait SimDevice: BlockDevice<Error = Self::E> + Sized {
    /// The device's error, which wraps [`SimError`].
    type E: fmt::Debug + Copy;
    /// Opens a new handle.
    fn open(world: &Shared) -> Self;
    /// The world error inside `e`, if any.
    fn sim_error(e: &Self::E) -> Option<SimError>;
}

/// A handle on a block medium.
pub struct BlockHandle<const B: usize> {
    world: Shared,
}

impl<const B: usize> BlockDevice for BlockHandle<B> {
    type Error = SimError;
    const BLOCK: usize = B;

    fn poll_read_block(
        &self,
        _cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.world.borrow_mut().block_read(id, buf)
    }

    fn poll_write_block(
        &mut self,
        _cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        self.world.borrow_mut().block_write(id, buf)
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.world.borrow_mut().block_flush()
    }
}

impl<const B: usize> SimDevice for BlockHandle<B> {
    type E = SimError;

    fn open(world: &Shared) -> Self {
        Self {
            world: world.clone(),
        }
    }

    fn sim_error(e: &SimError) -> Option<SimError> {
        Some(*e)
    }
}

/// The board half of a simulated NOR chip.
pub struct NorChip<const B: usize> {
    world: Shared,
}

impl<const B: usize> Flash for NorChip<B> {
    type Error = SimError;
    const SECTOR: usize = B;

    fn read(&self, addr: u32, buf: &mut [u8]) -> Result<(), Self::Error> {
        self.world.borrow_mut().nor_read(addr, buf)
    }

    fn erase_sector(&mut self, addr: u32) -> Result<(), Self::Error> {
        self.world.borrow_mut().nor_erase(addr)
    }

    fn program(&mut self, addr: u32, data: &[u8]) -> Result<(), Self::Error> {
        self.world.borrow_mut().nor_program(addr, data)
    }
}

/// A handle on NOR flash: the library's [`FlashBlockDevice`] over a
/// simulated chip, with `Pending` injected in front of it (the real
/// one is always `Ready`; an async board driver need not be).
pub struct NorHandle<const B: usize, const N: usize> {
    world: Shared,
    inner: FlashBlockDevice<NorChip<B>, B, N>,
}

impl<const B: usize, const N: usize> NorHandle<B, N> {
    fn pending(&self) -> bool {
        let mut w = self.world.borrow_mut();
        w.powered && w.pending()
    }
}

impl<const B: usize, const N: usize> BlockDevice for NorHandle<B, N> {
    type Error = FlashError<SimError>;
    const BLOCK: usize = B;

    fn poll_read_block(
        &self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &mut [u8],
    ) -> Poll<Result<(), Self::Error>> {
        if self.pending() {
            return Poll::Pending;
        }
        self.inner.poll_read_block(cx, id, buf)
    }

    fn poll_write_block(
        &mut self,
        cx: &mut Context<'_>,
        id: u64,
        buf: &[u8],
    ) -> Poll<Result<(), Self::Error>> {
        if self.pending() {
            self.world.borrow_mut().start_write(id, buf);
            return Poll::Pending;
        }
        self.inner.poll_write_block(cx, id, buf)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.pending() {
            return Poll::Pending;
        }
        self.inner.poll_flush(cx)
    }
}

impl<const B: usize, const N: usize> SimDevice for NorHandle<B, N> {
    type E = FlashError<SimError>;

    fn open(world: &Shared) -> Self {
        Self {
            world: world.clone(),
            inner: FlashBlockDevice::new(
                NorChip {
                    world: world.clone(),
                },
                0,
            ),
        }
    }

    fn sim_error(e: &Self::E) -> Option<SimError> {
        match e {
            FlashError::Device(s) => Some(*s),
            _ => None,
        }
    }
}
