//! Horton ESP32-S3 board smoke: the silicon counterpart of the QEMU
//! smoke in `xtensa-smoke/` (ADR-0056).
//!
//! The ROM bootloader loads this image from flash offset 0x0 and jumps to
//! `_start`, which installs a stack and enters `board_main`. That turns
//! the watchdogs off, prints a RAM report, and runs the workload in
//! `workload.rs` against the chip's own SPI flash through
//! `horton::esp32s3::SpiFlash`: 1 MiB from offset 0x10_0000. Output goes
//! to UART0 (the board's "UART" USB port) and to the USB-Serial-JTAG
//! console (the "USB" port), at 115200 baud.
//!
//! Every line that matters starts with `BOARD PASS`, `BOARD FAIL`,
//! `ack`, `recovered`, `ram:` or `stack:`; `monitor.py` reads them.

#![no_std]
#![no_main]
#![feature(asm_experimental_arch)]

mod workload;

use core::arch::asm;
use core::fmt::{self, Write as _};
use core::sync::atomic::{AtomicBool, Ordering};

use horton::esp32s3::{RegBus, SpiFlash, SPI1_BASE};
use horton::flash::FlashBlockDevice;
use horton::profile::{Esp32S3Compaction, Esp32S3Db};
use horton::Config;

/// Where the database starts in flash: 1 MiB in, clear of this image.
const DB_BASE: u32 = 0x10_0000;
/// Sectors the database owns: 256 x 4 KiB = 1 MiB.
const DB_SECTORS: usize = 256;
/// Stream records per boot: a few minutes of writes to cut power in.
const STREAM_OPS: u64 = 3000;

// ---------------------------------------------------------------------------
// Registers
// ---------------------------------------------------------------------------

fn reg_read(addr: usize) -> u32 {
    // SAFETY: `addr` is one of the fixed, aligned peripheral registers
    // named in this file.
    unsafe { core::ptr::read_volatile(addr as *const u32) }
}

fn reg_write(addr: usize, v: u32) {
    // SAFETY: as in `reg_read`.
    unsafe { core::ptr::write_volatile(addr as *mut u32, v) }
}

/// SPI1 through volatile MMIO: all `SpiFlash` needs from the board.
struct Mmio;

impl RegBus for Mmio {
    fn read(&self, offset: usize) -> u32 {
        reg_read(SPI1_BASE + offset)
    }
    fn write(&self, offset: usize, value: u32) {
        reg_write(SPI1_BASE + offset, value);
    }
}

// Watchdogs. In flash boot the ROM arms the RTC watchdog and timer group
// 0's, and the super watchdog runs from reset; with no second-stage
// bootloader to tame them they reset the chip within seconds.
const RTC_CNTL: usize = 0x6000_8000;
const RTC_WDTCONFIG0: usize = RTC_CNTL + 0x98;
const RTC_WDTWPROTECT: usize = RTC_CNTL + 0xB0;
const RTC_SWD_CONF: usize = RTC_CNTL + 0xB4;
const RTC_SWD_WPROTECT: usize = RTC_CNTL + 0xB8;
const RTC_RESET_STATE: usize = RTC_CNTL + 0x38;
const WDT_KEY: u32 = 0x50D8_3AA1;
const SWD_KEY: u32 = 0x8F1D_312A;
const SWD_AUTO_FEED_EN: u32 = 1 << 31;
const TIMG0: usize = 0x6001_F000;
const TIMG1: usize = 0x6002_0000;
const TIMG_WDTCONFIG0: usize = 0x48;
const TIMG_WDTWPROTECT: usize = 0x64;

fn watchdogs_off() {
    reg_write(RTC_WDTWPROTECT, WDT_KEY);
    reg_write(RTC_WDTCONFIG0, 0); // WDT_EN and FLASHBOOT_MOD_EN off
    reg_write(RTC_WDTWPROTECT, 0);
    reg_write(RTC_SWD_WPROTECT, SWD_KEY);
    reg_write(RTC_SWD_CONF, reg_read(RTC_SWD_CONF) | SWD_AUTO_FEED_EN);
    reg_write(RTC_SWD_WPROTECT, 0);
    for t in [TIMG0, TIMG1] {
        reg_write(t + TIMG_WDTWPROTECT, WDT_KEY);
        reg_write(t + TIMG_WDTCONFIG0, 0);
        reg_write(t + TIMG_WDTWPROTECT, 0);
    }
}

fn reset_reason() -> (u32, &'static str) {
    let code = reg_read(RTC_RESET_STATE) & 0x3F;
    let name = match code {
        1 => "power-on",
        3 => "software system reset",
        7 | 8 => "timer-group watchdog",
        9 => "RTC watchdog",
        12 => "software CPU reset",
        15 => "brown-out",
        16 => "RTC watchdog (RTC)",
        18 => "super watchdog",
        21 | 22 => "USB reset",
        _ => "other",
    };
    (code, name)
}

// System timer unit 0 counts at 16 MHz from reset.
const SYSTIMER: usize = 0x6002_3000;
const SYSTIMER_CONF: usize = SYSTIMER;
const SYSTIMER_UNIT0_OP: usize = SYSTIMER + 0x04;
const SYSTIMER_UNIT0_HI: usize = SYSTIMER + 0x40;
const SYSTIMER_UNIT0_LO: usize = SYSTIMER + 0x44;

fn now_us() -> u64 {
    reg_write(SYSTIMER_UNIT0_OP, 1 << 30); // UPDATE
    let mut spins = 0;
    while reg_read(SYSTIMER_UNIT0_OP) & (1 << 29) == 0 {
        spins += 1;
        if spins > 10_000 {
            return 0; // timer not running: timings print as 0
        }
    }
    let hi = u64::from(reg_read(SYSTIMER_UNIT0_HI) & 0xF_FFFF);
    let lo = u64::from(reg_read(SYSTIMER_UNIT0_LO));
    ((hi << 32) | lo) / 16
}

// ---------------------------------------------------------------------------
// Console: UART0 and USB-Serial-JTAG
// ---------------------------------------------------------------------------

const UART0_FIFO: usize = 0x6000_0000;
const UART0_STATUS: usize = 0x6000_001C;
const USB_EP1: usize = 0x6003_8000;
const USB_EP1_CONF: usize = 0x6003_8004;
const USB_WR_DONE: u32 = 1 << 0;
const USB_IN_FREE: u32 = 1 << 1;

/// Set once the USB console stops draining (no host reading), so writes
/// stop waiting for it until it drains again.
static USB_STALLED: AtomicBool = AtomicBool::new(false);

fn uart_putc(b: u8) {
    // STATUS[25:16] is the TX FIFO fill level (depth 128).
    while (reg_read(UART0_STATUS) >> 16) & 0x3FF >= 127 {
        core::hint::spin_loop();
    }
    reg_write(UART0_FIFO, u32::from(b));
}

fn usb_putc(b: u8) {
    let mut spins = 0u32;
    while reg_read(USB_EP1_CONF) & USB_IN_FREE == 0 {
        if USB_STALLED.load(Ordering::Relaxed) || spins > 200_000 {
            USB_STALLED.store(true, Ordering::Relaxed);
            return;
        }
        spins += 1;
    }
    USB_STALLED.store(false, Ordering::Relaxed);
    reg_write(USB_EP1, u32::from(b));
    if b == b'\n' {
        reg_write(USB_EP1_CONF, USB_WR_DONE);
    }
}

struct Console;

impl fmt::Write for Console {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        for &b in s.as_bytes() {
            if b == b'\n' {
                uart_putc(b'\r');
                usb_putc(b'\r');
            }
            uart_putc(b);
            usb_putc(b);
        }
        Ok(())
    }
}

#[panic_handler]
fn panic(info: &core::panic::PanicInfo) -> ! {
    let _ = write!(Console, "\nBOARD FAIL: panic");
    if let Some(loc) = info.location() {
        let _ = write!(Console, " at {}:{}", loc.file(), loc.line());
    }
    let _ = writeln!(Console, ": {}", info.message());
    halt();
}

fn halt() -> ! {
    loop {
        core::hint::spin_loop();
    }
}

// ---------------------------------------------------------------------------
// Entry
// ---------------------------------------------------------------------------

extern "C" {
    static mut _bss_start: u8;
    static mut _bss_end: u8;
    static _image_start: u8;
    static _text_end: u8;
    static _data_start: u8;
    static _image_end: u8;
    static mut _stack_bottom: u32;
    static _stack_top: u8;
}

/// Interrupts off, a known `PS` (window overflow on), our own stack.
///
/// `WINDOWSTART` keeps only this frame's register window live, so the
/// ROM loader's frames are never spilled. Their stack (DRAM
/// `0x3FCE_9710..0x3FCE_B710`) lies inside ours, and a late spill would
/// land in it.
#[no_mangle]
pub extern "C" fn _start() -> ! {
    // SAFETY: runs once, first; the new stack is reserved by memory.x,
    // and nothing below this frame is ever returned to.
    unsafe {
        asm!(
            "movi {t}, 0",
            "wsr {t}, INTENABLE",
            "movi {t}, 0x40",
            "slli {t}, {t}, 12",
            "wsr {t}, PS",
            "rsr {t}, WINDOWBASE",
            "ssl {t}",
            "movi {u}, 1",
            "sll {u}, {u}",
            "wsr {u}, WINDOWSTART",
            "rsync",
            "mov a1, {top}",
            t = out(reg) _,
            u = out(reg) _,
            top = in(reg) core::ptr::addr_of!(_stack_top),
            options(nostack, nomem),
        );
        board_main()
    }
}

/// How long a boot waits before it prints anything.
const BOOT_DELAY_US: u64 = 4_000_000;

/// Waits `us` microseconds on the system timer, or spins about as long
/// at the ROM's 40 MHz if the timer is not running.
fn settle(us: u64) {
    let start = now_us();
    if start == 0 && now_us() == 0 {
        for i in 0..us * 10 {
            core::hint::black_box(i);
        }
        return;
    }
    while now_us().saturating_sub(start) < us {
        core::hint::spin_loop();
    }
}

const STACK_PAINT: u32 = 0x5A5A_5A5A;

fn sp() -> usize {
    let sp: usize;
    // SAFETY: reads a1, the stack pointer.
    unsafe { asm!("mov {0}, a1", out(reg) sp, options(nomem, nostack)) };
    sp
}

/// Fills the unused stack below the current frame with a pattern.
fn paint_stack() {
    let mut p = core::ptr::addr_of_mut!(_stack_bottom);
    let end = (sp() - 256) as *mut u32;
    while p < end {
        // SAFETY: [_stack_bottom, sp - 256) is reserved stack nobody uses yet.
        unsafe {
            core::ptr::write_volatile(p, STACK_PAINT);
            p = p.add(1);
        }
    }
}

/// Bytes of stack ever used: from the top down to the deepest word whose
/// paint was overwritten.
fn stack_high_water() -> usize {
    let mut p = core::ptr::addr_of_mut!(_stack_bottom);
    let top = core::ptr::addr_of!(_stack_top) as usize;
    // SAFETY: reads within the reserved stack region.
    unsafe {
        while (p as usize) < top && core::ptr::read_volatile(p) == STACK_PAINT {
            p = p.add(1);
        }
    }
    top - p as usize
}

type Dev = FlashBlockDevice<SpiFlash<Mmio>, 4096, DB_SECTORS>;

static mut DB: Esp32S3Db<Dev> = Esp32S3Db::new(
    Dev::new(
        SpiFlash::new(Mmio, DB_BASE, (DB_SECTORS * 4096) as u32),
        DB_BASE,
    ),
    Config::whole_device(DB_SECTORS as u64),
);
static mut COMPACTION: Esp32S3Compaction = Esp32S3Compaction::new();

/// # Safety
///
/// Call exactly once, from `_start` on the board stack.
unsafe fn board_main() -> ! {
    // .bss is NOLOAD: zero it before any static in it is read.
    unsafe {
        let mut p = core::ptr::addr_of_mut!(_bss_start);
        let end = core::ptr::addr_of_mut!(_bss_end);
        while p < end {
            core::ptr::write_volatile(p, 0);
            p = p.add(1);
        }
    }
    watchdogs_off();
    paint_stack();
    reg_write(
        SYSTIMER_CONF,
        reg_read(SYSTIMER_CONF) | (1 << 31) | (1 << 30),
    );

    // Give the host's serial port time to come back after a power cut
    // (USB re-enumeration), so the monitor sees this boot's first lines.
    settle(BOOT_DELAY_US);

    let mut con = Console;
    let (code, why) = reset_reason();
    let _ = writeln!(
        con,
        "\nhorton ESP32-S3 board smoke: booted (reset reason {code}: {why})"
    );
    let _ = writeln!(
        con,
        "flash: database at 0x{DB_BASE:06x}, {DB_SECTORS} sectors of 4096 bytes"
    );

    // SAFETY: board_main runs once; nothing else touches these statics.
    let db = unsafe { &mut *core::ptr::addr_of_mut!(DB) };
    let comp = unsafe { &mut *core::ptr::addr_of_mut!(COMPACTION) };

    workload::ram_report(db, comp, &mut con);
    // Code is on the instruction bus and data on the data bus, so each
    // span is measured within its own alias.
    let code = core::ptr::addr_of!(_text_end) as usize - core::ptr::addr_of!(_image_start) as usize;
    let data = core::ptr::addr_of!(_image_end) as usize - core::ptr::addr_of!(_data_start) as usize;
    let bss = core::ptr::addr_of!(_bss_end) as usize - core::ptr::addr_of!(_bss_start) as usize;
    let _ = writeln!(
        con,
        "ram: image {} bytes (code {code}, rodata+data {data}), bss {bss} bytes, Db+Compaction statics {}",
        code + data,
        core::mem::size_of_val(db) + core::mem::size_of_val(comp)
    );

    let result = workload::boot(db, comp, &mut con, now_us, STREAM_OPS);
    let _ = writeln!(
        con,
        "stack: high-water {} of 65520 bytes",
        stack_high_water()
    );
    if result.is_ok() {
        let _ = writeln!(con, "idle: done; reset or cut power to boot again");
    }
    halt();
}
