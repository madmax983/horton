# ADR-0056: A board smoke runs horton on a real ESP32-S3's own flash

Status: Accepted (2026-12-10)

## Context

horton has never run on ESP32-S3 silicon. What exists:

- `xtensa-check.sh` proves the library compiles for
  `xtensa-esp32s3-none-elf`.
- `xtensa-smoke/` boots under Espressif's QEMU and drives a `Db` on a
  RAM disk. QEMU does not emulate the `SPI_MEM` user-command path, so
  it never touches `esp32s3::SpiFlash`.
- `SpiFlash` is tested only against a host mock (`tests/esp32s3.rs`).
- The RAM figures (`tests/profile.rs`, 84,168 bytes at v0.22) are
  `size_of` on a 64-bit host, while `BUDGET.md` says the xtensa layout
  is the same.

So the flash driver's register sequences, behaviour across real power
loss, flash timing, and the RAM numbers on the 32-bit target are all
unverified. A board is now available, so there needs to be something to
flash and a procedure to follow.

## Decision

- **A second firmware crate, `xtensa-board/`**, separate from the QEMU
  smoke so that smoke's layout and script stay as they are. It is a
  ROM-loaded image: esptool's `elf2image` output is written at flash
  offset 0x0 and the ROM jumps straight to `_start`, with no
  second-stage bootloader and no esp-hal. That is the same boot path
  the QEMU smoke takes, so the new parts are only the silicon ones.
- **Silicon-only setup**, all in `main.rs`: the RTC, timer-group and
  super watchdogs are disabled, because with no second-stage
  bootloader they reset the chip within seconds. The image lives in
  SRAM1 only and leaves SRAM0 and SRAM2 alone, since the caches and the
  ROM can claim them. Code and literal pools go through the instruction
  bus (IRAM from `0x4037_8000`), which allows only aligned 32-bit
  access. Strings, statics and `.bss` go through the data bus, at the
  DRAM alias of the first byte after the code. The stack is DRAM
  `0x3FCE_0000..0x3FCF_0000`. (The QEMU smoke keeps everything on the
  instruction bus, which QEMU does not police.) The loaded image stays below the ROM loader's stack
  (DRAM `0x3FCE_9710`), so loading cannot overwrite the loader. The
  stack does reuse the ROM's stack and data, which is safe because
  nothing calls the ROM, and `_start` clears the older bits of
  `WINDOWSTART` so the ROM's register windows are never spilled into
  it. Output goes to UART0 and to the USB-Serial-JTAG console,
  because boards differ in which port they wire to USB. Each boot waits
  4 s before printing so a host serial port can come back after a
  power cut.
- **The database is the shipped profile on the chip's own flash**:
  `Esp32S3Db` over `FlashBlockDevice<SpiFlash<Mmio>, 4096, 256>`, 1 MiB
  at offset 0x10_0000, `Config::whole_device(256)`. `Mmio` is the only
  board code between horton and the registers.
- **The workload is register-free (`workload.rs`)**, so the host runs
  the same code (`tests/board_workload.rs`, over the flight recorder's
  simulated NOR chip with torn power cuts). Each boot:
  1. opens and checks invariants;
  2. bumps a boot counter;
  3. verifies a record stream against a model: record `n` goes to slot
     `n % 256` in order, so the highest record found fixes what each
     slot must hold, and a lost or reappearing write fails the boot;
  4. runs a suite (put, get, overwrite, delete, range delete, snapshot
     reads before and after flush and a requested compaction, forward
     and reverse scans, cleanup) and prints `BOARD PASS`;
  5. writes 3,000 more records, printing `ack <n>` after each durable
     `put`.
- **Tail loss is checked from outside.** The model catches holes but
  not a lost tail, since a shorter stream is still consistent. The ack
  lines carry what the device promised. `monitor.py` (pyserial) logs
  the console, reconnects when the port drops, and checks that each
  boot's `recovered` is at least the last ack it saw.
- **RAM is measured on the target.** The firmware prints the same
  `size_of` sum as `tests/profile.rs` (structs plus the largest set of
  futures that can be live at once), plus the image and `.bss` sizes and
  a painted-stack high-water mark.
- **CI builds the image.** `xtensa.yml` gains a `board` job that builds
  the firmware, runs `elf2image`, and uploads `horton-board.bin`, the
  ELF and `monitor.py` as an artifact. The workflow now also runs on
  pull requests that touch the ESP32-S3 port, not only by hand.

## Consequences

- A board can be tested with only esptool installed. The runbook is
  `docs/esp32s3-board-runbook.md`.
- Writing the image at 0x0 replaces whatever bootloader the board had.
  Flashing any normal application restores it.
- The ROM leaves the CPU at 40 MHz and the flash in its boot mode, so
  the timings measure horton's worst case, not a tuned application.
- `SpiFlash` reads with plain `0x03` commands on SPI1, so modules with
  octal flash (the `...R8V`/`...R16V` parts) are not supported.
- The workload spends flash endurance on purpose: about 3,000 sector
  erases per boot, spread over the WAL. That is small against
  100,000-cycle NOR, but the stream stops after each boot's 3,000
  records, so leaving the board running wears nothing.
- The power-cut check cannot tell a lost tail from a lost UART line:
  an ack still in the UART FIFO at the cut never reaches the host, so
  the check is "recovered ≥ last ack seen", never "= last ack".
- The firmware crate builds only with the ESP toolchain, so the
  register code (`main.rs`) is covered by the CI build, not by host
  tests. The workload, which is most of the logic, is covered on the
  host.
- `tests/board_workload.rs` reaches outside the package
  (`xtensa-board/`), so it is excluded from the published crate.

## References

- `xtensa-board/`, `tests/board_workload.rs`, `.github/workflows/xtensa.yml`
- `docs/esp32s3-board-runbook.md`
- `src/esp32s3.rs`, `src/flash.rs`, `src/profile.rs`, `BUDGET.md`
- ADR-0001 (poll-based device), ADR-0012 (NOR endurance)
- SPEC §"Targets"
