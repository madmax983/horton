# Runbook: horton on a real ESP32-S3

This is the first test of horton on silicon (ADR-0056). It flashes the
board smoke (`xtensa-board/`) onto an ESP32-S3, runs horton's ESP32-S3
profile on 1 MiB of the chip's own SPI flash, and checks four things:

1. The SPI flash driver (`horton::esp32s3::SpiFlash`) works on real NOR.
2. Writes, reads, deletes, range deletes, snapshots, flush, compaction
   and both scan directions behave as they do on the host.
3. Every acknowledged write survives a reset or a power cut.
4. horton's RAM use on the 32-bit target, compared with the 84,168
   bytes that `tests/profile.rs` measures on a 64-bit host.

Commands are for Windows PowerShell. On Linux or macOS use `python3`
for `py`, and a port such as `/dev/ttyUSB0` or `/dev/cu.usbserial-*`
for `COM5`.

## 0. What you need

- An ESP32-S3 board with **quad SPI flash of 4 MB or more**: for
  example an ESP32-S3-DevKitC-1 N8, N8R8 or N16R8. PSRAM does not
  matter. Modules with **octal flash** (part numbers ending in `V`, such
  as N16R16V or N32R8V) are not supported: the driver reads with
  single-line `0x03` commands.
- A USB data cable. If the board has two USB ports, use the one marked
  **UART** (a CP210x or CH34x bridge). The **USB** port works too: the
  firmware prints to both.
- Python 3.10 or newer (`py --version`).
- No Rust toolchain, unless you want to build the firmware yourself
  (section 9). CI builds the image.

The test overwrites the board's bootloader at offset 0x0 and erases
1 MiB at 0x10_0000. To keep what is on the board now, back it up first
(step 3).

## 1. Install esptool

```powershell
py -m pip install "esptool>=5,<6"
py -m esptool version
```

esptool also brings pyserial, which `monitor.py` needs. esptool 5
spells commands with dashes (`write-flash`); this runbook uses those.

## 2. Get the image

Download the `horton-board` artifact from the **xtensa** workflow on
GitHub (Actions, then xtensa, then the latest green run, then
Artifacts). With the GitHub CLI:

```powershell
mkdir $HOME\horton-board; cd $HOME\horton-board
gh run list -R madmax983/horton --workflow xtensa.yml --limit 5
gh run download <run-id> -R madmax983/horton -n horton-board
dir   # horton-board.bin, horton-board.elf, monitor.py
```

## 3. Find the port and check the chip

Plug the board in, then:

```powershell
py -m serial.tools.list_ports -v
```

The board is the new `COMx` (Silicon Labs CP210x, WCH CH34x, or "USB
JTAG/serial debug unit" for the native port). If no port appears,
install the CP210x or CH34x driver. The examples below use `COM5`.

```powershell
py -m esptool --port COM5 chip-id
py -m esptool --port COM5 flash-id
```

`chip-id` must say `ESP32-S3`. `flash-id` prints the detected flash
size; it must be 4MB or more.

Optional backup of the whole flash (takes a few minutes; for 8 MB
flash use `0x800000`):

```powershell
py -m esptool --port COM5 read-flash 0 0x800000 backup.bin
```

If esptool cannot connect, hold **BOOT**, tap **RST**, release
**BOOT**, and try again.

## 4. Erase the database region and flash the image

```powershell
py -m esptool --chip esp32s3 --port COM5 erase-region 0x100000 0x100000
py -m esptool --chip esp32s3 --port COM5 --after no-reset write-flash 0x0 horton-board.bin
```

`erase-region` gives the database a blank start: whatever an earlier
application left at 0x10_0000 would otherwise be read as a damaged
database. Erase it again whenever you want to start from zero.
`--after no-reset` leaves the chip waiting, so the monitor can be
started before the first boot.

## 5. Start the monitor

In a second PowerShell window, in the same folder:

```powershell
py monitor.py COM5 --log run1.log
```

Then press **RST** on the board. Every boot waits 4 seconds before
it prints anything. That gives the PC time to find the port again
after a power cut.

The monitor timestamps every line, appends it to the log, survives the
port disappearing, and prints a `>>>` verdict line at each check.
Ctrl-C prints a summary, for example
`boots 12, BOARD PASS 12, BOARD FAIL 0, power-cut checks 11 pass / 0 fail -> OK`.

## 6. Test 1: first boot

Before the firmware's output, the ROM prints its own lines, ending with
something like `entry 0x4037....`. Then the firmware prints:

```
horton ESP32-S3 board smoke: booted (reset reason 1: power-on)
flash: database at 0x100000, 256 sectors of 4096 bytes
ram: Db=... Scan=... Compaction=...
ram: future open=...            (one line per public future)
ram: peak = structs ... + max(flush ..., get+scan ...) = ... bytes
ram: image ... bytes (code ..., rodata+data ...), bss ... bytes, Db+Compaction statics ...
open: 12 ms, recovered_records=0 max_seq=0 l0_tables=0
boot #1
verify: 256 slots consistent in 3 ms
recovered none
suite: put/get 10 keys ok (51 ms per put)
suite: snapshot isolation ok
suite: flush 230 ms, compaction 900 ms, snapshot still ok
suite: forward and reverse scans ok
BOARD PASS boot #1
ack 0
ack 1
...
stats: 256 records, 60 ms avg, 700 ms worst (put + any flush/compaction step)
...
ack 2999
verify: 256 slots consistent in 40 ms
stream done: 3000 records, verified; idle
stack: high-water ... of 65520 bytes
idle: done; reset or cut power to boot again
```

The timings above are only examples. A sector erase is 30 to 400 ms on
this class of NOR, and the ROM leaves the CPU at 40 MHz.

**Pass:** `BOARD PASS boot #1`, then `stream done`, and no
`BOARD FAIL` line. The 3,000 records take a few minutes.

## 7. Test 2: resets and power cuts

Each boot verifies what earlier boots wrote, then writes 3,000 more
records. Interrupt it while the `ack` lines scroll:

1. **Reset**, 3 times: press **RST** at a random moment during the
   acks.
2. **Power cut**, 10 times: unplug the USB cable at a random moment
   during the acks, wait 2 seconds, plug it back in. Spread the cuts:
   some right after a `stats` line, some in the first seconds after
   `BOARD PASS`, some late in the stream. A cut during a flush or a
   compaction step is the interesting case. The `stats` worst-case
   column shows when those happen.
3. **Clean restart**, once: let a boot reach `stream done`, then unplug
   and replug.

After every interruption the monitor prints one of these:

```
>>> POWER-CUT CHECK PASS: highest ack 4211, recovered 4212 (1 more were durable but unacked)
>>> POWER-CUT CHECK FAIL: record 4211 was acked, boot recovered 4190
```

**Pass**, for every interruption:

- `>>> POWER-CUT CHECK PASS`. `recovered` may be a few higher than the
  highest ack seen so far: a `put` can be durable before its `ack` line reaches
  the PC, and up to about 10 lines can still be in the UART buffer at
  the cut. It must never be lower.
- The boot's `verify: 256 slots consistent` and `BOARD PASS` lines.
  The verify step catches a lost write in the middle of the stream, or
  an old value that comes back.
- After the clean restart (step 3), `recovered` equals the last ack
  exactly.

The boot counter (`boot #n`) goes up by one each time, including the
first boot after a cut.

If the monitor shows `--- COM5 gone` and then `--- COM5 open`, that is
it reconnecting after the cut, as expected. A reset with **RST** does
not drop the port on the UART connector.

## 8. Recording RAM

Copy every `ram:` line and the `stack:` line from the first boot's log.
They mean:

| Line | Meaning | Compare with |
| --- | --- | --- |
| `ram: Db / Scan / Compaction` | `size_of` of horton's structs on xtensa | `tests/profile.rs` on the host (64-bit): Db 25,976, Scan 10,880, Compaction 39,896. The board's `Db` also holds its flash device, a few bytes more |
| `ram: future <name>` | Each public future's size on xtensa | `cargo test --test profile -- --nocapture` |
| `ram: peak` | Structs plus the largest set of futures live at once: the same formula as the host's | **84,168 bytes** on the host. The budget is 114,688 (`ESP32S3_RAM_BUDGET`) |
| `ram: image` | Firmware code, rodata and data, loaded into SRAM | |
| `ram: bss` | Zeroed statics: horton's `Db` and `Compaction` are most of it | |
| `stack: high-water` | Deepest stack use, from a painted stack. It holds the futures while they run | 65,520 bytes reserved |

The peak should come out **lower** on xtensa than on the host: pointers
and `usize` are 4 bytes instead of 8. If it is higher, that is a
finding. `BUDGET.md` assumes the layouts are the same.

The firmware's total SRAM use is roughly
`image + bss + stack high-water`, out of the ESP32-S3's 512 KiB.

## 9. Building the firmware yourself (optional)

Needed only to change the firmware. On Windows:

1. Install Rust from <https://rustup.rs>.
2. Install espup: download `espup-x86_64-pc-windows-msvc.exe` from
   <https://github.com/esp-rs/espup/releases>, rename it `espup.exe`,
   and put it on `PATH`. (`cargo install espup --locked` also works if
   you have the Visual Studio C++ build tools.)
3. `espup install --targets esp32s3`. This installs the `esp` Rust
   toolchain and the Xtensa GCC linker, and writes
   `$HOME\export-esp.ps1`.
4. In every new PowerShell window: `. $HOME\export-esp.ps1`
5. Build and make the image:

   ```powershell
   cd horton\xtensa-board
   $env:CARGO_INCREMENTAL = "0"
   cargo build --release
   py -m esptool --chip esp32s3 elf2image --flash-mode dio --flash-freq 80m --flash-size 4MB -o horton-board.bin target\xtensa-esp32s3-none-elf\release\horton-board
   ```

`xtensa-board/rust-toolchain.toml` selects the `esp` toolchain, so a
plain `cargo` works there. Building in WSL works the same way with
`~/export-esp.sh`. Then flash from Windows (step 4), which needs no USB
passthrough.

## 10. Troubleshooting

| Symptom | Likely cause | What to do |
| --- | --- | --- |
| Nothing after the ROM's `entry 0x...` line, even after 4 s | Output is going to the other USB port | Try the other port. The firmware prints to both |
| ROM prints `invalid header` or loops on `waiting for download` | Image not at 0x0, or BOOT held down | Re-run step 4; release BOOT, press RST |
| Boot loops with `rst:0x10 (RTCWDT_RTC_RST)` or `rst:0x7 (TG0WDT_SYS_RST)` | A watchdog fired: `watchdogs_off` missed one | Send the log; this is a firmware bug |
| `BOARD FAIL: open: Device(Device(WriteEnableFailed))` | The flash ignored write-enable: write protection, or octal flash | Check the module part number; send the log |
| `BOARD FAIL: open: Device(Device(Timeout))` | An SPI1 command never finished | Send the log; this is a driver finding |
| `BOARD FAIL: open: CorruptManifest` (or another `Corrupt...`) on the first boot | Old data at 0x10_0000 | Re-run `erase-region` (step 4) |
| The same `Corrupt...` after a power cut | horton failed to recover | **Keep the log and don't erase.** Back up the region with `py -m esptool --port COM5 read-flash 0x100000 0x100000 db.bin` and report it |
| `BOARD FAIL: verify: slot ... (a write was lost or came back)` | Recovery lost or resurrected a write | Same as above: keep the log, dump the region |
| `>>> POWER-CUT CHECK FAIL` | An acknowledged write was lost | Same as above |
| `BOARD FAIL: panic at ...` | A bug the workload hit | Send the log |
| esptool: `Failed to connect` | The auto-reset circuit did not work | Hold BOOT, tap RST, release BOOT, retry |

## 11. Putting the board back

Flash any normal application (Arduino, ESP-IDF, esp-hal) and its
bootloader replaces this image. To restore a backup from step 3:

```powershell
py -m esptool --port COM5 write-flash 0 backup.bin
```

## 12. Reporting

Report the result with:

- The board and module (for example "DevKitC-1, ESP32-S3-WROOM-1 N16R8").
- The `flash-id` output.
- `run1.log` (the whole log, including the monitor's summary line).
- The `ram:` and `stack:` lines.

A clean result is every boot with `BOARD PASS`, every interruption with
`POWER-CUT CHECK PASS`, and a summary ending in `OK`.
