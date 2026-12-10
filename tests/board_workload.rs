//! The ESP32-S3 board smoke's workload (`xtensa-board/src/workload.rs`,
//! ADR-0056), run on the host over the flight recorder's simulated NOR
//! chip. The board runs the same code against its SPI flash; here a
//! power cut can land on any erase or program, torn partway, and the
//! next boot must recover every acknowledged record.

#![allow(clippy::cast_possible_truncation)]

#[allow(dead_code)]
#[path = "../xtensa-board/src/workload.rs"]
mod workload;

#[allow(dead_code)]
#[path = "../examples/flight_recorder/flash.rs"]
mod flash;

use flash::SimFlash;
use horton::flash::FlashBlockDevice;
use horton::profile::{ESP32S3_RAM_BUDGET, Esp32S3Compaction, Esp32S3Db};
use horton::{BlockDevice, Config};
use workload::{
    BootSummary, Failed, SLOTS, decode_record, expected_in_slot, record_key, record_value,
};

/// The sim's sector size (`flash.rs` reads it from the crate root).
const BLOCK: usize = 4096;
/// The board's database: 1 MiB of flash, as `xtensa-board/src/main.rs` places it.
const SECTORS: usize = 256;

type Dev = FlashBlockDevice<SimFlash, BLOCK, SECTORS>;

const fn clock() -> u64 {
    0
}

fn new_db(chip: SimFlash) -> Box<Esp32S3Db<Dev>> {
    Box::new(Esp32S3Db::new(
        Dev::new(chip, 0),
        Config::whole_device(SECTORS as u64),
    ))
}

/// Boots the workload once; returns the summary (or failure), the text
/// it printed, and the chip.
fn boot(chip: SimFlash, ops: u64) -> (Result<BootSummary, Failed>, String, SimFlash) {
    let mut db = new_db(chip);
    let mut comp = Box::new(Esp32S3Compaction::new());
    let mut out = String::new();
    let r = workload::boot(&mut db, &mut comp, &mut out, clock, ops);
    (r, out, db.into_device().into_flash())
}

/// The last `ack <n>` line in `out`.
fn last_ack(out: &str) -> Option<u64> {
    out.lines()
        .filter_map(|l| l.strip_prefix("ack "))
        .filter_map(|n| n.parse().ok())
        .next_back()
}

#[test]
fn the_shape_fits_the_board_partition() {
    assert!(
        Esp32S3Db::<Dev>::MIN_DEVICE_BLOCKS <= SECTORS as u64,
        "the ESP32-S3 profile needs {} sectors, the board gives it {SECTORS}",
        Esp32S3Db::<Dev>::MIN_DEVICE_BLOCKS
    );
}

#[test]
fn record_model_names_the_latest_write_per_slot() {
    assert_eq!(expected_in_slot(0, None), None);
    assert_eq!(expected_in_slot(5, Some(4)), None);
    assert_eq!(expected_in_slot(4, Some(4)), Some(4));
    assert_eq!(expected_in_slot(3, Some(4)), Some(3));
    // One lap later every slot holds its second record.
    assert_eq!(expected_in_slot(3, Some(SLOTS + 4)), Some(SLOTS + 3));
    assert_eq!(expected_in_slot(5, Some(SLOTS + 4)), Some(5));
    assert_eq!(expected_in_slot(SLOTS - 1, Some(SLOTS)), Some(SLOTS - 1));
    assert_eq!(&record_key(7), b"r/007");
    assert_eq!(&record_key(255), b"r/255");
    for n in [0, 1, 255, 256, 99_999] {
        assert_eq!(decode_record(&record_value(n)), Some(n));
    }
    let mut torn = record_value(42);
    torn[20] ^= 1;
    assert_eq!(decode_record(&torn), None);
    assert_eq!(decode_record(&torn[..10]), None);
}

#[test]
fn a_fresh_chip_passes_and_the_next_boot_recovers_the_stream() {
    let (r, out, chip) = boot(SimFlash::ram(SECTORS), 600);
    assert_eq!(
        r,
        Ok(BootSummary {
            boot: 1,
            recovered: None,
            last_ack: Some(599),
        }),
        "{out}"
    );
    assert!(out.contains("BOARD PASS boot #1"), "{out}");
    assert!(out.contains("stream done"), "{out}");
    let (r, out, _) = boot(chip, 50);
    assert_eq!(
        r,
        Ok(BootSummary {
            boot: 2,
            recovered: Some(599),
            last_ack: Some(649),
        }),
        "{out}"
    );
}

#[test]
fn the_ram_report_counts_what_the_profile_test_counts() {
    let mut db = new_db(SimFlash::ram(SECTORS));
    let mut comp = Box::new(Esp32S3Compaction::new());
    let mut out = String::new();
    let peak = workload::ram_report(&mut db, &mut comp, &mut out);
    assert!(peak <= ESP32S3_RAM_BUDGET, "{out}");
    assert!(out.contains("ram: future flush="), "{out}");
    assert!(out.contains(&format!("= {peak} bytes")), "{out}");
}

/// Power cuts across the suite, the stream, its flushes and its
/// compactions, torn at three depths. Every acked record survives and
/// the next boot passes.
#[test]
fn every_power_cut_recovers_every_ack() {
    // A first boot so later cuts land on a database with history.
    let (r, out, mut chip) = boot(SimFlash::ram(SECTORS), 300);
    assert!(r.is_ok(), "{out}");
    let mut cuts = 0;
    for (i, after) in (1..=1200u64).step_by(37).enumerate() {
        let tear = [0u8, 128, 255][i % 3];
        chip.cut_power_after(after, tear);
        let (r, out, mut c) = boot(chip, 400);
        assert!(r.is_err(), "the cut after {after} ops never landed: {out}");
        assert!(!c.powered());
        let acked = last_ack(&out);
        c.restore_power();
        let (r, out2, c) = boot(c, 20);
        let summary = r.unwrap_or_else(|_| panic!("boot after a cut at op {after}:\n{out2}"));
        if let Some(a) = acked {
            let got = summary.recovered.expect("acked records exist");
            assert!(
                got >= a,
                "ack {a} lost: recovered {got} (cut at op {after})"
            );
        }
        chip = c;
        cuts += 1;
    }
    assert!(cuts > 30);
}

/// A slot that goes back to an older record is a lost write, and the
/// verify step says so.
#[test]
fn a_lost_write_fails_the_next_boot() {
    let (r, out, chip) = boot(SimFlash::ram(SECTORS), 300);
    assert!(r.is_ok(), "{out}");
    // Slot 5 holds record 261 now; put record 5 back.
    let mut db = new_db(chip);
    workload::block_on(db.open()).expect("open");
    workload::block_on(db.put(&record_key(5), &record_value(5))).expect("put");
    let chip = db.into_device().into_flash();
    let (r, out, _) = boot(chip, 0);
    assert_eq!(r, Err(Failed), "{out}");
    assert!(
        out.contains("BOARD FAIL: verify: slot 5 holds Some(5)"),
        "{out}"
    );
}

/// The device type the board uses is a `BlockDevice` of 4 KiB sectors.
#[test]
fn the_board_device_uses_flash_sectors() {
    assert_eq!(<Dev as BlockDevice>::BLOCK, 4096);
}
