#!/usr/bin/env python3
"""Serial monitor for the horton ESP32-S3 board smoke (xtensa-board/).

Prints the board's output with a timestamp, saves it to a log, survives
the port vanishing while you cut power, and checks every power cut:
the record number a boot reports as `recovered` must be at least the
last `ack` this monitor saw before that boot. Ctrl-C prints a summary.

    python monitor.py COM5                 (Windows)
    python monitor.py /dev/ttyUSB0         (Linux)
    python monitor.py COM5 --log run1.log

Needs pyserial, which `pip install esptool` brings along. DTR and RTS
are held inactive so opening the port neither resets the chip nor puts
it into download mode.
"""
import argparse
import re
import sys
import time

try:
    import serial
except ImportError:
    sys.exit("pyserial is missing: pip install pyserial (or pip install esptool)")

BOOT = "horton ESP32-S3 board smoke: booted"
ACK = re.compile(r"^ack (\d+)$")
RECOVERED = re.compile(r"^recovered (\d+|none)$")


class Checker:
    def __init__(self):
        self.boots = 0
        self.passes = 0
        self.fails = 0
        self.cut_ok = 0
        self.cut_bad = 0
        self.last_ack = None
        self.pending = None  # last ack of the previous boot, to check

    def line(self, text):
        """Returns a verdict line to print, or None."""
        if BOOT in text:
            self.boots += 1
            # A boot interrupted before its `recovered` line still owes
            # the earlier acks: keep the highest one outstanding.
            if self.last_ack is not None:
                self.pending = max(self.pending or 0, self.last_ack)
            self.last_ack = None
            return None
        m = ACK.match(text)
        if m:
            self.last_ack = int(m.group(1))
            return None
        m = RECOVERED.match(text)
        if m and self.pending is not None:
            acked, self.pending = self.pending, None
            got = None if m.group(1) == "none" else int(m.group(1))
            if got is None or got < acked:
                self.cut_bad += 1
                return f">>> POWER-CUT CHECK FAIL: ack {acked} was printed, boot recovered {got}"
            self.cut_ok += 1
            return f">>> POWER-CUT CHECK PASS: last ack seen {acked}, recovered {got} ({got - acked} more were durable but unacked)"
        if text.startswith("BOARD PASS"):
            self.passes += 1
        elif text.startswith("BOARD FAIL"):
            self.fails += 1
            return ">>> BOARD FAIL: stop and keep this log"
        return None

    def summary(self):
        ok = self.fails == 0 and self.cut_bad == 0
        return (
            f"boots {self.boots}, BOARD PASS {self.passes}, BOARD FAIL {self.fails}, "
            f"power-cut checks {self.cut_ok} pass / {self.cut_bad} fail -> "
            + ("OK" if ok else "FAILED")
        )


def open_port(name, baud):
    port = serial.Serial()
    port.port = name
    port.baudrate = baud
    port.timeout = 0.2
    port.dtr = False
    port.rts = False
    port.open()
    return port


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("port")
    ap.add_argument("--baud", type=int, default=115200)
    ap.add_argument("--log", default="board.log")
    args = ap.parse_args()

    check = Checker()
    port = None
    buf = b""
    with open(args.log, "a", encoding="utf-8") as log:
        try:
            while True:
                if port is None:
                    try:
                        port = open_port(args.port, args.baud)
                        print(f"--- {args.port} open (log: {args.log}) ---", flush=True)
                    except (serial.SerialException, OSError):
                        time.sleep(0.2)
                        continue
                try:
                    chunk = port.read(4096)
                except (serial.SerialException, OSError):
                    print(f"--- {args.port} gone (power cut?); waiting for it ---", flush=True)
                    try:
                        port.close()
                    except Exception:
                        pass
                    port = None
                    buf = b""
                    continue
                buf += chunk
                while b"\n" in buf:
                    raw, buf = buf.split(b"\n", 1)
                    text = raw.decode("utf-8", "replace").rstrip("\r")
                    stamp = time.strftime("%H:%M:%S")
                    print(f"{stamp} {text}", flush=True)
                    log.write(f"{stamp} {text}\n")
                    verdict = check.line(text)
                    if verdict:
                        print(verdict, flush=True)
                        log.write(verdict + "\n")
                    log.flush()
        except KeyboardInterrupt:
            pass
        s = check.summary()
        print("\n" + s)
        log.write(s + "\n")
    sys.exit(0 if check.fails == 0 and check.cut_bad == 0 else 1)


if __name__ == "__main__":
    main()
