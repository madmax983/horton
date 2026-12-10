"""Tests for monitor.py's power-cut checker: python -m unittest test_monitor"""
import unittest

from monitor import BOOT, Checker


def run(lines):
    c = Checker()
    verdicts = [v for v in (c.line(line) for line in lines) if v]
    return c, verdicts


class CheckerTest(unittest.TestCase):
    def test_fresh_chip_owes_nothing(self):
        c, v = run([BOOT, "recovered none", "BOARD PASS boot #1"])
        self.assertEqual((c.cut_ok, c.cut_bad, v), (0, 0, []))

    def test_recovery_at_or_past_the_last_ack_passes(self):
        c, _ = run([BOOT, "recovered none", "ack 0", "ack 5", BOOT, "recovered 6"])
        self.assertEqual((c.cut_ok, c.cut_bad), (1, 0))

    def test_lost_tail_fails(self):
        c, _ = run([BOOT, "recovered none", "ack 9", BOOT, "recovered 8"])
        self.assertEqual(c.cut_bad, 1)

    def test_boot_interrupted_before_recovery_still_owes_acks(self):
        c, _ = run([BOOT, "ack 123", BOOT, BOOT, "recovered 100"])
        self.assertEqual(c.cut_bad, 1)

    def test_boot_interrupted_after_recovery_still_owes_acks(self):
        c, _ = run([BOOT, "ack 123", BOOT, "recovered 123", BOOT, "recovered 100"])
        self.assertEqual((c.cut_ok, c.cut_bad), (1, 1))

    def test_recovered_none_after_acks_fails(self):
        c, _ = run([BOOT, "ack 3", BOOT, "recovered none"])
        self.assertEqual(c.cut_bad, 1)

    def test_board_fail_is_counted(self):
        c, v = run([BOOT, "BOARD FAIL: verify: slot 5"])
        self.assertEqual(c.fails, 1)
        self.assertTrue(v)


if __name__ == "__main__":
    unittest.main()
