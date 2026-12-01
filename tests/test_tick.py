"""Tests for Tick parsing/validation (market_data.tick)."""

import unittest
from datetime import datetime, timezone

from market_data.tick import Tick


class TestTickParsing(unittest.TestCase):
    def test_valid_tick(self):
        tick = Tick.from_dict({
            "instrument": "INFY",
            "timestamp": "2026-11-17T09:15:00.125Z",
            "ltp": 25999.50, "ltq": 25,
        })
        self.assertEqual(tick.instrument, "INFY")
        self.assertEqual(
            tick.timestamp, datetime(2026, 11, 17, 9, 15, 0, 125000,
                                     tzinfo=timezone.utc))
        self.assertEqual(tick.ltp, 25999.50)
        self.assertEqual(tick.ltq, 25)

    def test_round_trip(self):
        data = {"instrument": "TCS", "timestamp": "2026-11-17T09:15:00.125Z",
                "ltp": 4120.0, "ltq": 10}
        self.assertEqual(Tick.from_dict(data).to_dict(), data)

    def test_naive_timestamp_treated_as_utc(self):
        tick = Tick.from_dict({"instrument": "INFY",
                               "timestamp": "2026-11-17T09:15:00",
                               "ltp": 100.0, "ltq": 1})
        self.assertEqual(tick.timestamp.tzinfo, timezone.utc)

    def test_rejects_non_object(self):
        for bad in (None, "INFY", [1, 2], 42):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Tick.from_dict(bad)

    def test_rejects_bad_instrument(self):
        for bad in ("", "   ", None, 123):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Tick.from_dict({"instrument": bad,
                                "timestamp": "2026-11-17T09:15:00Z",
                                "ltp": 100.0, "ltq": 1})

    def test_rejects_bad_timestamp(self):
        for bad in ("not-a-date", "2026-13-40T99:99:99Z", 123, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Tick.from_dict({"instrument": "INFY", "timestamp": bad,
                                "ltp": 100.0, "ltq": 1})

    def test_rejects_bad_price(self):
        for bad in (0, -5.0, float("nan"), float("inf"), "100", True, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Tick.from_dict({"instrument": "INFY",
                                "timestamp": "2026-11-17T09:15:00Z",
                                "ltp": bad, "ltq": 1})

    def test_rejects_bad_quantity(self):
        for bad in (-1, 1.5, "10", True, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                Tick.from_dict({"instrument": "INFY",
                                "timestamp": "2026-11-17T09:15:00Z",
                                "ltp": 100.0, "ltq": bad})

    def test_zero_quantity_allowed(self):
        tick = Tick.from_dict({"instrument": "INFY",
                               "timestamp": "2026-11-17T09:15:00Z",
                               "ltp": 100.0, "ltq": 0})
        self.assertEqual(tick.ltq, 0)


if __name__ == "__main__":
    unittest.main()
