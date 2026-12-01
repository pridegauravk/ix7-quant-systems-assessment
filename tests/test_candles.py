"""Tests for OHLC candle aggregation (market_data.candles)."""

import unittest
from datetime import datetime, timezone

from market_data.candles import CandleAggregator
from market_data.tick import Tick


def tick(instrument: str, ts: str, ltp: float, ltq: int = 10) -> Tick:
    return Tick.from_dict({"instrument": instrument, "timestamp": ts,
                           "ltp": ltp, "ltq": ltq})


class TestCandleAggregation(unittest.TestCase):
    def test_single_tick_candle(self):
        agg = CandleAggregator()
        self.assertEqual(agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 5)), [])
        candles = agg.flush_partial()
        self.assertEqual(len(candles), 1)
        c = candles[0]
        self.assertEqual((c.open, c.high, c.low, c.close), (100, 100, 100, 100))
        self.assertEqual(c.volume, 5)
        self.assertFalse(c.complete)  # flushed on shutdown, not boundary-closed

    def test_ohlc_math(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:20Z", 105, 20))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:40Z", 98, 30))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:59Z", 102, 40))
        (c,) = agg.flush_partial()
        self.assertEqual((c.open, c.high, c.low, c.close), (100, 105, 98, 102))
        self.assertEqual(c.volume, 100)

    def test_boundary_tick_opens_new_window(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:59.999Z", 101, 10))
        # Exactly on the boundary belongs to the NEW window.
        finalised = agg.on_tick(tick("INFY", "2026-11-17T09:16:00Z", 110, 10))
        self.assertEqual(len(finalised), 1)
        self.assertEqual(finalised[0].window_start,
                         datetime(2026, 11, 17, 9, 15, tzinfo=timezone.utc))
        self.assertEqual(finalised[0].close, 101)
        self.assertTrue(finalised[0].complete)
        (partial,) = agg.flush_partial()
        self.assertEqual(partial.open, 110)
        self.assertEqual(partial.window_start,
                         datetime(2026, 11, 17, 9, 16, tzinfo=timezone.utc))

    def test_gap_skips_empty_windows(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        finalised = agg.on_tick(tick("INFY", "2026-11-17T09:20:00Z", 100, 10))
        self.assertEqual(len(finalised), 1)  # only the 09:15 candle, no empties
        self.assertEqual(agg.candles_finalised, 1)

    def test_duplicate_tick_dropped(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))  # exact dup
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 101, 10))  # same ts, new price
        self.assertEqual(agg.duplicates_dropped, 1)
        (c,) = agg.flush_partial()
        self.assertEqual(c.volume, 20)  # dup did not double-count volume

    def test_late_tick_for_closed_window_dropped(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:16:00Z", 110, 10))  # closes 09:15
        agg.on_tick(tick("INFY", "2026-11-17T09:15:30Z", 200, 10))  # too late
        self.assertEqual(agg.late_dropped, 1)
        (c,) = agg.flush_partial()
        self.assertEqual(c.open, 110)  # late tick did not corrupt the 09:16 window

    def test_out_of_order_tick_inside_window_corrects_open_and_close(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:30Z", 105, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:50Z", 110, 10))
        agg.on_tick(tick("INFY", "2026-11-17T09:15:10Z", 100, 10))  # earlier, in-window
        (c,) = agg.flush_partial()
        self.assertEqual(c.open, 100)   # earliest trade is the open
        self.assertEqual(c.close, 110)  # latest trade is the close
        self.assertEqual((c.high, c.low), (110, 100))

    def test_instruments_are_independent(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        agg.on_tick(tick("TCS", "2026-11-17T09:15:00Z", 4000, 5))
        agg.on_tick(tick("INFY", "2026-11-17T09:16:00Z", 101, 10))
        agg.on_tick(tick("TCS", "2026-11-17T09:16:00Z", 4010, 5))
        self.assertEqual(agg.candles_finalised, 2)
        partials = agg.flush_partial()
        self.assertEqual({c.instrument for c in partials}, {"INFY", "TCS"})

    def test_csv_row_schema(self):
        agg = CandleAggregator()
        agg.on_tick(tick("INFY", "2026-11-17T09:15:00Z", 100, 10))
        (c,) = agg.flush_partial()
        row = c.to_row()
        self.assertEqual(list(row), ["instrument", "window_start", "open",
                                     "high", "low", "close", "volume",
                                     "complete"])
        self.assertEqual(row["window_start"], "2026-11-17T09:15:00")
        self.assertEqual(row["complete"], "false")


if __name__ == "__main__":
    unittest.main()
