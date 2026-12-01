"""Tests for the sliding-window rate limiter and the Trade Order Executor.

The critical property: in ANY rolling one-second window, at most 10
actions may be dispatched — including under concurrent load from many
producer threads, and counting place / modify / cancel collectively.
"""

import csv
import tempfile
import threading
import time
import unittest
from pathlib import Path

from order_executor.exchange import SimulatedExchange
from order_executor.executor import (
    OrderAction, RateLimitTimeout, TradeOrderExecutor)
from order_executor.rate_limiter import RateLimitTimeout as _RLTimeout
from order_executor.rate_limiter import SlidingWindowRateLimiter
from order_executor.run import max_in_any_window

# The executor re-exports the limiter's exception: both names must be the
# same class.
assert RateLimitTimeout is _RLTimeout


class TestRateLimiter(unittest.TestCase):
    def test_allows_up_to_limit_immediately(self):
        limiter = SlidingWindowRateLimiter(max_actions=10, window_seconds=1.0)
        for _ in range(10):
            self.assertIsNotNone(limiter.try_acquire())
        self.assertIsNone(limiter.try_acquire())

    def test_slot_reopens_after_window(self):
        limiter = SlidingWindowRateLimiter(max_actions=2, window_seconds=0.2)
        self.assertIsNotNone(limiter.try_acquire())
        self.assertIsNotNone(limiter.try_acquire())
        self.assertIsNone(limiter.try_acquire())
        time.sleep(0.25)
        self.assertIsNotNone(limiter.try_acquire())

    def test_acquire_blocks_until_slot_opens(self):
        limiter = SlidingWindowRateLimiter(max_actions=2, window_seconds=0.3)
        limiter.acquire()
        limiter.acquire()
        started = time.monotonic()
        slot_ts = limiter.acquire()  # waits for the oldest slot
        self.assertIsInstance(slot_ts, float)
        self.assertGreaterEqual(time.monotonic() - started, 0.25)

    def test_acquire_timeout_raises(self):
        limiter = SlidingWindowRateLimiter(max_actions=1, window_seconds=5.0)
        self.assertIsNotNone(limiter.acquire())
        with self.assertRaises(RateLimitTimeout):
            limiter.acquire(timeout=0.2)

    def test_invalid_parameters(self):
        with self.assertRaises(ValueError):
            SlidingWindowRateLimiter(max_actions=0)
        with self.assertRaises(ValueError):
            SlidingWindowRateLimiter(window_seconds=0)

    def test_concurrent_acquire_never_exceeds_limit(self):
        """50 threads racing for slots: no rolling window may exceed 10."""
        limiter = SlidingWindowRateLimiter(max_actions=10, window_seconds=1.0)
        stamps: list[float] = []
        lock = threading.Lock()

        def worker():
            # Record the GRANTED slot timestamp, not a fresh reading after
            # acquire() returns (see SlidingWindowRateLimiter.acquire).
            slot_ts = limiter.acquire()
            with lock:
                stamps.append(slot_ts)

        threads = [threading.Thread(target=worker) for _ in range(50)]
        start = time.monotonic()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.monotonic() - start

        self.assertEqual(len(stamps), 50)
        stamps.sort()
        self.assertLessEqual(max_in_any_window(stamps, 1.0), 10)
        # 50 actions at 10/sec must take at least ~4s (5 windows).
        self.assertGreaterEqual(elapsed, 3.9)


class TestOrderActionValidation(unittest.TestCase):
    def test_rejects_bad_action(self):
        with self.assertRaises(ValueError):
            OrderAction("hold", "O1", "INFY", "BUY", 1, 100.0)

    def test_rejects_bad_side(self):
        with self.assertRaises(ValueError):
            OrderAction("place", "O1", "INFY", "HOLD", 1, 100.0)

    def test_rejects_non_positive_quantity_or_price(self):
        with self.assertRaises(ValueError):
            OrderAction("place", "O1", "INFY", "BUY", 0, 100.0)
        with self.assertRaises(ValueError):
            OrderAction("place", "O1", "INFY", "BUY", 1, 0.0)


class TestTradeOrderExecutor(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name) / "dispatches.csv"
        self._exchange: SimulatedExchange | None = None

    def tearDown(self):
        if self._exchange is not None:
            self._exchange.close()
        self.tmp.cleanup()

    def _executor(self, **kwargs):
        self._exchange = SimulatedExchange(self.out)
        return TradeOrderExecutor(self._exchange, **kwargs)

    def _read_rows(self):
        with open(self.out, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    def test_place_modify_cancel_all_dispatch(self):
        ex = self._executor()
        ex.place_order("ORD-0001", "INFY", "BUY", 10, 1850.0)
        ex.modify_order("ORD-0001", "INFY", "BUY", 20, 1855.0)
        ex.cancel_order("ORD-0001", "INFY")
        self.assertEqual(ex.executed, 3)
        rows = self._read_rows()
        self.assertEqual([r["action"] for r in rows],
                         ["place", "modify", "cancel"])
        self.assertEqual([r["status"] for r in rows],
                         ["placed", "modified", "cancelled"])
        self.assertEqual(list(rows[0]), ["dispatch_time", "monotonic_s",
                                          "action", "order_id", "symbol",
                                          "side", "quantity", "price",
                                          "status"])

    def test_collective_limit_across_action_types(self):
        """4 place + 3 modify + 3 cancel = 10; the 11th must wait."""
        ex = self._executor()
        for i in range(4):
            ex.place_order(f"ORD-{i:04d}", "INFY", "BUY", 1, 100.0)
        for i in range(3):
            ex.modify_order(f"ORD-{i:04d}", "INFY", "BUY", 1, 100.0)
        for i in range(3):
            ex.cancel_order(f"ORD-{i:04d}", "INFY")
        self.assertEqual(ex.executed, 10)
        started = time.monotonic()
        ex.place_order("ORD-9999", "INFY", "BUY", 1, 100.0)
        self.assertGreaterEqual(time.monotonic() - started, 0.8)

    def test_timeout_raises(self):
        ex = self._executor(timeout=0.1)
        ex.place_order("ORD-0001", "INFY", "BUY", 1, 100.0)
        for _ in range(9):
            ex.place_order("ORD-0001", "INFY", "BUY", 1, 100.0)
        with self.assertRaises(RateLimitTimeout):
            ex.place_order("ORD-0001", "INFY", "BUY", 1, 100.0)

    def test_concurrent_producers_csv_replay(self):
        """6 producer threads, 30 mixed actions: CSV replay proves the limit."""
        ex = self._executor()
        actions = []
        for i in range(30):
            kind = ["place", "modify", "cancel"][i % 3]
            actions.append(OrderAction(kind, f"ORD-{i % 10:04d}", "TCS",
                                       "BUY", 5, 4100.0))

        def produce(chunk):
            for a in chunk:
                ex.execute(a)

        chunks = [actions[i::6] for i in range(6)]
        threads = [threading.Thread(target=produce, args=(c,)) for c in chunks]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(ex.executed, 30)
        rows = self._read_rows()
        self.assertEqual(len(rows), 30)
        stamps = sorted(float(r["monotonic_s"]) for r in rows)
        self.assertLessEqual(max_in_any_window(stamps, 1.0), 10)
        counts = {a: sum(1 for r in rows if r["action"] == a)
                  for a in ("place", "modify", "cancel")}
        self.assertEqual(counts, {"place": 10, "modify": 10, "cancel": 10})


if __name__ == "__main__":
    unittest.main()
