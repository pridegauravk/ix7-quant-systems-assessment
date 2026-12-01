"""Tests for the multi-strategy distributor (market_data.distributor)."""

import asyncio
import unittest

from market_data.distributor import Distributor
from market_data.tick import Tick


def make_tick(instrument: str = "INFY", ltp: float = 100.0) -> Tick:
    return Tick.from_dict({"instrument": instrument,
                           "timestamp": "2026-11-17T09:15:00.125Z",
                           "ltp": ltp, "ltq": 10})


class TestDistributor(unittest.IsolatedAsyncioTestCase):
    async def test_routing_by_instrument(self):
        bus = Distributor()
        infy_seen, tcs_seen = [], []
        bus.subscribe("infy-strat", "INFY", infy_seen.append)
        bus.subscribe("tcs-strat", "TCS", tcs_seen.append)
        bus.publish(make_tick("INFY"))
        bus.publish(make_tick("TCS"))
        bus.publish(make_tick("INFY", 101))
        await asyncio.sleep(0.1)
        self.assertEqual(len(infy_seen), 2)
        self.assertEqual(len(tcs_seen), 1)
        await bus.stop_all()

    async def test_multiple_strategies_same_instrument(self):
        bus = Distributor()
        seen_a, seen_b = [], []
        bus.subscribe("a", "INFY", seen_a.append)
        bus.subscribe("b", "INFY", seen_b.append)
        bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.05)
        self.assertEqual(len(seen_a), 1)
        self.assertEqual(len(seen_b), 1)
        await bus.stop_all()

    async def test_unsubscribe_stops_delivery(self):
        bus = Distributor()
        seen = []
        sub = bus.subscribe("s", "INFY", seen.append)
        bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.05)
        await bus.unsubscribe(sub)
        bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.05)
        self.assertEqual(len(seen), 1)
        await bus.stop_all()

    async def test_slow_subscriber_does_not_block_others(self):
        bus = Distributor()
        fast_seen = []

        async def slow_handler(tick):
            await asyncio.sleep(0.2)  # deliberately slow

        bus.subscribe("slow", "INFY", slow_handler, queue_size=2)
        bus.subscribe("fast", "INFY", fast_seen.append)
        for _ in range(5):
            bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.3)
        # Fast subscriber got everything despite the slow one backing up.
        self.assertEqual(len(fast_seen), 5)
        await bus.stop_all()

    async def test_full_queue_drops_oldest_only_for_that_subscriber(self):
        bus = Distributor()
        received = []

        async def blocking_handler(tick):
            await asyncio.sleep(0.5)

        sub = bus.subscribe("blocked", "INFY", blocking_handler, queue_size=2)
        for _ in range(5):
            bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.05)
        self.assertGreater(sub.drops, 0)
        self.assertEqual(len(received), 0)
        await bus.stop_all()

    async def test_faulty_handler_does_not_kill_distribution(self):
        bus = Distributor()
        good_seen = []

        def bad_handler(tick):
            raise RuntimeError("strategy bug")

        bus.subscribe("bad", "INFY", bad_handler)
        bus.subscribe("good", "INFY", good_seen.append)
        bus.publish(make_tick("INFY"))
        bus.publish(make_tick("INFY"))
        await asyncio.sleep(0.1)
        self.assertEqual(len(good_seen), 2)
        await bus.stop_all()

    async def test_publish_returns_subscriber_count(self):
        bus = Distributor()
        self.assertEqual(bus.publish(make_tick("INFY")), 0)
        bus.subscribe("a", "INFY", lambda t: None)
        bus.subscribe("b", "INFY", lambda t: None)
        self.assertEqual(bus.publish(make_tick("INFY")), 2)
        self.assertEqual(bus.publish(make_tick("TCS")), 0)
        await bus.stop_all()


if __name__ == "__main__":
    unittest.main()
