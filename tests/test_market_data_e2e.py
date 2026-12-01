"""End-to-end lifecycle tests for the market-data module.

Publisher -> WebSocket -> client -> distributor -> aggregator -> CSV,
covering: happy-path flow, invalid messages, reconnect after the feed
drops, and graceful-shutdown flush of partial candles.
"""

import asyncio
import csv
import json
import tempfile
import unittest
from pathlib import Path

import websockets
from websockets.asyncio.server import serve

from market_data.candles import CandleAggregator
from market_data.client import MarketDataClient
from market_data.distributor import Distributor
from market_data.persistence import CandleCsvWriter
from market_data.publisher import TickPublisher
from market_data.tick import Tick


class TestMarketDataEndToEnd(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name) / "candles.csv"

    async def asyncTearDown(self):
        self.tmp.cleanup()

    async def test_ticks_flow_to_csv(self):
        """Publisher ticks reach the aggregator and a finished candle lands in CSV."""
        publisher = TickPublisher(tick_interval_ms=10, seed=7)
        server = await serve(publisher.handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        producer = asyncio.create_task(publisher.run())
        try:
            bus = Distributor()
            agg = CandleAggregator(interval_seconds=1)
            writer = CandleCsvWriter(self.out)
            received = []

            def on_tick(tick: Tick):
                received.append(tick)
                for candle in agg.on_tick(tick):
                    writer.write(candle)

            for name in ("INFY", "RELIANCE", "TCS"):
                bus.subscribe(f"agg-{name}", name, on_tick)
            client = MarketDataClient(
                f"ws://127.0.0.1:{port}", bus, initial_backoff=0.05,
                max_backoff=0.1)
            await client.start()
            await asyncio.sleep(2.5)  # > 2 one-second windows
            await client.stop()
            self.assertGreater(client.ticks_received, 20)
            self.assertEqual(client.invalid_messages, 0)
            self.assertEqual(client.reconnects, 0)
            self.assertGreater(len(received), 20)
            self.assertGreaterEqual(agg.candles_finalised, 3)  # 3 instruments
            for partial in agg.flush_partial():
                writer.write(partial)
            writer.close()
            with open(self.out, newline="", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertGreater(len(rows), 0)
            self.assertEqual(
                list(rows[0]),
                ["instrument", "window_start", "open", "high", "low",
                 "close", "volume", "complete"])
            await bus.stop_all()
        finally:
            publisher.stop()
            await producer
            server.close()
            await server.wait_closed()

    async def test_invalid_messages_are_dropped_not_fatal(self):
        """A bad frame must not kill the feed; valid ticks keep flowing."""

        async def flaky_handler(ws):
            await ws.send(json.dumps({"instrument": "INFY",
                                      "timestamp": "2026-11-17T09:15:00Z",
                                      "ltp": 100.0, "ltq": 10}))
            await ws.send("this is not json")
            await ws.send(json.dumps({"instrument": "INFY",
                                      "timestamp": "2026-11-17T09:15:00Z",
                                      "ltp": -5, "ltq": 10}))  # invalid price
            await ws.send(json.dumps({"instrument": "INFY",
                                      "timestamp": "2026-11-17T09:15:01Z",
                                      "ltp": 101.0, "ltq": 5}))
            await ws.wait_closed()

        server = await serve(flaky_handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            bus = Distributor()
            seen = []
            bus.subscribe("s", "INFY", seen.append)
            client = MarketDataClient(
                f"ws://127.0.0.1:{port}", bus, max_reconnects=0,
                initial_backoff=0.05, max_backoff=0.1)
            await client.start()
            await asyncio.sleep(0.8)
            await client.stop()
            self.assertEqual(client.ticks_received, 2)
            self.assertEqual(client.invalid_messages, 2)
            self.assertEqual(len(seen), 2)
            await bus.stop_all()
        finally:
            server.close()
            await server.wait_closed()

    async def test_reconnect_after_feed_drop(self):
        """Client reconnects with backoff when the publisher restarts."""
        publisher = TickPublisher(tick_interval_ms=10, seed=3)
        server = await serve(publisher.handler, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        producer = asyncio.create_task(publisher.run())
        bus = Distributor()
        seen = []
        bus.subscribe("s", "INFY", seen.append)
        client = MarketDataClient(
            f"ws://127.0.0.1:{port}", bus,
            initial_backoff=0.05, max_backoff=0.2)
        await client.start()
        await asyncio.sleep(0.5)
        first_batch = client.ticks_received
        self.assertGreater(first_batch, 0)

        # Kill the feed, wait, then bring it back on the same port.
        publisher.stop()
        await producer
        server.close()
        await server.wait_closed()
        await asyncio.sleep(0.4)

        publisher2 = TickPublisher(tick_interval_ms=10, seed=4)
        server2 = await serve(publisher2.handler, "127.0.0.1", port)
        producer2 = asyncio.create_task(publisher2.run())
        try:
            await asyncio.sleep(1.0)
            self.assertGreaterEqual(client.reconnects, 1)
            self.assertGreater(client.ticks_received, first_batch)
            self.assertGreater(len(seen), 0)
        finally:
            await client.stop()
            await bus.stop_all()
            publisher2.stop()
            await producer2
            server2.close()
            await server2.wait_closed()


if __name__ == "__main__":
    unittest.main()
