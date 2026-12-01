"""Local WebSocket tick publisher (simulated exchange feed).

Stands in for a real exchange: it serves synthetic ticks over a WebSocket so
the market-data module can be developed and tested with no external service,
no API keys and no network access.

Each instrument follows a simple random walk around a base price.  Ticks are
timestamped with the publisher's clock (the "exchange" timestamp) at the
moment they are generated, and published in round-robin order across
instruments.  ``seed`` makes a run reproducible.

Wire format (one JSON object per message)::

    {"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z",
     "ltp": 25999.50, "ltq": 25}

Run standalone::

    python -m market_data.publisher --host 127.0.0.1 --port 8765
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import signal
from datetime import datetime, timezone

import websockets
from websockets.asyncio.server import serve

from .tick import Tick

logger = logging.getLogger(__name__)

DEFAULT_INSTRUMENTS = {
    "INFY": 1850.00,
    "RELIANCE": 2980.00,
    "TCS": 4120.00,
}


class TickPublisher:
    """Generates synthetic ticks and broadcasts them to all WS clients."""

    def __init__(self, instruments: dict[str, float] | None = None,
                 tick_interval_ms: int = 100, seed: int | None = None) -> None:
        self.instruments = dict(instruments or DEFAULT_INSTRUMENTS)
        self.tick_interval = tick_interval_ms / 1000.0
        self._rng = random.Random(seed)
        self._prices = dict(self.instruments)
        self._clients: set = set()
        self.ticks_sent = 0
        self._running = False

    async def handler(self, websocket) -> None:
        """One connected client: keep it registered until it disconnects."""
        self._clients.add(websocket)
        logger.info("publisher: client connected (%d total)", len(self._clients))
        try:
            await websocket.wait_closed()
        finally:
            self._clients.discard(websocket)
            logger.info("publisher: client disconnected (%d total)", len(self._clients))

    async def run(self) -> None:
        """Broadcast loop: one tick per instrument per round, forever."""
        self._running = True
        names = list(self.instruments)
        while self._running:
            for name in names:
                if not self._running:
                    break
                tick = self._next_tick(name)
                await self._broadcast(tick)
                await asyncio.sleep(self.tick_interval)

    def stop(self) -> None:
        self._running = False

    def _next_tick(self, instrument: str) -> Tick:
        # Random walk: +/-0.05% per tick, kept near the base price.
        drift = self._rng.uniform(-0.0005, 0.0005)
        self._prices[instrument] *= (1 + drift)
        return Tick(
            instrument=instrument,
            timestamp=datetime.now(timezone.utc),
            ltp=round(self._prices[instrument], 2),
            ltq=self._rng.choice([1, 5, 10, 15, 25, 50, 100]),
        )

    async def _broadcast(self, tick: Tick) -> None:
        if not self._clients:
            return
        message = json.dumps(tick.to_dict())
        dead = set()
        for ws in self._clients:
            try:
                await ws.send(message)
            except Exception:
                dead.add(ws)
        self._clients -= dead
        self.ticks_sent += 1


async def main_async(host: str, port: int, tick_interval_ms: int,
                     seed: int | None) -> None:
    publisher = TickPublisher(tick_interval_ms=tick_interval_ms, seed=seed)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (ValueError, NotImplementedError):
            pass  # Windows: add_signal_handler is not implemented there
    async with serve(publisher.handler, host, port):
        logger.info("tick publisher listening on ws://%s:%d", host, port)
        producer = asyncio.create_task(publisher.run())
        await stop.wait()
        publisher.stop()
        await producer
    logger.info("publisher stopped (%d ticks sent)", publisher.ticks_sent)


def main() -> None:
    parser = argparse.ArgumentParser(description="Local WebSocket tick publisher")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--tick-ms", type=int, default=100,
                        help="milliseconds between ticks per instrument")
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed for a reproducible feed")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main_async(args.host, args.port, args.tick_ms, args.seed))


if __name__ == "__main__":
    main()
