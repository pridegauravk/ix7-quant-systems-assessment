"""WebSocket market-data ingestion client.

Connects to the local tick publisher, parses and validates every message,
and hands valid ticks to the distributor.  A single upstream connection
serves all strategies (see :mod:`market_data.distributor`).

Reconnect behaviour: on any disconnect the client backs off exponentially
(0.5s, 1s, 2s, 4s, … capped at 8s, with jitter) and reconnects, counting
attempts.  Reconnection is indefinite by default; ``max_reconnects`` bounds
it (``0`` = never reconnect, useful in tests).  Invalid messages are logged
and counted, never fatal: one bad tick must not kill the feed.

The client never blocks ingestion on slow downstream work: parsing and
publishing happen on the event loop, and each strategy drains its own
bounded queue (see :class:`market_data.distributor.Distributor`).
"""

from __future__ import annotations

import asyncio
import json
import logging
import random

import websockets
from websockets.exceptions import ConnectionClosed

from .distributor import Distributor
from .tick import Tick

logger = logging.getLogger(__name__)


class MarketDataClient:
    """Ingests ticks from a WebSocket feed into a distributor."""

    def __init__(self, uri: str, distributor: Distributor,
                 max_reconnects: int | None = None,
                 initial_backoff: float = 0.5, max_backoff: float = 8.0) -> None:
        self.uri = uri
        self.distributor = distributor
        self.max_reconnects = max_reconnects
        self.initial_backoff = initial_backoff
        self.max_backoff = max_backoff
        self.ticks_received = 0
        self.invalid_messages = 0
        self.reconnects = 0
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        """Start the ingestion loop in the background."""
        self._task = asyncio.create_task(self._run(), name="market-data-client")

    async def stop(self) -> None:
        """Stop ingestion and wait for the background task to finish."""
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _run(self) -> None:
        backoff = self.initial_backoff
        attempts = 0
        while not self._stop.is_set():
            try:
                async with websockets.connect(self.uri) as ws:
                    logger.info("connected to %s", self.uri)
                    backoff = self.initial_backoff  # reset after a good connect
                    await self._consume(ws)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # connection refused, reset, bad frames…
                if self._stop.is_set():
                    break
                attempts += 1
                self.reconnects += 1
                if self.max_reconnects is not None and attempts > self.max_reconnects:
                    logger.error("reconnect limit reached (%d): %s",
                                 self.max_reconnects, exc)
                    break
                delay = min(backoff, self.max_backoff) * random.uniform(0.8, 1.2)
                logger.warning("feed disconnected (%s); reconnecting in %.1fs "
                               "(attempt %d)", exc, delay, attempts)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, self.max_backoff)
        logger.info("market-data client stopped")

    async def _consume(self, ws) -> None:
        # recv() with a short timeout so a stop request is honoured even
        # when the feed goes quiet (a bare `async for` would wait forever
        # for the next message and stop() could never return).
        while not self._stop.is_set():
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.2)
            except asyncio.TimeoutError:
                continue
            except ConnectionClosed:
                return
            try:
                tick = Tick.from_dict(json.loads(raw))
            except (ValueError, json.JSONDecodeError) as exc:
                self.invalid_messages += 1
                logger.warning("dropping invalid tick message: %s (%s)", raw, exc)
                continue
            self.ticks_received += 1
            self.distributor.publish(tick)
