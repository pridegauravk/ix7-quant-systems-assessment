"""Multi-strategy market-data distribution (pub/sub bus).

One upstream WebSocket connection feeds this bus; strategies subscribe to the
instruments they care about and each receives only those ticks.

Design decisions:

* Fan-out is by instrument, so a strategy subscribed to INFY never sees
  RELIANCE ticks and never pays for them.
* Every subscriber gets its own bounded ``asyncio.Queue`` plus a dedicated
  consumer task.  A slow strategy therefore cannot block ingestion or any
  other strategy: if its queue is full the *oldest* tick is dropped for that
  subscriber only, and the drop is counted (``drops``).
* Handlers may be plain functions or coroutines.  A handler that raises is
  logged and counted, never allowed to kill the consumer task.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Union

from .tick import Tick

logger = logging.getLogger(__name__)

Handler = Union[Callable[[Tick], None], Callable[[Tick], Awaitable[None]]]

DEFAULT_QUEUE_SIZE = 1000


class Subscriber:
    """One strategy subscription: a queue plus the task draining it."""

    def __init__(self, name: str, instrument: str, handler: Handler,
                 queue_size: int = DEFAULT_QUEUE_SIZE) -> None:
        self.name = name
        self.instrument = instrument
        self.handler = handler
        self.queue: asyncio.Queue[Tick] = asyncio.Queue(maxsize=queue_size)
        self.received = 0
        self.drops = 0
        self.errors = 0
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._drain(), name=f"subscriber-{self.name}")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def offer(self, tick: Tick) -> None:
        """Enqueue a tick without blocking; drop the oldest on overflow."""
        if self.queue.full():
            try:
                self.queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            self.drops += 1
        self.queue.put_nowait(tick)

    async def _drain(self) -> None:
        while True:
            tick = await self.queue.get()
            try:
                result = self.handler(tick)
                if asyncio.iscoroutine(result):
                    await result
                self.received += 1
            except Exception:  # a faulty strategy must not kill distribution
                self.errors += 1
                logger.exception("strategy %s failed on tick %s", self.name, tick)
            finally:
                self.queue.task_done()


class Distributor:
    """Routes ticks from the single upstream feed to subscribed strategies."""

    def __init__(self) -> None:
        self._by_instrument: dict[str, list[Subscriber]] = {}
        self._all: list[Subscriber] = []
        self.published = 0

    def subscribe(self, name: str, instrument: str, handler: Handler,
                  queue_size: int = DEFAULT_QUEUE_SIZE) -> Subscriber:
        """Subscribe ``handler`` to one instrument. Returns the subscription."""
        sub = Subscriber(name, instrument, handler, queue_size)
        self._by_instrument.setdefault(instrument, []).append(sub)
        self._all.append(sub)
        sub.start()
        return sub

    async def unsubscribe(self, sub: Subscriber) -> None:
        """Remove a subscription and stop its consumer task."""
        subs = self._by_instrument.get(sub.instrument, [])
        if sub in subs:
            subs.remove(sub)
        if sub in self._all:
            self._all.remove(sub)
        await sub.stop()

    def publish(self, tick: Tick) -> int:
        """Deliver a tick to every subscriber of its instrument.

        Returns the number of subscribers it was delivered to.  Never
        blocks: enqueueing is non-blocking by design (see Subscriber.offer).
        """
        delivered = 0
        for sub in self._by_instrument.get(tick.instrument, ()):  # one lookup
            sub.offer(tick)
            delivered += 1
        self.published += 1
        return delivered

    async def stop_all(self) -> None:
        for sub in list(self._all):
            await self.unsubscribe(sub)

    @property
    def subscriber_count(self) -> int:
        return len(self._all)
