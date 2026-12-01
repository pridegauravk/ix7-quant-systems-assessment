"""Trade Order Executor: place / modify / cancel through one rate limiter.

Every exchange-bound action passes through the same
:class:`order_executor.rate_limiter.SlidingWindowRateLimiter` (default
10 actions per rolling second, counted collectively), and is then recorded
by the :class:`order_executor.exchange.SimulatedExchange`.

Threading model: the executor is synchronous and safe to call from many
producer threads at once.  All rate-limit state lives behind the limiter's
single lock, and the exchange's CSV writer has its own lock, so concurrent
producers can never bypass the limit or corrupt the output file.  The demo
runner (``order_executor/run.py``) drives it with a thread pool.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass

from .exchange import SimulatedExchange
from .rate_limiter import RateLimitTimeout, SlidingWindowRateLimiter

ACTIONS = ("place", "modify", "cancel")


@dataclass(frozen=True)
class OrderAction:
    """One order action bound for the exchange."""

    action: str          # "place" | "modify" | "cancel"
    order_id: str
    symbol: str
    side: str            # "BUY" | "SELL"
    quantity: int
    price: float

    def __post_init__(self) -> None:
        if self.action not in ACTIONS:
            raise ValueError(f"action must be one of {ACTIONS}, got {self.action!r}")
        if not self.order_id:
            raise ValueError("order_id must be non-empty")
        if not self.symbol:
            raise ValueError("symbol must be non-empty")
        if self.side not in ("BUY", "SELL"):
            raise ValueError(f"side must be BUY or SELL, got {self.side!r}")
        if self.quantity <= 0:
            raise ValueError(f"quantity must be positive, got {self.quantity}")
        if self.price <= 0:
            raise ValueError(f"price must be positive, got {self.price}")


class TradeOrderExecutor:
    """Executes order actions against the simulated exchange, rate-limited.

    ``max_actions`` / ``window_seconds`` mirror the exchange constraint
    (10 actions per rolling second).  ``timeout`` bounds how long a single
    action waits for a slot; ``None`` waits indefinitely.
    """

    def __init__(self, exchange: SimulatedExchange,
                 max_actions: int = 10, window_seconds: float = 1.0,
                 timeout: float | None = None) -> None:
        self.exchange = exchange
        self.limiter = SlidingWindowRateLimiter(max_actions, window_seconds)
        self.timeout = timeout
        self._lock = threading.Lock()
        self.executed = 0

    def execute(self, action: OrderAction) -> dict:
        """Rate-limit, then dispatch one action. Returns the recorded row.

        The slot's granted timestamp is passed to the exchange as the
        dispatch time (see ``SlidingWindowRateLimiter.acquire``): the slot
        and the dispatch are one atomic step, so the CSV's recorded times
        satisfy the limit exactly.

        Raises:
            RateLimitTimeout: if no slot opens within ``timeout``.
        """
        slot_ts = self.limiter.acquire(timeout=self.timeout)
        row = self.exchange.dispatch(
            action=action.action, order_id=action.order_id,
            symbol=action.symbol, side=action.side,
            quantity=action.quantity, price=action.price,
            status=_status_for(action.action),
            monotonic_s=slot_ts,
        )
        with self._lock:
            self.executed += 1
        return row

    def place_order(self, order_id: str, symbol: str, side: str,
                    quantity: int, price: float) -> dict:
        return self.execute(OrderAction("place", order_id, symbol, side,
                                        quantity, price))

    def modify_order(self, order_id: str, symbol: str, side: str,
                     quantity: int, price: float) -> dict:
        return self.execute(OrderAction("modify", order_id, symbol, side,
                                        quantity, price))

    def cancel_order(self, order_id: str, symbol: str, side: str = "BUY",
                     quantity: int = 1, price: float = 1.0) -> dict:
        return self.execute(OrderAction("cancel", order_id, symbol, side,
                                        quantity, price))


def _status_for(action: str) -> str:
    return {"place": "placed", "modify": "modified",
            "cancel": "cancelled"}[action]
