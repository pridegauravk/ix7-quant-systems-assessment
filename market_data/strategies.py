"""Sample strategies for the Live Market Data module.

These are deliberately simple: the brief asks for a sample strategy, not a
trading algorithm.  Each one is a plain callable taking a :class:`Tick` (or,
for candle strategies, a :class:`Candle`), so any real strategy can be
dropped in behind the same interface.

* :class:`TickLogger` — logs every tick it receives (useful to prove routing).
* :class:`CandleLogger` — logs every finalised candle with its range.
* :class:`RangeAlertStrategy` — alerts when a candle's high-low range
  exceeds a threshold percentage of its open (a volatility flag).
"""

from __future__ import annotations

import logging

from .candles import Candle
from .tick import Tick

logger = logging.getLogger(__name__)


class TickLogger:
    """Logs every ``log_every``-th tick for its instrument (sample strategy).

    Logging every tick would flood the console at 10 ticks/second per
    instrument, so sampling keeps the demo readable while still proving
    routing works.
    """

    def __init__(self, name: str = "tick-logger", log_every: int = 50) -> None:
        self.name = name
        self.log_every = log_every
        self.seen = 0

    def __call__(self, tick: Tick) -> None:
        self.seen += 1
        if self.seen % self.log_every == 1:
            logger.info("[%s] %s %.2f x %d @ %s (tick #%d)",
                        self.name, tick.instrument, tick.ltp, tick.ltq,
                        tick.timestamp.strftime("%H:%M:%S.%f")[:-3], self.seen)


class CandleLogger:
    """Logs each finalised candle (sample strategy)."""

    def __init__(self, name: str = "candle-logger") -> None:
        self.name = name
        self.seen = 0

    def __call__(self, candle: Candle) -> None:
        self.seen += 1
        logger.info("[%s] %s %s O=%.2f H=%.2f L=%.2f C=%.2f V=%d complete=%s",
                    self.name, candle.instrument,
                    candle.window_start.strftime("%H:%M"),
                    candle.open, candle.high, candle.low, candle.close,
                    candle.volume, candle.complete)


class RangeAlertStrategy:
    """Flags candles whose high-low range exceeds ``threshold_pct`` of open."""

    def __init__(self, threshold_pct: float = 0.5,
                 name: str = "range-alert") -> None:
        self.threshold_pct = threshold_pct
        self.name = name
        self.alerts = 0
        self.checked = 0

    def __call__(self, candle: Candle) -> None:
        self.checked += 1
        if candle.open <= 0:
            return
        range_pct = 100.0 * (candle.high - candle.low) / candle.open
        if range_pct >= self.threshold_pct:
            self.alerts += 1
            logger.warning("[%s] ALERT %s %s range %.2f%% (O=%.2f H=%.2f L=%.2f)",
                           self.name, candle.instrument,
                           candle.window_start.strftime("%H:%M"),
                           range_pct, candle.open, candle.high, candle.low)
