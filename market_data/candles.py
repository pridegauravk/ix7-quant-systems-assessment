"""One-minute OHLC candle aggregation from exchange timestamps.

Design decisions (documented here and in the README):

* Bucketing uses the tick's *exchange* timestamp, never local arrival time,
  so candles are reproducible regardless of network jitter.
* A candle covers ``[window_start, window_start + interval)``.  A tick whose
  timestamp falls exactly on a boundary belongs to the *new* window.
* Open is the price of the earliest-timestamped trade in the window, so a
  late-but-in-window tick can correct the open.  High/low/close/volume are
  order-independent except close, which is the price of the
  latest-timestamped trade.
* Duplicate policy: a tick identical to one already seen in the current
  window — same (timestamp, ltp, ltq) — is dropped and counted.  Duplicates
  are only tracked for the current open window, so memory stays bounded.
* Out-of-order policy: a tick for an already-finalised window (timestamp
  earlier than the current window start) is dropped and counted as late.
  A tick inside the current window is accepted even if it arrives out of
  order.  Empty windows are skipped, never emitted as zero-volume candles.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from .tick import Tick


@dataclass
class Candle:
    """One OHLC candle for one instrument over one window."""

    instrument: str
    window_start: datetime  # timezone-aware UTC, start of the window
    open: float
    high: float
    low: float
    close: float
    volume: int
    complete: bool = True   # False only for a partial candle flushed on shutdown

    def to_row(self) -> dict:
        return {
            "instrument": self.instrument,
            "window_start": self.window_start.strftime("%Y-%m-%dT%H:%M:%S"),
            "open": f"{self.open:.2f}",
            "high": f"{self.high:.2f}",
            "low": f"{self.low:.2f}",
            "close": f"{self.close:.2f}",
            "volume": self.volume,
            "complete": "true" if self.complete else "false",
        }


@dataclass
class _Window:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    open_ts: datetime      # timestamp of the earliest trade in the window
    close_ts: datetime     # timestamp of the latest trade in the window
    seen: set = field(default_factory=set)  # (timestamp, ltp, ltq) dedupe keys


class CandleAggregator:
    """Aggregates ticks into OHLC candles, independently per instrument.

    ``interval_seconds`` defaults to 60 (one-minute candles per the brief)
    but is configurable so tests and demos can use shorter windows.
    """

    def __init__(self, interval_seconds: int = 60) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        self.interval_seconds = interval_seconds
        self._windows: dict[str, _Window] = {}
        # Counters, useful for observability and tests.
        self.duplicates_dropped = 0
        self.late_dropped = 0
        self.candles_finalised = 0

    def on_tick(self, tick: Tick) -> list[Candle]:
        """Feed one tick; returns any candles finalised by it (usually 0 or 1)."""
        bucket_start = self._bucket_start(tick.timestamp)
        window = self._windows.get(tick.instrument)
        finalised: list[Candle] = []

        if window is not None and bucket_start < window.start:
            # Belongs to a window we already closed: too late to use.
            self.late_dropped += 1
            return finalised

        if window is not None and bucket_start > window.start:
            # Tick opens a later window: finalise the current one.  Any
            # windows between the two are empty and are skipped.
            finalised.append(self._finalise(tick.instrument))
            window = None

        if window is None:
            window = _Window(
                start=bucket_start,
                open=tick.ltp, high=tick.ltp, low=tick.ltp, close=tick.ltp,
                volume=tick.ltq, open_ts=tick.timestamp, close_ts=tick.timestamp,
                seen={(tick.timestamp, tick.ltp, tick.ltq)},
            )
            self._windows[tick.instrument] = window
            return finalised

        # Same window as the current one.
        key = (tick.timestamp, tick.ltp, tick.ltq)
        if key in window.seen:
            self.duplicates_dropped += 1
            return finalised
        window.seen.add(key)

        if tick.timestamp < window.open_ts:
            # Earlier trade than anything seen so far in this window:
            # it is the true open.
            window.open = tick.ltp
            window.open_ts = tick.timestamp
        if tick.timestamp >= window.close_ts:
            window.close = tick.ltp
            window.close_ts = tick.timestamp
        window.high = max(window.high, tick.ltp)
        window.low = min(window.low, tick.ltp)
        window.volume += tick.ltq
        return finalised

    def flush_partial(self) -> list[Candle]:
        """Finalise every still-open window as an incomplete candle.

        Used on graceful shutdown so in-progress work is persisted and
        marked ``complete=false`` instead of being silently lost.
        """
        return [self._finalise(instrument, complete=False)
                for instrument in sorted(self._windows)]

    def open_instruments(self) -> list[str]:
        return sorted(self._windows)

    def _finalise(self, instrument: str, complete: bool = True) -> Candle:
        window = self._windows.pop(instrument)
        self.candles_finalised += 1
        return Candle(
            instrument=instrument,
            window_start=window.start,
            open=window.open, high=window.high, low=window.low,
            close=window.close, volume=window.volume,
            complete=complete,
        )

    def _bucket_start(self, ts: datetime) -> datetime:
        epoch = int(ts.timestamp())
        start_epoch = (epoch // self.interval_seconds) * self.interval_seconds
        return datetime.fromtimestamp(start_epoch, tz=timezone.utc)
