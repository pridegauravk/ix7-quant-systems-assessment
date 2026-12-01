"""Simulated exchange: records dispatched order actions to CSV.

The simulator is deliberately dumb — it only records what the executor
dispatches, with timestamps.  It never contacts a network, needs no
credentials, and is the artefact the rate limiter's correctness is tested
against: replay the CSV and no rolling one-second window may contain more
than 10 rows.

Schema (one row per dispatched action)::

    dispatch_time,monotonic_s,action,order_id,symbol,side,quantity,price,status

``dispatch_time`` is UTC ISO-8601 (human readable); ``monotonic_s`` is the
``time.monotonic()`` value at dispatch (the clock the limiter itself uses),
so window checks in tests are exact.  The executor passes the limiter's
granted slot timestamp as ``monotonic_s`` — the slot and the dispatch are
one atomic step, so the recorded times satisfy the limit exactly.
"""

from __future__ import annotations

import csv
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

HEADER = ["dispatch_time", "monotonic_s", "action", "order_id", "symbol",
          "side", "quantity", "price", "status"]


class SimulatedExchange:
    """Thread-safe append-only CSV recorder for dispatched actions."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._file = self.path.open("a", newline="", encoding="utf-8")
        if self.path.stat().st_size == 0:
            self._writer = csv.DictWriter(self._file, fieldnames=HEADER)
            self._writer.writeheader()
            self._file.flush()
        else:
            self._writer = csv.DictWriter(self._file, fieldnames=HEADER)
        self.dispatched = 0

    def dispatch(self, action: str, order_id: str, symbol: str, side: str,
                 quantity: int, price: float, status: str,
                 monotonic_s: float | None = None) -> dict:
        """Record one dispatched action; returns the recorded row.

        ``monotonic_s`` defaults to ``time.monotonic()``; the executor
        passes the limiter's granted slot timestamp instead (see the
        module docstring).
        """
        row = {
            "dispatch_time": datetime.now(timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "monotonic_s": f"{monotonic_s if monotonic_s is not None else time.monotonic():.6f}",
            "action": action,
            "order_id": order_id,
            "symbol": symbol,
            "side": side,
            "quantity": quantity,
            "price": f"{price:.2f}",
            "status": status,
        }
        with self._lock:
            self._writer.writerow(row)
            self._file.flush()
        self.dispatched += 1
        return row

    def close(self) -> None:
        with self._lock:
            self._file.flush()
            self._file.close()
