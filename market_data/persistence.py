"""CSV persistence for completed (and, on shutdown, partial) candles.

Schema (one row per candle)::

    instrument,window_start,open,high,low,close,volume,complete

``window_start`` is UTC ``YYYY-MM-DDTHH:MM:SS`` (the exchange-timestamp
window).  ``complete`` is ``true`` for candles closed by a boundary tick and
``false`` for a partial candle flushed during graceful shutdown, so a reader
can always tell the two apart.  Prices are written with two decimals.

The writer is append-only, creates the file (and parent directory) on first
use, writes the header only when the file is new/empty, and flushes to disk
after every candle so a crash loses at most the in-flight candle.
"""

from __future__ import annotations

import csv
import threading
from pathlib import Path

from .candles import Candle

HEADER = ["instrument", "window_start", "open", "high", "low", "close",
          "volume", "complete"]


class CandleCsvWriter:
    """Thread-safe append-only CSV writer for candles."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._file = self.path.open("a", newline="", encoding="utf-8")
        self._needs_header = self.path.stat().st_size == 0
        self._writer = csv.DictWriter(self._file, fieldnames=HEADER)
        if self._needs_header:
            self._writer.writeheader()
            self._file.flush()
        self.rows_written = 0

    def write(self, candle: Candle) -> None:
        """Append one candle and flush immediately."""
        with self._lock:
            self._writer.writerow(candle.to_row())
            self._file.flush()
        self.rows_written += 1

    def write_many(self, candles: list[Candle]) -> None:
        for candle in candles:
            self.write(candle)

    def close(self) -> None:
        with self._lock:
            self._file.flush()
            self._file.close()
