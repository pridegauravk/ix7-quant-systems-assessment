"""Tick model and validation for the Live Market Data module.

A tick is one executed trade, as published by the local WebSocket feed::

    {"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z",
     "ltp": 25999.50, "ltq": 25}

``timestamp`` is the *exchange* timestamp (when the trade happened), not the
local processing time.  All downstream logic (candle bucketing, ordering)
uses this timestamp.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class Tick:
    """One validated market-data tick."""

    instrument: str
    timestamp: datetime  # timezone-aware UTC, exchange timestamp
    ltp: float           # last traded price
    ltq: int             # last traded quantity

    @classmethod
    def from_dict(cls, data: object) -> "Tick":
        """Parse and validate a raw decoded-JSON message.

        Raises:
            ValueError: if the message is not a valid tick.
        """
        if not isinstance(data, dict):
            raise ValueError(f"tick must be a JSON object, got {type(data).__name__}")

        instrument = data.get("instrument")
        if not isinstance(instrument, str) or not instrument.strip():
            raise ValueError("tick 'instrument' must be a non-empty string")

        raw_ts = data.get("timestamp")
        if not isinstance(raw_ts, str):
            raise ValueError("tick 'timestamp' must be an ISO-8601 string")
        timestamp = _parse_timestamp(raw_ts)

        ltp = data.get("ltp")
        if isinstance(ltp, bool) or not isinstance(ltp, (int, float)):
            raise ValueError("tick 'ltp' must be a number")
        ltp = float(ltp)
        if not math.isfinite(ltp) or ltp <= 0:
            raise ValueError(f"tick 'ltp' must be a positive finite number, got {ltp}")

        ltq = data.get("ltq")
        if isinstance(ltq, bool) or not isinstance(ltq, int):
            raise ValueError("tick 'ltq' must be an integer")
        if ltq < 0:
            raise ValueError(f"tick 'ltq' must be >= 0, got {ltq}")

        return cls(instrument=instrument.strip(), timestamp=timestamp, ltp=ltp, ltq=ltq)

    def to_dict(self) -> dict:
        """Serialise back to the wire format."""
        return {
            "instrument": self.instrument,
            "timestamp": self.timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "ltp": self.ltp,
            "ltq": self.ltq,
        }


def _parse_timestamp(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp, accepting a trailing ``Z``.

    Naive timestamps (no offset) are treated as UTC, because the feed is
    documented as UTC.  Returns an aware UTC datetime.
    """
    text = raw.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"tick 'timestamp' is not ISO-8601: {raw!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)
