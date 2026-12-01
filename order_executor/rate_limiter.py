"""Sliding-window (rolling) rate limiter: max N actions per rolling second.

The exchange allows at most ``max_actions`` order actions in *any* rolling
``window_seconds`` window, counted collectively across placements,
modifications and cancellations.  This limiter is the single choke point
every exchange-bound action passes through, so the limit cannot be bypassed
by using a different action type or a different producer thread.

Implementation: a deque of dispatch timestamps (``time.monotonic``) guarded
by one ``threading.Condition``.  ``acquire()`` prunes timestamps older than
the window, dispatches immediately if a slot is free, otherwise waits until
the oldest timestamp ages out of the window.  Because the check and the
recording happen under the same lock, concurrent callers can never both
claim the last slot — the 11th action in a window always waits.

The granted timestamp matters: ``acquire()`` *returns* the monotonic time
at which the slot was granted, and callers must record that value as the
dispatch time (see :meth:`SlidingWindowRateLimiter.acquire`).  Taking a
fresh timestamp after dispatch would be wrong under contention — a thread
granted a slot can be descheduled before it dispatches, and its later
timestamp could land inside a window that already holds 10 dispatches.
The slot and the dispatch are one atomic step: the exchange records the
granted time, so the recorded dispatch times satisfy the limit exactly.

Waiting callers sleep on the condition variable (not a spin loop), so an
idle limiter costs nothing and a queued action wakes the moment its slot
opens.
"""

from __future__ import annotations

import threading
import time
from collections import deque


class RateLimitTimeout(TimeoutError):
    """Raised when no rate-limit slot opens within the requested timeout."""


class SlidingWindowRateLimiter:
    """Thread-safe rolling-window limiter (default: 10 actions / 1 second)."""

    def __init__(self, max_actions: int = 10, window_seconds: float = 1.0) -> None:
        if max_actions <= 0:
            raise ValueError("max_actions must be positive")
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        self.max_actions = max_actions
        self.window_seconds = window_seconds
        self._timestamps: deque[float] = deque()
        self._cond = threading.Condition(threading.Lock())
        self.acquired_total = 0
        self.waited_total = 0

    def acquire(self, timeout: float | None = None) -> float:
        """Block until a slot in the rolling window is available.

        Returns the granted slot's ``time.monotonic()`` timestamp.  The
        caller must dispatch immediately and record this value as the
        dispatch time — it is the timestamp the limit was enforced
        against, so recorded dispatch times satisfy the limit exactly.

        Raises:
            RateLimitTimeout: if ``timeout`` elapses first (``None`` waits
                indefinitely).
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            while True:
                now = time.monotonic()
                self._prune(now)
                if len(self._timestamps) < self.max_actions:
                    self._timestamps.append(now)
                    self.acquired_total += 1
                    self._cond.notify_all()
                    return now
                # No slot: wait until the oldest dispatch leaves the window.
                wait_for = self._timestamps[0] + self.window_seconds - now
                if wait_for <= 0:
                    continue  # re-prune; the slot may have just opened
                self.waited_total += 1
                if deadline is None:
                    self._cond.wait(timeout=wait_for)
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise RateLimitTimeout(
                            f"no rate-limit slot within {timeout}s")
                    self._cond.wait(timeout=min(wait_for, remaining))

    def try_acquire(self) -> float | None:
        """Take a slot immediately if one is free.

        Returns the granted slot's timestamp, or ``None`` if no slot is
        free right now.
        """
        with self._cond:
            now = time.monotonic()
            self._prune(now)
            if len(self._timestamps) < self.max_actions:
                self._timestamps.append(now)
                self.acquired_total += 1
                self._cond.notify_all()
                return now
            return None

    def _prune(self, now: float) -> None:
        """Drop timestamps that fell out of the rolling window."""
        cutoff = now - self.window_seconds
        while self._timestamps and self._timestamps[0] <= cutoff:
            self._timestamps.popleft()
