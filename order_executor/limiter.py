from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Awaitable, Callable


class RollingWindowLimiter:
    """At most ``limit`` acquisitions in any rolling ``window`` seconds.

    Keeps the timestamp of each of the last ``limit`` dispatches. A new one is
    allowed only when the oldest of them is at least ``window + margin`` old.
    That makes it exact for a rolling window - unlike a token bucket or a
    fixed per-second counter, which can both let ~2x the limit through around
    a boundary.

    ``margin`` covers jitter between the moment we record a dispatch and the
    moment the exchange stamps it.
    """

    def __init__(self, limit: int = 10, window: float = 1.0, margin: float = 0.005, *,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        if limit <= 0 or window <= 0 or margin < 0:
            raise ValueError("limit and window must be positive, margin non-negative")
        self.limit = limit
        self.span = window + margin
        self._clock = clock
        self._sleep = sleep
        self._stamps: deque[float] = deque(maxlen=limit)
        self._lock = asyncio.Lock()

    def wait_time(self, now: float) -> float:
        if len(self._stamps) < self.limit:
            return 0.0
        return max(0.0, self._stamps[0] + self.span - now)

    async def acquire(self) -> float:
        """Wait for a free slot, take it, and return the time it was taken."""
        async with self._lock:  # FIFO; also stops two waiters taking one slot
            while True:
                now = self._clock()
                wait = self.wait_time(now)
                if wait <= 0:
                    self._stamps.append(now)  # maxlen drops the oldest
                    return now
                await self._sleep(wait)
