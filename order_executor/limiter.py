"""Client-side rate limiting.

Exchanges publish limits like "50 orders / 10s" and "1200 weight / 1m" and
usually several apply at once. Each one is modelled as a sliding window log.
See README for why this isn't a token bucket.
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Awaitable, Callable, Iterable, Mapping

Cost = int | Mapping[str, int]

_MIN_SLEEP = 0.001


class SlidingWindow:
    def __init__(self, limit: int, window: float, name: str | None = None):
        if limit <= 0 or window <= 0:
            raise ValueError("limit and window must be positive")
        self.limit = limit
        self.window = window
        self.name = name or f"{limit}/{window:g}s"
        self._log: deque[tuple[float, int]] = deque()
        self._used = 0

    def _evict(self, now: float) -> None:
        cutoff = now - self.window
        log = self._log
        while log and log[0][0] <= cutoff:
            self._used -= log.popleft()[1]

    def used(self, now: float) -> int:
        self._evict(now)
        return self._used

    def wait_time(self, cost: int, now: float) -> float:
        """Seconds until ``cost`` more units would fit. 0 means go now."""
        if cost > self.limit:
            raise ValueError(f"cost {cost} can never fit in window {self.name}")
        self._evict(now)
        excess = self._used + cost - self.limit
        if excess <= 0:
            return 0.0
        freed = 0
        for ts, c in self._log:
            freed += c
            if freed >= excess:
                return ts + self.window - now
        raise AssertionError("unreachable")  # pragma: no cover

    def record(self, cost: int, now: float) -> None:
        if cost:
            self._log.append((now, cost))
            self._used += cost

    def __repr__(self):
        return f"SlidingWindow({self.name})"


class RateLimiter:
    """All windows must have room before a request goes out.

    ``acquire`` is FIFO: callers queue on a lock, so a request that has been
    waiting can't be starved by newer ones slipping in.
    """

    def __init__(self, windows: Iterable[SlidingWindow], *,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        self.windows = {w.name: w for w in windows}
        if not self.windows:
            raise ValueError("need at least one window")
        self._clock = clock
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._paused_until = 0.0
        self.total_wait = 0.0

    def _costs(self, cost: Cost) -> dict[str, int]:
        if isinstance(cost, int):
            return {name: cost for name in self.windows}
        unknown = set(cost) - set(self.windows)
        if unknown:
            raise KeyError(f"unknown rate limit window(s): {sorted(unknown)}")
        return {name: cost.get(name, 0) for name in self.windows}

    def _wait(self, costs: dict[str, int], now: float) -> float:
        waits = [w.wait_time(costs[n], now) for n, w in self.windows.items()]
        waits.append(self._paused_until - now)
        return max(waits)

    def _record(self, costs: dict[str, int], now: float) -> None:
        for name, w in self.windows.items():
            w.record(costs[name], now)

    def pause(self, seconds: float) -> None:
        """Stop everything for a while, e.g. after a 429 with Retry-After."""
        self._paused_until = max(self._paused_until, self._clock() + seconds)

    def try_acquire(self, cost: Cost = 1) -> bool:
        if self._lock.locked():
            return False  # someone is already queued ahead of us
        costs = self._costs(cost)
        now = self._clock()
        if self._wait(costs, now) > 0:
            return False
        self._record(costs, now)
        return True

    async def acquire(self, cost: Cost = 1) -> float:
        """Block until the request may be sent. Returns seconds spent waiting."""
        costs = self._costs(cost)
        start = self._clock()
        async with self._lock:
            while True:
                now = self._clock()
                wait = self._wait(costs, now)
                if wait <= 0:
                    self._record(costs, now)
                    waited = now - start
                    self.total_wait += waited
                    return waited
                await self._sleep(max(wait, _MIN_SLEEP))

    def usage(self) -> dict[str, tuple[int, int]]:
        now = self._clock()
        return {n: (w.used(now), w.limit) for n, w in self.windows.items()}
