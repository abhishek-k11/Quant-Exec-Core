"""In-memory exchange used by the examples and tests.

It enforces its own rate limit independently of ours, so if the executor's
limiter is misconfigured you actually see 429s.
"""
from __future__ import annotations

import asyncio
import itertools
import time
from collections import deque

from .errors import OrderRejected, RateLimitExceeded
from .models import Ack, Order


class PaperExchange:
    def __init__(self, limit: int = 10, window: float = 1.0, latency: float = 0.0,
                 clock=time.monotonic):
        self.limit = limit
        self.window = window
        self.latency = latency
        self._clock = clock
        self._hits: deque[float] = deque()
        self._ids = itertools.count(1)
        self.orders: dict[str, Ack] = {}
        self.calls: list[tuple[str, str, float]] = []  # (kind, client_id, ts)
        self._failures: deque[Exception] = deque()

    def fail_next(self, *excs: Exception) -> None:
        self._failures.extend(excs)

    def _gate(self) -> None:
        now = self._clock()
        while self._hits and self._hits[0] <= now - self.window:
            self._hits.popleft()
        if len(self._hits) >= self.limit:
            raise RateLimitExceeded("429 too many requests",
                                    retry_after=self._hits[0] + self.window - now)
        self._hits.append(now)

    async def _roundtrip(self, kind: str, cid: str) -> None:
        if self.latency:
            await asyncio.sleep(self.latency)
        self._gate()
        self.calls.append((kind, cid, self._clock()))
        if self._failures:
            raise self._failures.popleft()

    async def place_order(self, order: Order) -> Ack:
        await self._roundtrip("place", order.client_order_id)
        # same client id twice = a retry after a timeout; don't double-book it
        if order.client_order_id in self.orders:
            return self.orders[order.client_order_id]
        if order.symbol.upper() == "HALTED":
            raise OrderRejected("symbol halted")
        ack = Ack(order.client_order_id, f"EX{next(self._ids)}", "NEW")
        self.orders[order.client_order_id] = ack
        return ack

    async def cancel_order(self, symbol: str, client_order_id: str) -> Ack:
        await self._roundtrip("cancel", client_order_id)
        existing = self.orders.get(client_order_id)
        if existing is None:
            raise OrderRejected("unknown order")
        ack = Ack(client_order_id, existing.exchange_order_id, "CANCELED")
        self.orders[client_order_id] = ack
        return ack

