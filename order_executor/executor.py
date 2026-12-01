from __future__ import annotations

import asyncio
import itertools
import logging
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Awaitable, Callable, Protocol

from .errors import (ExecutorClosed, OrderExpired, OrderRejected, RateLimitExceeded,
                     RetriesExhausted, TransientError)
from .limiter import Cost, RateLimiter
from .models import Ack, Order

log = logging.getLogger(__name__)


class ExchangeClient(Protocol):
    async def place_order(self, order: Order) -> Ack: ...
    async def cancel_order(self, symbol: str, client_order_id: str) -> Ack: ...


class Priority(IntEnum):
    # lower runs first. Cancels jump the queue: getting out of a position or
    # pulling a stale quote matters more than putting new risk on.
    CANCEL = 0
    PLACE = 1


@dataclass(order=True)
class _Job:
    priority: int
    seq: int
    kind: str = field(compare=False)
    call: Callable[[], Awaitable[Ack]] = field(compare=False)
    cost: Cost = field(compare=False)
    future: asyncio.Future = field(compare=False)
    enqueued_at: float = field(compare=False)
    expires: bool = field(compare=False, default=True)


class OrderExecutor:
    def __init__(self, client: ExchangeClient, limiter: RateLimiter, *,
                 workers: int = 2, max_retries: int = 3, retry_delay: float = 0.2,
                 default_retry_after: float = 1.0,
                 max_queue_delay: float | None = None,
                 place_cost: Cost = 1, cancel_cost: Cost = 1,
                 clock: Callable[[], float] = time.monotonic):
        self.client = client
        self.limiter = limiter
        self.n_workers = workers
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.default_retry_after = default_retry_after
        self.max_queue_delay = max_queue_delay
        self.place_cost = place_cost
        self.cancel_cost = cancel_cost
        self._clock = clock

        self._queue: asyncio.PriorityQueue[_Job] = asyncio.PriorityQueue()
        self._seq = itertools.count()
        self._workers: list[asyncio.Task] = []
        self._closed = False
        self.stats: dict[str, int] = dict(sent=0, ok=0, rejected=0, rate_limited=0,
                                          transient=0, expired=0, failed=0)

    # ---- public API ------------------------------------------------------

    def submit(self, order: Order) -> asyncio.Future:
        return self._enqueue(Priority.PLACE, "place",
                             lambda: self.client.place_order(order), self.place_cost)

    def cancel(self, symbol: str, client_order_id: str) -> asyncio.Future:
        # cancels never expire - a late cancel is still better than none
        return self._enqueue(Priority.CANCEL, "cancel",
                             lambda: self.client.cancel_order(symbol, client_order_id),
                             self.cancel_cost, expires=False)

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    async def start(self) -> None:
        if self._workers:
            return
        self._closed = False
        self._workers = [asyncio.create_task(self._worker(i), name=f"order-worker-{i}")
                         for i in range(self.n_workers)]

    async def stop(self, drain: bool = True) -> None:
        """Stop accepting work. With drain=True whatever is queued still gets sent."""
        self._closed = True
        if drain:
            await self._queue.join()
        for t in self._workers:
            t.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers = []
        while not self._queue.empty():
            job = self._queue.get_nowait()
            if not job.future.done():
                job.future.set_exception(ExecutorClosed("executor stopped"))
            self._queue.task_done()

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop(drain=exc[0] is None)

    # ---- internals -------------------------------------------------------

    def _enqueue(self, prio: Priority, kind: str, call, cost: Cost, expires: bool = True):
        if self._closed:
            raise ExecutorClosed("executor is not accepting orders")
        fut = asyncio.get_running_loop().create_future()
        self._queue.put_nowait(_Job(int(prio), next(self._seq), kind, call, cost, fut,
                                    self._clock(), expires))
        return fut

    async def _worker(self, idx: int) -> None:
        while True:
            job = await self._queue.get()
            try:
                if job.future.cancelled():
                    continue
                try:
                    result = await self._run(job)
                except asyncio.CancelledError:
                    if not job.future.done():
                        job.future.set_exception(ExecutorClosed("worker cancelled"))
                    raise
                except Exception as exc:
                    if not job.future.done():
                        job.future.set_exception(exc)
                else:
                    if not job.future.done():
                        job.future.set_result(result)
            finally:
                self._queue.task_done()

    async def _run(self, job: _Job) -> Ack:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 2):
            await self.limiter.acquire(job.cost)

            # checked *after* the limiter wait, since that's where the time goes
            if job.expires and self.max_queue_delay is not None:
                age = self._clock() - job.enqueued_at
                if age > self.max_queue_delay:
                    self.stats["expired"] += 1
                    raise OrderExpired(f"{job.kind} waited {age:.2f}s, limit {self.max_queue_delay}s")

            self.stats["sent"] += 1
            try:
                ack: Any = await job.call()
            except RateLimitExceeded as exc:
                # our limiter and the venue disagree (shared key, clock skew, ...)
                self.stats["rate_limited"] += 1
                backoff = exc.retry_after if exc.retry_after is not None else self.default_retry_after
                log.warning("%s rate limited by exchange, pausing %.2fs", job.kind, backoff)
                self.limiter.pause(backoff)
                last_exc = exc
            except TransientError as exc:
                self.stats["transient"] += 1
                delay = self.retry_delay * 2 ** (attempt - 1)
                log.warning("%s failed (%s), retry %d in %.2fs", job.kind, exc, attempt, delay)
                last_exc = exc
                await asyncio.sleep(delay)
            except OrderRejected:
                self.stats["rejected"] += 1
                raise
            except Exception:
                self.stats["failed"] += 1
                raise
            else:
                self.stats["ok"] += 1
                if isinstance(ack, Ack) and ack.attempts != attempt:
                    ack = Ack(ack.client_order_id, ack.exchange_order_id, ack.status, attempt)
                return ack

        self.stats["failed"] += 1
        raise RetriesExhausted(f"{job.kind} gave up after {self.max_retries + 1} attempts") from last_exc
