from __future__ import annotations

import asyncio
import concurrent.futures
import itertools
import logging
import time
from dataclasses import dataclass, field, replace
from typing import Awaitable, Callable, Protocol

from .limiter import RollingWindowLimiter
from .models import Action, ActionType, Result, Side

log = logging.getLogger(__name__)

# lower runs first: taking risk off beats putting new risk on
PRIORITY = {ActionType.CANCEL: 0, ActionType.MODIFY: 1, ActionType.PLACE: 2}


class Exchange(Protocol):
    def submit(self, action: Action) -> Awaitable[int]:
        """Put the request on the wire now; the awaitable is the reply."""


class ExecutorClosed(RuntimeError):
    pass


@dataclass(order=True)
class _Job:
    priority: int
    seq: int
    action: Action = field(compare=False)
    future: asyncio.Future = field(compare=False)
    dropped: bool = field(compare=False, default=False)


class OrderExecutor:
    """Every place / modify / cancel goes through one queue and one limiter.

    * Producers (tasks, or threads via the "*_threadsafe" methods) only
      enqueue; they never touch the limiter themselves, so nobody can skip it.
    * A single dispatcher pulls jobs in priority + FIFO order, waits for a
      slot and sends the request in the same step, with no await in between,
      so the exchange sees it at the time the slot was taken. The reply is
      awaited in its own task - a slow exchange doesn't hold up the next send.
    * While a PLACE is still queued, a MODIFY of that order is folded into it
      and a CANCEL removes it. Neither costs a slot.
    * A CANCEL also drops any MODIFY of the same order still waiting in the
      queue - modifying an order we're about to cancel is a wasted slot.
    """

    def __init__(self, exchange: Exchange, limiter: RollingWindowLimiter | None = None,
                 *, clock: Callable[[], float] = time.monotonic):
        self.exchange = exchange
        self.limiter = limiter or RollingWindowLimiter(clock=clock)
        self._clock = clock
        self._queue: asyncio.PriorityQueue[_Job] = asyncio.PriorityQueue()
        self._seq = itertools.count()
        self._queued_places: dict[str, _Job] = {}
        self._queued_modifies: dict[str, list[_Job]] = {}
        self._in_flight: set[asyncio.Task] = set()
        self._dispatcher: asyncio.Task | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = True
        self.stats = {"requested": 0, "dispatched": 0, "merged": 0, "cancelled_locally": 0,
                      "superseded": 0, "failed": 0}

    # ---- public API (call from the event loop) ---------------------------

    def place(self, order_id: str, symbol: str, side: Side, qty: int, price: float) -> asyncio.Future:
        if qty <= 0 or price <= 0:
            raise ValueError("qty and price must be positive")
        return self._submit(Action(ActionType.PLACE, order_id, symbol, side, qty, price))

    def modify(self, order_id: str, *, qty: int | None = None, price: float | None = None) -> asyncio.Future:
        if qty is None and price is None:
            raise ValueError("modify needs a new qty or price")
        return self._submit(Action(ActionType.MODIFY, order_id, qty=qty, price=price))

    def cancel(self, order_id: str) -> asyncio.Future:
        return self._submit(Action(ActionType.CANCEL, order_id))

    # ---- API call from another thread --------------------------------------

    def place_threadsafe(self, *args, **kw) -> concurrent.futures.Future:
        return self._from_thread(self.place, *args, **kw)

    def modify_threadsafe(self, *args, **kw) -> concurrent.futures.Future:
        return self._from_thread(self.modify, *args, **kw)

    def cancel_threadsafe(self, *args, **kw) -> concurrent.futures.Future:
        return self._from_thread(self.cancel, *args, **kw)

    def _from_thread(self, fn, *args, **kw) -> concurrent.futures.Future:
        if self._loop is None:
            raise ExecutorClosed("executor not started")

        async def call():
            return await fn(*args, **kw)

        return asyncio.run_coroutine_threadsafe(call(), self._loop)

    # ---- lifecycle --------------------------------------------------------

    async def start(self) -> None:
        if self._dispatcher:
            return
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="order-dispatcher")

    async def stop(self, drain: bool = True) -> None:
        """Stop taking new actions. drain=True sends what's queued first."""
        self._closed = True
        if drain and self._dispatcher:
            await self._queue.join()
        if self._dispatcher:
            self._dispatcher.cancel()
            await asyncio.gather(self._dispatcher, return_exceptions=True)
            self._dispatcher = None
        while not self._queue.empty():
            job = self._queue.get_nowait()
            if not job.future.done():
                job.future.set_exception(ExecutorClosed("executor stopped before sending"))
            self._queue.task_done()
        self._queued_places.clear()
        self._queued_modifies.clear()
        if self._in_flight:
            await asyncio.gather(*self._in_flight, return_exceptions=True)

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, exc_type, *_):
        await self.stop(drain=exc_type is None)

    @property
    def pending(self) -> int:
        return self._queue.qsize()

    # ---- internals ----------------------------------------------------------

    def _submit(self, action: Action) -> asyncio.Future:
        if self._closed:
            raise ExecutorClosed("executor is not accepting actions")
        self.stats["requested"] += 1
        fut = asyncio.get_running_loop().create_future()
        queued = self._queued_places.get(action.order_id)

        if queued is not None and action.type is ActionType.CANCEL:
            # never reached the exchange, so nothing to cancel there
            queued.dropped = True
            del self._queued_places[action.order_id]
            queued.future.set_result(Result(ActionType.PLACE, action.order_id, "CANCELLED_LOCALLY"))
            fut.set_result(Result(ActionType.CANCEL, action.order_id, "CANCELLED_LOCALLY"))
            self.stats["cancelled_locally"] += 1
            return fut

        if queued is not None and action.type is ActionType.MODIFY:
            queued.action = replace(queued.action,
                                    qty=action.qty if action.qty is not None else queued.action.qty,
                                    price=action.price if action.price is not None else queued.action.price)
            fut.set_result(Result(ActionType.MODIFY, action.order_id, "MERGED"))
            self.stats["merged"] += 1
            return fut

        if action.type is ActionType.CANCEL:
            for stale in self._queued_modifies.pop(action.order_id, []):
                stale.dropped = True
                stale.future.set_result(Result(ActionType.MODIFY, action.order_id, "SUPERSEDED"))
                self.stats["superseded"] += 1

        job = _Job(PRIORITY[action.type], next(self._seq), action, fut)
        if action.type is ActionType.PLACE:
            self._queued_places[action.order_id] = job
        elif action.type is ActionType.MODIFY:
            self._queued_modifies.setdefault(action.order_id, []).append(job)
        self._queue.put_nowait(job)
        return fut

    async def _dispatch_loop(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                if job.dropped or job.future.cancelled():
                    continue
                try:
                    sent_at = await self.limiter.acquire()
                except asyncio.CancelledError:
                    # stopped while this job was waiting for a slot
                    if not job.future.done():
                        job.future.set_exception(ExecutorClosed("executor stopped before sending"))
                    raise
                # a cancel/modify may have landed while we waited for the slot
                if job.dropped:
                    continue  # the slot goes unused, which only errs on the safe side
                self._forget(job)
                try:
                    reply = self.exchange.submit(job.action)
                except Exception as exc:
                    self._fail(job, exc)
                    continue
                self.stats["dispatched"] += 1
                task = asyncio.create_task(self._await_reply(job, reply, sent_at))
                self._in_flight.add(task)
                task.add_done_callback(self._in_flight.discard)
            finally:
                self._queue.task_done()

    def _forget(self, job: _Job) -> None:
        oid = job.action.order_id
        if job.action.type is ActionType.PLACE:
            self._queued_places.pop(oid, None)
        elif job.action.type is ActionType.MODIFY:
            jobs = self._queued_modifies.get(oid)
            if jobs and job in jobs:
                jobs.remove(job)
                if not jobs:
                    del self._queued_modifies[oid]

    def _fail(self, job: _Job, exc: Exception) -> None:
        self.stats["failed"] += 1
        log.warning("exchange rejected %s %s: %r", job.action.type.value, job.action.order_id, exc)
        if not job.future.done():
            job.future.set_exception(exc)

    async def _await_reply(self, job: _Job, reply: Awaitable[int], sent_at: float) -> None:
        try:
            seq = await reply
        except Exception as exc:
            self._fail(job, exc)
        else:
            if not job.future.done():
                job.future.set_result(Result(job.action.type, job.action.order_id, "SENT", seq, sent_at))
