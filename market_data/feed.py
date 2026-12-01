from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Callable, Iterable

from .models import Quote
from .sources import QuoteSource

log = logging.getLogger(__name__)

_CLOSED = object()


class Subscription:
    """Bounded queue of quotes for one consumer.

    If the consumer falls behind we drop the *oldest* quote. For top-of-book
    data an old quote is worthless once a newer one exists, and we never want
    a slow strategy to back up the socket reader.
    """

    def __init__(self, symbols: Iterable[str] | None, maxsize: int):
        self.symbols = frozenset(s.upper() for s in symbols) if symbols else None
        self.dropped = 0
        self.closed = False
        self._queue: asyncio.Queue = asyncio.Queue(maxsize)

    def wants(self, symbol: str) -> bool:
        return self.symbols is None or symbol in self.symbols

    def _push(self, item) -> None:
        if self._queue.full():
            self._queue.get_nowait()
            self.dropped += 1
        self._queue.put_nowait(item)

    def _close(self) -> None:
        if not self.closed:
            self.closed = True
            self._push(_CLOSED)

    async def get(self) -> Quote:
        item = await self._queue.get()
        if item is _CLOSED:
            self._queue.put_nowait(_CLOSED)  # keep it closed for other waiters
            raise StopAsyncIteration
        return item

    def __aiter__(self):
        return self

    async def __anext__(self) -> Quote:
        return await self.get()


class MarketDataFeed:
    """Keeps one connection to a quote source alive and fans quotes out.

    - ``latest(symbol)`` gives the last quote seen (cheap, no awaiting)
    - ``subscribe()`` gives an async iterator of updates
    - the connection is re-opened with exponential backoff + jitter
    """

    def __init__(self, source: QuoteSource, symbols: Iterable[str], *,
                 stale_after: float = 10.0, backoff_initial: float = 0.5,
                 backoff_max: float = 30.0, clock: Callable[[], float] = time.time):
        self.source = source
        self.symbols = sorted({s.upper() for s in symbols})
        if not self.symbols:
            raise ValueError("need at least one symbol")
        self.stale_after = stale_after
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self._clock = clock

        self._latest: dict[str, Quote] = {}
        self._subs: list[Subscription] = []
        self._task: asyncio.Task | None = None

        self.reconnects = 0
        self.messages = 0
        self.last_error: Exception | None = None

    # ---- reading state -------------------------------------------------

    def latest(self, symbol: str) -> Quote | None:
        return self._latest.get(symbol.upper())

    def snapshot(self) -> dict[str, Quote]:
        return dict(self._latest)

    def is_stale(self, symbol: str) -> bool:
        q = self.latest(symbol)
        return q is None or self._clock() - q.received_at > self.stale_after

    def subscribe(self, symbols: Iterable[str] | None = None, maxsize: int = 1000) -> Subscription:
        sub = Subscription(symbols, maxsize)
        self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        if sub in self._subs:
            self._subs.remove(sub)
        sub._close()

    async def wait_for(self, symbol: str, timeout: float | None = None) -> Quote:
        """Return the current quote, or wait for the first one to arrive."""
        q = self.latest(symbol)
        if q is not None:
            return q
        sub = self.subscribe([symbol], maxsize=1)
        try:
            return await asyncio.wait_for(sub.get(), timeout)
        finally:
            self.unsubscribe(sub)

    # ---- lifecycle -------------------------------------------------------

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        if self.running:
            return
        self._task = asyncio.create_task(self._run(), name="market-data-feed")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        for sub in self._subs:
            sub._close()
        self._subs.clear()

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop()

    # ---- internals -------------------------------------------------------

    async def _run(self) -> None:
        delay = self.backoff_initial
        while True:
            try:
                async for quote in self.source.stream(self.symbols):
                    self._dispatch(quote)
                    delay = self.backoff_initial  # healthy again
                log.warning("quote stream closed by remote")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = exc
                log.warning("quote stream failed: %r", exc)

            self.reconnects += 1
            wait = delay * random.uniform(0.5, 1.0)
            log.info("reconnecting in %.2fs (attempt %d)", wait, self.reconnects)
            await asyncio.sleep(wait)
            delay = min(delay * 2, self.backoff_max)

    def _dispatch(self, quote: Quote) -> None:
        if quote.symbol not in self.symbols:
            return
        if quote.bid > quote.ask > 0:
            # crossed book from the venue - happens during auctions / bad ticks
            log.debug("crossed quote ignored: %s", quote)
            return
        self.messages += 1
        self._latest[quote.symbol] = quote
        for sub in self._subs:
            if sub.wants(quote.symbol):
                sub._push(quote)
