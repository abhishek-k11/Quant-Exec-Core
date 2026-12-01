from __future__ import annotations

import asyncio
import logging
import random
from collections import defaultdict
from typing import Callable, Iterable

from websockets.asyncio.client import connect

from .models import Tick, TickError, parse_tick

log = logging.getLogger(__name__)

_CLOSED = object()


class Subscription:
    """A strategy's own bounded queue of ticks.

    When a strategy falls behind, the oldest tick is dropped (and counted)
    instead of slowing the feed down for everyone else.
    """

    def __init__(self, name: str, instruments: Iterable[str] | None, maxsize: int):
        self.name = name
        self.instruments = frozenset(i.upper() for i in instruments) if instruments else None
        self.received = 0
        self.dropped = 0
        self._queue: asyncio.Queue = asyncio.Queue(maxsize)
        self._closed = False

    def _push(self, item) -> None:
        if self._queue.full():
            self._queue.get_nowait()
            self.dropped += 1
        self._queue.put_nowait(item)

    def _close(self) -> None:
        if not self._closed:
            self._closed = True
            self._push(_CLOSED)

    async def get(self) -> Tick:
        item = await self._queue.get()
        if item is _CLOSED:
            self._queue.put_nowait(_CLOSED)
            raise StopAsyncIteration
        self.received += 1
        return item

    def __aiter__(self):
        return self

    async def __anext__(self) -> Tick:
        return await self.get()


class MarketDataFeed:
    """One upstream WebSocket connection, shared by every subscriber.

    Each message is parsed once. Sync handlers (the candle builder) run inline
    because they are cheap; strategies get the tick through their own queue.
    Fan-out goes through an instrument -> subscribers index, so a tick is only
    touched by the strategies that asked for that instrument.
    """

    def __init__(self, url: str, *, backoff_initial: float = 0.5, backoff_max: float = 10.0,
                 open_timeout: float = 5.0):
        self.url = url
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.open_timeout = open_timeout

        self._by_instrument: dict[str, list[Subscription]] = defaultdict(list)
        self._wildcard: list[Subscription] = []
        self._subs: list[Subscription] = []
        self._handlers: list[Callable[[Tick], None]] = []
        self._task: asyncio.Task | None = None
        self.connected = asyncio.Event()

        self.stats = {"messages": 0, "ticks": 0, "invalid": 0, "connects": 0, "disconnects": 0}

    # ---- wiring -----------------------------------------------------------

    def subscribe(self, name: str, instruments: Iterable[str] | None = None,
                  maxsize: int = 10_000) -> Subscription:
        sub = Subscription(name, instruments, maxsize)
        self._subs.append(sub)
        if sub.instruments is None:
            self._wildcard.append(sub)
        else:
            for inst in sub.instruments:
                self._by_instrument[inst].append(sub)
        return sub

    def add_handler(self, fn: Callable[[Tick], None]) -> None:
        """Called inline for every valid tick. Must be fast and must not block."""
        self._handlers.append(fn)

    # ---- lifecycle --------------------------------------------------------

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="market-data-feed")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        self.connected.clear()
        for sub in self._subs:
            sub._close()

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop()

    async def _run(self) -> None:
        delay = self.backoff_initial
        while True:
            try:
                async with connect(self.url, open_timeout=self.open_timeout,
                                   ping_interval=10, ping_timeout=10) as ws:
                    self.stats["connects"] += 1
                    self.connected.set()
                    log.info("connected to %s", self.url)
                    delay = self.backoff_initial
                    async for raw in ws:
                        self._on_message(raw)
                log.warning("feed closed by server")
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # refused, reset, timeout ...
                log.warning("feed error: %r", exc)
            self.connected.clear()
            self.stats["disconnects"] += 1
            wait = delay * random.uniform(0.5, 1.0)
            log.info("reconnecting in %.2fs", wait)
            await asyncio.sleep(wait)
            delay = min(delay * 2, self.backoff_max)

    def _on_message(self, raw) -> None:
        self.stats["messages"] += 1
        try:
            tick = parse_tick(raw)
        except TickError as exc:
            self.stats["invalid"] += 1
            log.debug("dropped bad message: %s", exc)
            return
        self.stats["ticks"] += 1
        for fn in self._handlers:
            try:
                fn(tick)
            except Exception:
                log.exception("tick handler failed")
        for sub in self._by_instrument.get(tick.instrument, ()):
            sub._push(tick)
        for sub in self._wildcard:
            sub._push(tick)
