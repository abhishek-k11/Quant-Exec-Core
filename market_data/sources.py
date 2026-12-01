"""Where quotes come from.

A source is anything with an async generator ``stream(symbols)`` that yields
Quote objects. When the connection dies the generator should just raise (or
return) - reconnecting is the feed's job, not the source's.
"""
from __future__ import annotations

import asyncio
import json
import random
import time
from typing import AsyncIterator, Protocol

from .models import Quote


class QuoteSource(Protocol):
    def stream(self, symbols: list[str]) -> AsyncIterator[Quote]: ...


class BinanceBookTicker:
    """Binance spot ``@bookTicker`` combined stream.

    Public endpoint, no API key needed. Binance drops every connection after
    24h, which is fine because the feed reconnects anyway.
    """

    DEFAULT_URL = "wss://stream.binance.com:9443/stream"

    def __init__(self, url: str = DEFAULT_URL, open_timeout: float = 10.0,
                 ping_interval: float = 20.0):
        self.url = url
        self.open_timeout = open_timeout
        self.ping_interval = ping_interval

    async def stream(self, symbols: list[str]) -> AsyncIterator[Quote]:
        try:
            import websockets
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("BinanceBookTicker needs `pip install websockets`") from exc

        streams = "/".join(f"{s.lower()}@bookTicker" for s in symbols)
        async with websockets.connect(
            f"{self.url}?streams={streams}",
            open_timeout=self.open_timeout,
            ping_interval=self.ping_interval,
        ) as ws:
            async for raw in ws:
                quote = self.parse(raw)
                if quote is not None:
                    yield quote

    @staticmethod
    def parse(raw: str | bytes, now: float | None = None) -> Quote | None:
        msg = json.loads(raw)
        data = msg.get("data", msg)
        # subscription acks / anything that isn't a book ticker
        if not all(k in data for k in ("s", "b", "B", "a", "A")):
            return None
        return Quote(
            symbol=data["s"].upper(),
            bid=float(data["b"]),
            bid_size=float(data["B"]),
            ask=float(data["a"]),
            ask_size=float(data["A"]),
            received_at=time.time() if now is None else now,
        )


class RandomWalkSource:
    """Fake feed for running offline / in tests.

    ``disconnect_every`` makes the stream blow up after N quotes so the
    reconnect path actually gets exercised.
    """

    def __init__(self, start_prices: dict[str, float], interval: float = 0.25,
                 vol_bps: float = 5.0, spread_bps: float = 2.0,
                 disconnect_every: int | None = None, seed: int | None = None):
        self.prices = {k.upper(): v for k, v in start_prices.items()}
        self.interval = interval
        self.vol = vol_bps / 10_000
        self.half_spread = spread_bps / 20_000
        self.disconnect_every = disconnect_every
        self.rng = random.Random(seed)
        self.connections = 0

    async def stream(self, symbols: list[str]) -> AsyncIterator[Quote]:
        self.connections += 1
        sent = 0
        while True:
            for sym in symbols:
                if self.disconnect_every and sent >= self.disconnect_every:
                    raise ConnectionError("simulated disconnect")
                px = self.prices[sym] * (1 + self.rng.gauss(0, self.vol))
                self.prices[sym] = px
                yield Quote(
                    symbol=sym,
                    bid=round(px * (1 - self.half_spread), 2),
                    bid_size=round(self.rng.uniform(0.1, 5), 3),
                    ask=round(px * (1 + self.half_spread), 2),
                    ask_size=round(self.rng.uniform(0.1, 5), 3),
                    received_at=time.time(),
                )
                sent += 1
            await asyncio.sleep(self.interval)
