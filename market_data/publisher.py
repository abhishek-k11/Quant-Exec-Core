"""Local WebSocket tick publisher (stands in for the exchange feed).

Broadcasts random-walk trades for a few instruments to every connected
client. It can also inject the messy stuff a real feed sends now and then:
duplicates, out-of-order ticks and garbage messages.

Run on its own:  python -m market_data.publisher --port 8765
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
from datetime import datetime, timezone

from websockets.asyncio.server import broadcast, serve

from .models import Tick

log = logging.getLogger(__name__)

DEFAULT_PRICES = {"INFY": 1520.0, "TCS": 3410.0, "RELIANCE": 2890.0, "HDFCBANK": 1675.0}


class TickPublisher:
    def __init__(self, prices: dict[str, float] | None = None, *, host: str = "127.0.0.1",
                 port: int = 8765, ticks_per_sec: float = 20.0, duplicate_rate: float = 0.0,
                 out_of_order_rate: float = 0.0, garbage_rate: float = 0.0,
                 seed: int | None = None):
        self.prices = dict(prices or DEFAULT_PRICES)
        self.host = host
        self.port = port
        self.interval = 1.0 / ticks_per_sec
        self.duplicate_rate = duplicate_rate
        self.out_of_order_rate = out_of_order_rate
        self.garbage_rate = garbage_rate
        self.rng = random.Random(seed)
        self.sent = 0
        self._clients = set()
        self._server = None
        self._task: asyncio.Task | None = None

    @property
    def url(self) -> str:
        return f"ws://{self.host}:{self.port}"

    @property
    def clients(self) -> int:
        return len(self._clients)

    async def start(self) -> None:
        self._server = await serve(self._handler, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]  # port=0 -> real port
        self._task = asyncio.create_task(self._produce(), name="tick-publisher")
        log.info("publishing ticks on %s", self.url)

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def drop_clients(self) -> None:
        """Close every client connection - handy for testing reconnects."""
        await asyncio.gather(*(ws.close() for ws in list(self._clients)), return_exceptions=True)

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop()

    async def _handler(self, ws) -> None:
        self._clients.add(ws)
        try:
            await ws.wait_closed()
        finally:
            self._clients.discard(ws)

    def _next_tick(self) -> Tick:
        sym = self.rng.choice(list(self.prices))
        px = self.prices[sym] * (1 + self.rng.gauss(0, 0.0004))
        px = round(round(px / 0.05) * 0.05, 2)  # NSE-style 5 paise tick size
        self.prices[sym] = px
        return Tick(sym, datetime.now(timezone.utc), px, self.rng.randint(1, 200))

    def _send(self, msg: str) -> None:
        broadcast(self._clients, msg)
        self.sent += 1

    async def _produce(self) -> None:
        held: str | None = None  # a tick we're sitting on to send out of order
        while True:
            msg = self._next_tick().to_json()
            roll = self.rng.random()
            if roll < self.garbage_rate:
                self._send(json.dumps({"instrument": "INFY", "ltp": "oops"}))
            if held is None and self.rng.random() < self.out_of_order_rate:
                held = msg
            else:
                self._send(msg)
                if self.rng.random() < self.duplicate_rate:
                    self._send(msg)
                if held is not None:
                    self._send(held)
                    held = None
            await asyncio.sleep(self.interval)


async def _main(args) -> None:
    pub = TickPublisher(host=args.host, port=args.port, ticks_per_sec=args.rate,
                        duplicate_rate=args.dupes, out_of_order_rate=args.out_of_order)
    async with pub:
        print(f"Publishing on {pub.url}  (Ctrl+C to stop)")
        await asyncio.Event().wait()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Local tick publisher")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--rate", type=float, default=20, help="ticks per second, all instruments")
    p.add_argument("--dupes", type=float, default=0.02, help="chance a tick is sent twice")
    p.add_argument("--out-of-order", type=float, default=0.02)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(_main(p.parse_args()))
    except KeyboardInterrupt:
        pass
