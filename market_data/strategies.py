"""Sample strategies. They only show that distribution works - no real trading."""
from __future__ import annotations

import logging
from collections import defaultdict, deque

from .feed import Subscription
from .models import Candle

log = logging.getLogger("strategy")


class MovingAverageCross:
    """Logs a signal when the fast average of trade prices crosses the slow one."""

    def __init__(self, name: str, fast: int = 5, slow: int = 20):
        self.name = name
        self.fast, self.slow = fast, slow
        self._prices: dict[str, deque] = defaultdict(lambda: deque(maxlen=slow))
        self._side: dict[str, int] = {}
        self.signals: list[tuple[str, str]] = []

    async def run(self, sub: Subscription) -> None:
        async for tick in sub:
            prices = self._prices[tick.instrument]
            prices.append(tick.ltp)
            if len(prices) < self.slow:
                continue
            fast = sum(list(prices)[-self.fast:]) / self.fast
            slow = sum(prices) / len(prices)
            side = 1 if fast > slow else -1
            prev = self._side.get(tick.instrument)
            self._side[tick.instrument] = side
            if prev is not None and side != prev:
                signal = "BUY" if side > 0 else "SELL"
                self.signals.append((tick.instrument, signal))
                log.info("[%s] %s %s @ %.2f", self.name, signal, tick.instrument, tick.ltp)


class CandlePrinter:
    """Prints each finished candle. Hooked to the recorder, not the tick feed."""

    def __call__(self, c: Candle) -> None:
        flag = "" if c.complete else "  (partial)"
        logging.getLogger("candles").info(
                 "%-9s %s UTC  O %.2f H %.2f L %.2f C %.2f V %d%s",
                 c.instrument, c.start.strftime("%H:%M"), c.open, c.high, c.low,
                 c.close, c.volume, flag)
