from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta
from typing import Callable

from .candles import CandleAggregator
from .models import Candle, Tick
from .storage import CsvCandleWriter

log = logging.getLogger(__name__)


class CandleRecorder:
    """Ticks in, finished candles out to CSV.

    Candles normally close when a later tick moves the watermark. If the feed
    goes quiet, a 1s timer moves the watermark using an *estimated* exchange
    clock (last exchange timestamp + local time elapsed since it arrived), so
    the last candle of a quiet period still gets written on time.
    """

    def __init__(self, aggregator: CandleAggregator, writer: CsvCandleWriter,
                 clock: Callable[[], float] = time.monotonic):
        self.aggregator = aggregator
        self.writer = writer
        self._clock = clock
        self._last_ts: datetime | None = None
        self._last_local = 0.0
        self._timer: asyncio.Task | None = None
        self.listeners: list[Callable[[Candle], None]] = []

    def on_tick(self, tick: Tick) -> None:
        if self._last_ts is None or tick.ts >= self._last_ts:
            self._last_ts, self._last_local = tick.ts, self._clock()
        self._emit(self.aggregator.add(tick))

    def check_idle(self) -> None:
        if self._last_ts is None:
            return
        estimate = self._last_ts + timedelta(seconds=self._clock() - self._last_local)
        self._emit(self.aggregator.advance_to(estimate))

    def _emit(self, candles: list[Candle]) -> None:
        if not candles:
            return
        self.writer.write(candles)
        for c in candles:
            for fn in self.listeners:
                fn(c)

    async def start(self, every: float = 1.0) -> None:
        self.writer.open()

        async def loop():
            while True:
                await asyncio.sleep(every)
                self.check_idle()

        self._timer = asyncio.create_task(loop(), name="candle-timer")

    async def stop(self) -> None:
        if self._timer:
            self._timer.cancel()
            await asyncio.gather(self._timer, return_exceptions=True)
            self._timer = None
        partial = self.aggregator.flush_all()
        if partial:
            log.info("writing %d unfinished candle(s) with complete=0", len(partial))
        self._emit(partial)
        self.writer.close()
