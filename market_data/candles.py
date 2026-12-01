"""1-minute OHLC aggregation on exchange time.

Rules (also in the README):

* A tick goes into the bucket of its *exchange* timestamp, floored to the
  interval. 09:15:59.999 is in the 09:15 candle, 09:16:00.000 is in 09:16.
* Open/close follow exchange time, not arrival order. A tick that arrives late
  but carries an earlier timestamp can still become the open.
* Duplicates: same instrument, timestamp, price and quantity as a tick already
  in that candle -> dropped.
* A candle closes once the watermark (latest exchange time seen on any
  instrument) is past its end + grace. Until then late ticks are still accepted.
* A tick for a candle that has already been closed is dropped and counted.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from .models import Candle, Tick

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class _Bar:
    __slots__ = ("start", "open", "high", "low", "close", "volume", "trades",
                 "first_ts", "last_ts", "seen")

    def __init__(self, start: datetime, tick: Tick):
        self.start = start
        self.open = self.high = self.low = self.close = tick.ltp
        self.volume = tick.ltq
        self.trades = 1
        self.first_ts = self.last_ts = tick.ts
        self.seen = {tick.key}

    def add(self, tick: Tick) -> bool:
        if tick.key in self.seen:
            return False
        self.seen.add(tick.key)
        if tick.ltp > self.high:
            self.high = tick.ltp
        if tick.ltp < self.low:
            self.low = tick.ltp
        if tick.ts < self.first_ts:
            self.first_ts, self.open = tick.ts, tick.ltp
        if tick.ts >= self.last_ts:  # same ms: the later arrival wins
            self.last_ts, self.close = tick.ts, tick.ltp
        self.volume += tick.ltq
        self.trades += 1
        return True

    def to_candle(self, instrument: str, interval: int, complete: bool) -> Candle:
        return Candle(instrument, self.start, interval, self.open, self.high, self.low,
                      self.close, self.volume, self.trades, complete)


class CandleAggregator:
    def __init__(self, interval: int = 60, grace: float = 2.0):
        if interval <= 0:
            raise ValueError("interval must be positive")
        self.interval = interval
        self._step = timedelta(seconds=interval)
        self._grace = timedelta(seconds=grace)
        self._bars: dict[str, dict[datetime, _Bar]] = {}
        self._closed_until: dict[str, datetime] = {}
        self.watermark: datetime | None = None
        self.stats = {"accepted": 0, "duplicates": 0, "late": 0, "closed": 0}

    def bucket(self, ts: datetime) -> datetime:
        elapsed = ts - _EPOCH
        return ts - (elapsed % self._step)

    def add(self, tick: Tick) -> list[Candle]:
        """Add a tick; returns any candles that closed because of it."""
        start = self.bucket(tick.ts)
        closed_until = self._closed_until.get(tick.instrument)
        if closed_until is not None and start < closed_until:
            self.stats["late"] += 1
            return []

        bars = self._bars.setdefault(tick.instrument, {})
        bar = bars.get(start)
        if bar is None:
            bars[start] = _Bar(start, tick)
        elif not bar.add(tick):
            self.stats["duplicates"] += 1
            return []

        self.stats["accepted"] += 1
        return self.advance_to(tick.ts)

    def advance_to(self, ts: datetime) -> list[Candle]:
        """Move the watermark forward (never back) and close what's due."""
        if self.watermark is None or ts > self.watermark:
            self.watermark = ts
        cutoff = self.watermark - self._grace
        out: list[Candle] = []
        for instrument, bars in self._bars.items():
            for start in sorted(bars):
                if start + self._step > cutoff:
                    break
                out.append(bars.pop(start).to_candle(instrument, self.interval, True))
                self._closed_until[instrument] = start + self._step
        self.stats["closed"] += len(out)
        out.sort(key=lambda c: (c.start, c.instrument))
        return out

    def flush_all(self) -> list[Candle]:
        """On shutdown: hand back every open candle, marked incomplete."""
        out = [bar.to_candle(inst, self.interval, False)
               for inst, bars in self._bars.items() for bar in bars.values()]
        self._bars.clear()
        out.sort(key=lambda c: (c.start, c.instrument))
        return out

    @property
    def open_candles(self) -> int:
        return sum(len(b) for b in self._bars.values())
