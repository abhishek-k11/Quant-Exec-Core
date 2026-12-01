from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

REQUIRED_FIELDS = ("instrument", "timestamp", "ltp", "ltq")


class TickError(ValueError):
    """Raised for a message that can't be turned into a valid Tick."""


@dataclass(frozen=True, slots=True)
class Tick:
    """One executed trade, as reported by the exchange."""

    instrument: str
    ts: datetime  # exchange timestamp, always UTC
    ltp: float
    ltq: int

    @property
    def key(self) -> tuple:
        # the feed has no trade id, so this is the closest thing to one
        return (self.instrument, self.ts, self.ltp, self.ltq)

    def to_json(self) -> str:
        return json.dumps({
            "instrument": self.instrument,
            "timestamp": format_ts(self.ts),
            "ltp": self.ltp,
            "ltq": self.ltq,
        })


@dataclass(frozen=True, slots=True)
class Candle:
    instrument: str
    start: datetime
    interval: int  # seconds
    open: float
    high: float
    low: float
    close: float
    volume: int
    trades: int
    complete: bool = True

    @property
    def end(self) -> datetime:
        return self.start + timedelta(seconds=self.interval)


def parse_ts(value) -> datetime:
    if not isinstance(value, str):
        raise TickError("timestamp must be an ISO-8601 string")
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        raise TickError(f"bad timestamp: {value!r}") from None
    if dt.tzinfo is None:
        raise TickError("timestamp must carry a timezone (e.g. a trailing Z)")
    return dt.astimezone(timezone.utc)


def format_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _is_number(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def parse_tick(raw: str | bytes) -> Tick:
    try:
        msg = json.loads(raw)
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
        raise TickError(f"not valid JSON: {exc}") from None
    if not isinstance(msg, dict):
        raise TickError("tick must be a JSON object")

    missing = [f for f in REQUIRED_FIELDS if f not in msg]
    if missing:
        raise TickError(f"missing fields: {missing}")

    instrument = msg["instrument"]
    if not isinstance(instrument, str) or not instrument.strip():
        raise TickError("instrument must be a non-empty string")

    ltp = msg["ltp"]
    if not _is_number(ltp) or not math.isfinite(ltp) or ltp <= 0:
        raise TickError(f"ltp must be a positive number, got {ltp!r}")

    ltq = msg["ltq"]
    if not _is_number(ltq) or ltq <= 0 or int(ltq) != ltq:
        raise TickError(f"ltq must be a positive whole number, got {ltq!r}")

    return Tick(instrument.strip().upper(), parse_ts(msg["timestamp"]), float(ltp), int(ltq))
