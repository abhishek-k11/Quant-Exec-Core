from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Quote:
    """Top of book for one symbol."""

    symbol: str
    bid: float
    bid_size: float
    ask: float
    ask_size: float
    received_at: float  # local wall clock (time.time()) when the message arrived

    @property
    def mid(self) -> float:
        return (self.bid + self.ask) / 2

    @property
    def spread(self) -> float:
        return self.ask - self.bid

    @property
    def spread_bps(self) -> float:
        mid = self.mid
        return (self.spread / mid) * 10_000 if mid else 0.0
