from __future__ import annotations

import itertools
from dataclasses import dataclass
from enum import Enum

_ids = itertools.count(1)


def new_order_id() -> str:
    return f"C{next(_ids):06d}"


class ActionType(str, Enum):
    PLACE = "PLACE"
    MODIFY = "MODIFY"
    CANCEL = "CANCEL"


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


@dataclass(frozen=True)
class Action:
    """One exchange-bound request. All three types share the same rate limit."""

    type: ActionType
    order_id: str
    symbol: str | None = None
    side: Side | None = None
    qty: int | None = None
    price: float | None = None


@dataclass(frozen=True)
class Result:
    type: ActionType
    order_id: str
    status: str                       # SENT | MERGED | CANCELLED_LOCALLY | SUPERSEDED
    exchange_seq: int | None = None   # only when it actually reached the exchange
    dispatched_at: float | None = None
