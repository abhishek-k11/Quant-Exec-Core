from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from enum import Enum


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


def new_client_id() -> str:
    return "ox-" + uuid.uuid4().hex[:20]


@dataclass(frozen=True)
class Order:
    symbol: str
    side: Side
    qty: float
    price: float | None = None
    type: OrderType = OrderType.LIMIT
    client_order_id: str = field(default_factory=new_client_id)

    def __post_init__(self):
        if self.qty <= 0:
            raise ValueError("qty must be positive")
        if self.type is OrderType.LIMIT and (self.price is None or self.price <= 0):
            raise ValueError("limit orders need a positive price")


@dataclass(frozen=True)
class Ack:
    client_order_id: str
    exchange_order_id: str
    status: str  # whatever the venue says: NEW, FILLED, CANCELED ...
    attempts: int = 1
