"""Simulated exchange: accepts every request and logs it to CSV with a timestamp.

It deliberately does no rate limiting of its own - the CSV is the evidence
that the executor never sent more than the limit, and verify.py checks it.
"""
from __future__ import annotations

import asyncio
import csv
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Awaitable, Callable

from .models import Action

FIELDS = ["seq", "received_at_utc", "received_mono", "action", "order_id",
          "symbol", "side", "qty", "price"]


class SimulatedExchange:
    def __init__(self, csv_path: str | Path, *, latency: float = 0.0,
                 clock: Callable[[], float] = time.monotonic):
        self.path = Path(csv_path)
        self.latency = latency
        self._clock = clock
        self._file = None
        self._writer = None
        self.seq = 0
        self.received: list[tuple[float, Action]] = []

    def open(self) -> "SimulatedExchange":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("w", newline="", encoding="utf-8")  # one file per run
        self._writer = csv.writer(self._file)
        self._writer.writerow(FIELDS)
        return self

    def close(self) -> None:
        if self._file:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()
            self._file = None

    def __enter__(self):
        return self.open()

    def __exit__(self, *exc):
        self.close()

    def submit(self, action: Action) -> Awaitable[int]:
        """Send now, reply later.

        The request is recorded synchronously - the same moment the executor
        took its rate-limit slot - and the returned awaitable resolves with
        the exchange sequence number after ``latency``.
        """
        t = self._clock()
        self.seq += 1
        seq = self.seq
        self.received.append((t, action))
        if self._writer:
            self._writer.writerow([
                seq, datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                f"{t:.6f}", action.type.value, action.order_id, action.symbol or "",
                action.side.value if action.side else "", action.qty or "",
                action.price if action.price is not None else "",
            ])
            self._file.flush()
        return self._reply(seq)

    async def _reply(self, seq: int) -> int:
        if self.latency:
            await asyncio.sleep(self.latency)
        return seq
