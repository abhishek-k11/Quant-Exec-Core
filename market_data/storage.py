from __future__ import annotations

import csv
import os
from pathlib import Path
from typing import Iterable

from .models import Candle, format_ts

FIELDS = ["instrument", "start", "end", "open", "high", "low", "close",
          "volume", "trades", "complete"]


class CsvCandleWriter:
    """Appends candles to one CSV file.

    The header is written once when the file is new. If the file already exists
    with a different header we refuse to append rather than mix schemas.
    Every batch is flushed straight away, so a crash loses at most the candles
    that were still open.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.rows = 0
        self._file = None
        self._writer = None

    def open(self) -> "CsvCandleWriter":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        is_new = not self.path.exists() or self.path.stat().st_size == 0
        if not is_new:
            with self.path.open(newline="", encoding="utf-8") as f:
                header = next(csv.reader(f), None)
            if header != FIELDS:
                raise ValueError(f"{self.path} has a different header: {header}")
        self._file = self.path.open("a", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        if is_new:
            self._writer.writerow(FIELDS)
            self._file.flush()
        return self

    def write(self, candles: Iterable[Candle]) -> int:
        if self._file is None:
            raise RuntimeError("writer is not open")
        n = 0
        for c in candles:
            self._writer.writerow([
                c.instrument, format_ts(c.start), format_ts(c.end),
                f"{c.open:.2f}", f"{c.high:.2f}", f"{c.low:.2f}", f"{c.close:.2f}",
                c.volume, c.trades, int(c.complete),
            ])
            n += 1
        if n:
            self._file.flush()
            self.rows += n
        return n

    def close(self) -> None:
        if self._file is not None:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()
            self._file = None

    def __enter__(self):
        return self.open()

    def __exit__(self, *exc):
        self.close()
