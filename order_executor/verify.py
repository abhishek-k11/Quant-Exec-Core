"""Check a dispatch log never exceeds N actions in any rolling window.

    python -m order_executor.verify output/dispatched_actions.csv
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path
from typing import Iterable


def max_in_window(times: Iterable[float], window: float = 1.0) -> int:
    """Largest number of timestamps inside any half-open window [t, t + window)."""
    ts = sorted(times)
    best = left = 0
    for right, t in enumerate(ts):
        while t - ts[left] >= window:
            left += 1
        best = max(best, right - left + 1)
    return best


def read_times(path: str | Path) -> list[float]:
    with Path(path).open(newline="", encoding="utf-8") as f:
        return [float(row["received_mono"]) for row in csv.DictReader(f)]


def main() -> None:
    p = argparse.ArgumentParser(prog="python -m order_executor.verify")
    p.add_argument("csv")
    p.add_argument("--limit", type=int, default=10)
    p.add_argument("--window", type=float, default=1.0)
    args = p.parse_args()
    times = read_times(args.csv)
    peak = max_in_window(times, args.window)
    ok = peak <= args.limit
    print(f"{len(times)} actions, max {peak} in any {args.window:g}s window "
          f"-> {'OK' if ok else 'LIMIT BROKEN'}")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
