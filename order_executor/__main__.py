"""Demo: several producers fire order actions at once; the executor keeps it to 10/s.

    python -m order_executor
    python -m order_executor --producers 8 --orders 15 --latency 0.2
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import random
import time

from .exchange import SimulatedExchange
from .executor import OrderExecutor
from .limiter import RollingWindowLimiter
from .models import Side, new_order_id
from .verify import max_in_window


async def producer(name: str, ex: OrderExecutor, orders: int, rng: random.Random) -> list:
    """Places orders, then modifies or cancels some of them, with no pacing at all."""
    futures = []
    ids = []
    for _ in range(orders):
        oid = new_order_id()
        ids.append(oid)
        futures.append(ex.place(oid, rng.choice(["INFY", "TCS", "RELIANCE"]),
                                rng.choice(list(Side)), rng.randint(1, 50) * 5,
                                round(rng.uniform(1500, 1550), 2)))
        if rng.random() < 0.1:  # changes its mind straight away
            futures.append(ex.cancel(oid))
    await asyncio.sleep(rng.uniform(0, 0.3))
    for oid in ids:
        roll = rng.random()
        if roll < 0.3:
            futures.append(ex.modify(oid, price=round(rng.uniform(1500, 1550), 2)))
        elif roll < 0.5:
            futures.append(ex.cancel(oid))
    return await asyncio.gather(*futures, return_exceptions=True)


async def run(args) -> None:
    rng = random.Random(args.seed)
    with SimulatedExchange(args.csv, latency=args.latency) as exchange:
        executor = OrderExecutor(exchange, RollingWindowLimiter(limit=args.limit))
        started = time.monotonic()
        async with executor:
            results = await asyncio.gather(*(
                producer(f"p{i}", executor, args.orders, rng) for i in range(args.producers)))
        took = time.monotonic() - started

    flat = [r for rs in results for r in rs]
    errors = [r for r in flat if isinstance(r, Exception)]
    times = [t for t, _ in exchange.received]
    peak = max_in_window(times, 1.0)
    s = executor.stats
    print(f"producers {args.producers}, actions requested {s['requested']}")
    print(f"sent to exchange {s['dispatched']}  merged into queued place {s['merged']}  "
          f"cancelled before sending {s['cancelled_locally']}  "
          f"modifies dropped by a cancel {s['superseded']}  errors {len(errors)}")
    print(f"took {took:.2f}s")
    print(f"max actions in any rolling 1s window: {peak} (limit {args.limit}) "
          f"{'OK' if peak <= args.limit else 'BROKEN'}")
    print(f"dispatch log: {args.csv}")


def main() -> None:
    p = argparse.ArgumentParser(prog="python -m order_executor")
    p.add_argument("--producers", type=int, default=5)
    p.add_argument("--orders", type=int, default=8, help="new orders per producer")
    p.add_argument("--limit", type=int, default=10)
    p.add_argument("--latency", type=float, default=0.05, help="simulated exchange reply time (s)")
    p.add_argument("--csv", default="output/dispatched_actions.csv")
    p.add_argument("--seed", type=int, default=None)
    args = p.parse_args()
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
