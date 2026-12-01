"""Fire a burst of orders at a paper exchange with a 10 req/s limit and show
the executor spreading them out instead of getting 429'd.

    python examples/order_burst.py --orders 50
    python examples/order_burst.py --no-limiter     # see what happens without it
"""
import argparse
import asyncio
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from order_executor import (Order, OrderExecutor, PaperExchange, RateLimiter,  # noqa: E402
                            Side, SlidingWindow)


async def main(args):
    exchange = PaperExchange(limit=10, window=1.0, latency=0.02)
    our_limit = 1000 if args.no_limiter else 9  # keep one request of headroom
    limiter = RateLimiter([SlidingWindow(our_limit, 1.0, "orders")])
    executor = OrderExecutor(exchange, limiter, workers=4, max_retries=5)

    orders = [Order("BTCUSDT", Side.BUY if i % 2 else Side.SELL, 0.01, 60_000 + i)
              for i in range(args.orders)]

    t0 = time.monotonic()
    async with executor:
        futures = [executor.submit(o) for o in orders]
        # Once the first order is acked, cancel it. The cancel jumps ahead of
        # everything still queued. (Cancelling before the ack would race the
        # placement and get "unknown order" - see README.)
        await futures[0]
        cancel = executor.cancel("BTCUSDT", orders[0].client_order_id)
        queued_behind = executor.pending - 1
        results = await asyncio.gather(*futures, cancel, return_exceptions=True)
        print(f"cancel acked: {cancel.result().status} (jumped ahead of {queued_behind} queued orders)")

    took = time.monotonic() - t0
    errors = [r for r in results if isinstance(r, Exception)]
    print(f"{len(results) - len(errors)} ok, {len(errors)} failed in {took:.2f}s")
    print("executor stats:", executor.stats)
    if errors:
        print("first error:", repr(errors[0]))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--orders", type=int, default=30)
    p.add_argument("--no-limiter", action="store_true")
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main(p.parse_args()))
