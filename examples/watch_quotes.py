"""Print live top-of-book for a few symbols.

    python examples/watch_quotes.py                 # Binance, needs internet
    python examples/watch_quotes.py --sim           # offline random walk
    python examples/watch_quotes.py BTCUSDT SOLUSDT --seconds 30
"""
import argparse
import asyncio
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from market_data import BinanceBookTicker, MarketDataFeed, RandomWalkSource  # noqa: E402


async def main(args):
    if args.sim:
        source = RandomWalkSource({s: 100.0 * (i + 1) for i, s in enumerate(args.symbols)},
                                  interval=0.2, disconnect_every=40)
    else:
        source = BinanceBookTicker()

    feed = MarketDataFeed(source, args.symbols, stale_after=5)
    sub = feed.subscribe()
    deadline = time.monotonic() + args.seconds
    async with feed:
        while time.monotonic() < deadline:
            try:
                quote = await asyncio.wait_for(sub.get(), timeout=1)
            except asyncio.TimeoutError:
                continue
            print(f"{quote.symbol:<10} {quote.bid:>12.2f} / {quote.ask:<12.2f} "
                  f"spread {quote.spread:.2f} ({quote.spread_bps:.4f}bp)")

    print(f"\n{feed.messages} quotes, {feed.reconnects} reconnects, "
          f"{sub.dropped} dropped by slow consumer")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("symbols", nargs="*", default=["BTCUSDT", "ETHUSDT"])
    p.add_argument("--sim", action="store_true", help="use the offline random walk source")
    p.add_argument("--seconds", type=float, default=10)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main(p.parse_args()))
