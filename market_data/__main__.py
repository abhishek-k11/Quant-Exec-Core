"""Run the whole market data module.

    python -m market_data                         # starts its own local publisher
    python -m market_data --minutes 3
    python -m market_data --url ws://127.0.0.1:8765   # use a publisher you started yourself
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import time

from .candles import CandleAggregator
from .feed import MarketDataFeed
from .publisher import TickPublisher
from .recorder import CandleRecorder
from .storage import CsvCandleWriter
from .strategies import CandlePrinter, MovingAverageCross


async def run(args) -> None:
    publisher = None
    url = args.url
    if url is None:
        publisher = TickPublisher(port=0, ticks_per_sec=args.rate, duplicate_rate=0.02,
                                  out_of_order_rate=0.02, garbage_rate=0.005)
        await publisher.start()
        url = publisher.url

    feed = MarketDataFeed(url)
    recorder = CandleRecorder(CandleAggregator(interval=args.interval, grace=args.grace),
                              CsvCandleWriter(args.csv))
    recorder.listeners.append(CandlePrinter())
    feed.add_handler(recorder.on_tick)

    it_desk = MovingAverageCross("it-desk")
    all_desk = MovingAverageCross("all-desk", fast=10, slow=40)
    tasks = [
        asyncio.create_task(it_desk.run(feed.subscribe("it-desk", ["INFY", "TCS"]))),
        asyncio.create_task(all_desk.run(feed.subscribe("all-desk"))),
    ]

    started = time.monotonic()
    await recorder.start()
    await feed.start()
    try:
        await asyncio.sleep(args.minutes * 60)
    finally:
        await feed.stop()          # closes subscriptions -> strategies finish
        await asyncio.gather(*tasks, return_exceptions=True)
        await recorder.stop()      # writes unfinished candles, closes the file
        if publisher:
            await publisher.stop()

        agg = recorder.aggregator.stats
        print()
        print(f"ran {time.monotonic() - started:.0f}s on {url}")
        print(f"messages {feed.stats['messages']}  valid ticks {feed.stats['ticks']}  "
              f"invalid {feed.stats['invalid']}  duplicates {agg['duplicates']}  late {agg['late']}")
        print(f"candles written {recorder.writer.rows} -> {args.csv}")
        print(f"signals: it-desk {len(it_desk.signals)}, all-desk {len(all_desk.signals)}")


def main() -> None:
    p = argparse.ArgumentParser(prog="python -m market_data")
    p.add_argument("--url", help="connect to an existing publisher instead of starting one")
    p.add_argument("--minutes", type=float, default=2.0)
    p.add_argument("--rate", type=float, default=20.0, help="ticks/sec for the built-in publisher")
    p.add_argument("--csv", default="output/candles.csv")
    p.add_argument("--interval", type=int, default=60, help="candle size in seconds")
    p.add_argument("--grace", type=float, default=2.0, help="seconds to wait for late ticks")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
                        datefmt="%H:%M:%S")
    logging.getLogger("websockets").setLevel(logging.WARNING)
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()
