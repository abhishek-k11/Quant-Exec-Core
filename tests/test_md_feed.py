"""End-to-end tests against the real local WebSocket publisher."""
import asyncio
import csv

from market_data import (CandleAggregator, CandleRecorder, CsvCandleWriter, MarketDataFeed,
                         TickPublisher)
from conftest import free_port


async def wait_until(cond, timeout=5.0):
    async def poll():
        while not cond():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(poll(), timeout)


def test_one_upstream_connection_and_filtered_fan_out():
    async def go():
        async with TickPublisher(port=0, ticks_per_sec=300, seed=1) as pub:
            feed = MarketDataFeed(pub.url)
            it = feed.subscribe("it", ["INFY", "TCS"])
            banks = feed.subscribe("banks", ["HDFCBANK"])
            everything = feed.subscribe("all")
            async with feed:
                await wait_until(lambda: feed.stats["ticks"] >= 200)
                assert pub.clients == 1  # three strategies, one socket
            return it, banks, everything, feed

    it, banks, everything, feed = asyncio.run(go())
    seen = lambda sub: {t.instrument for t in drain(sub)}
    assert seen(it) == {"INFY", "TCS"}
    assert seen(banks) == {"HDFCBANK"}
    assert seen(everything) == {"INFY", "TCS", "HDFCBANK", "RELIANCE"}


def drain(sub):
    out = []
    while not sub._queue.empty():
        item = sub._queue.get_nowait()
        if hasattr(item, "instrument"):
            out.append(item)
    return out


def test_bad_messages_are_counted_and_skipped():
    async def go():
        async with TickPublisher(port=0, ticks_per_sec=300, garbage_rate=0.3, seed=2) as pub:
            async with MarketDataFeed(pub.url) as feed:
                await wait_until(lambda: feed.stats["invalid"] >= 5 and feed.stats["ticks"] >= 50)
            return feed

    feed = asyncio.run(go())
    assert feed.stats["messages"] == feed.stats["ticks"] + feed.stats["invalid"]


def test_reconnects_after_server_drops_connection():
    async def go():
        async with TickPublisher(port=0, ticks_per_sec=200, seed=3) as pub:
            async with MarketDataFeed(pub.url, backoff_initial=0.05) as feed:
                await wait_until(lambda: feed.stats["ticks"] > 20)
                await pub.drop_clients()
                await wait_until(lambda: feed.stats["connects"] == 2)
                before = feed.stats["ticks"]
                await wait_until(lambda: feed.stats["ticks"] > before + 20)
            return feed

    feed = asyncio.run(go())
    assert feed.stats["disconnects"] >= 1


def test_waits_for_a_publisher_that_starts_late():
    port = free_port()

    # How long a refused connect takes differs by OS (instant on Linux, ~2s on
    # Windows), so this checks the outcome, not how many attempts were made.
    async def go():
        feed = MarketDataFeed(f"ws://127.0.0.1:{port}", backoff_initial=0.05, backoff_max=0.2)
        async with feed:
            await asyncio.sleep(0.3)  # nothing listening yet
            assert feed.stats["ticks"] == 0 and not feed.connected.is_set()
            async with TickPublisher(port=port, ticks_per_sec=200, seed=4):
                await wait_until(lambda: feed.stats["ticks"] > 10, timeout=15)
        return feed

    feed = asyncio.run(go())
    assert feed.stats["connects"] == 1


def test_slow_strategy_does_not_affect_candles():
    async def go():
        async with TickPublisher(port=0, ticks_per_sec=500, seed=5) as pub:
            feed = MarketDataFeed(pub.url)
            handled = []
            feed.add_handler(handled.append)
            slow = feed.subscribe("slow", maxsize=10)  # never read
            async with feed:
                await wait_until(lambda: feed.stats["ticks"] >= 100)
            return feed, handled, slow

    feed, handled, slow = asyncio.run(go())
    assert len(handled) == feed.stats["ticks"]   # inline handler saw every tick
    assert slow.dropped >= feed.stats["ticks"] - 10


def test_full_pipeline_writes_candles_and_shuts_down_cleanly(tmp_path):
    path = tmp_path / "candles.csv"

    async def go():
        async with TickPublisher(port=0, ticks_per_sec=200, duplicate_rate=0.1,
                                 out_of_order_rate=0.1, seed=6) as pub:
            feed = MarketDataFeed(pub.url)
            rec = CandleRecorder(CandleAggregator(interval=1, grace=0.2), CsvCandleWriter(path))
            feed.add_handler(rec.on_tick)
            await rec.start(every=0.1)
            async with feed:
                await asyncio.sleep(2.5)
            await rec.stop()
            return rec

    rec = asyncio.run(go())
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    complete = [r for r in rows if r["complete"] == "1"]
    partial = [r for r in rows if r["complete"] == "0"]
    assert len(complete) >= 4 and partial                 # several closed seconds + leftovers
    # every accepted tick ends up in exactly one row, complete or partial
    assert sum(int(r["trades"]) for r in rows) == rec.aggregator.stats["accepted"]
    assert rec.aggregator.stats["duplicates"] > 0
    assert rec.writer._file is None  # file closed
    for r in rows:
        assert float(r["low"]) <= float(r["open"]) <= float(r["high"])
        assert float(r["low"]) <= float(r["close"]) <= float(r["high"])

