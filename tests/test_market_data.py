import asyncio
import json

import pytest

from market_data import BinanceBookTicker, MarketDataFeed, Quote, RandomWalkSource


def q(sym, bid, ask, t=0.0):
    return Quote(sym, bid, 1, ask, 1, t)


class ScriptedSource:
    """Plays back a list of 'connections'. Each one is a list of quotes, and
    an Exception at the end means the connection dies with that error."""

    def __init__(self, sessions):
        self.sessions = list(sessions)
        self.opened = 0

    async def stream(self, symbols):
        self.opened += 1
        if not self.sessions:
            await asyncio.Event().wait()  # hang forever like an idle socket
        for item in self.sessions.pop(0):
            if isinstance(item, Exception):
                raise item
            yield item
            await asyncio.sleep(0)


def test_parse_binance_combined_stream_message():
    raw = json.dumps({"stream": "btcusdt@bookTicker",
                      "data": {"u": 1, "s": "BTCUSDT", "b": "64000.10", "B": "1.5",
                               "a": "64000.20", "A": "0.3"}})
    quote = BinanceBookTicker.parse(raw, now=5.0)
    assert quote == Quote("BTCUSDT", 64000.10, 1.5, 64000.20, 0.3, 5.0)
    assert quote.spread == pytest.approx(0.1)


def test_parse_ignores_non_quote_messages():
    assert BinanceBookTicker.parse('{"result": null, "id": 1}') is None


def test_latest_and_subscription():
    src = ScriptedSource([[q("BTCUSDT", 1, 2), q("ETHUSDT", 3, 4), q("BTCUSDT", 5, 6)]])

    async def go():
        feed = MarketDataFeed(src, ["btcusdt", "ethusdt"])
        sub = feed.subscribe(["BTCUSDT"])
        async with feed:
            first = await sub.get()
            second = await sub.get()
            await asyncio.sleep(0.01)
            return feed, first, second

    feed, first, second = asyncio.run(go())
    assert (first.bid, second.bid) == (1, 5)
    assert feed.latest("BTCUSDT").ask == 6
    assert feed.latest("ethusdt").bid == 3


def test_reconnects_after_failure():
    src = ScriptedSource([[q("BTCUSDT", 1, 2), ConnectionError("boom")],
                          [q("BTCUSDT", 3, 4)]])

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"], backoff_initial=0.01)
        sub = feed.subscribe()
        async with feed:
            await sub.get()
            after = await asyncio.wait_for(sub.get(), 1)
        return feed, after

    feed, after = asyncio.run(go())
    assert after.bid == 3
    assert feed.reconnects == 1
    assert isinstance(feed.last_error, ConnectionError)


def test_slow_subscriber_drops_oldest():
    src = ScriptedSource([[q("BTCUSDT", i, i + 1) for i in range(10)]])

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"])
        sub = feed.subscribe(maxsize=3)
        async with feed:
            await asyncio.sleep(0.05)
            got = [(await sub.get()).bid for _ in range(3)]
        return sub, got

    sub, got = asyncio.run(go())
    assert got == [7, 8, 9]
    assert sub.dropped == 7


def test_crossed_and_unknown_symbols_ignored():
    src = ScriptedSource([[q("BTCUSDT", 10, 9), q("DOGEUSDT", 1, 2), q("BTCUSDT", 9, 10)]])

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"])
        async with feed:
            await asyncio.sleep(0.02)
        return feed

    feed = asyncio.run(go())
    assert feed.messages == 1
    assert feed.latest("DOGEUSDT") is None


def test_staleness():
    now = [100.0]
    src = ScriptedSource([[q("BTCUSDT", 1, 2, t=100.0)]])

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"], stale_after=5, clock=lambda: now[0])
        assert feed.is_stale("BTCUSDT")  # nothing yet
        async with feed:
            await feed.wait_for("BTCUSDT", timeout=1)
            assert not feed.is_stale("BTCUSDT")
            now[0] = 106
            assert feed.is_stale("BTCUSDT")

    asyncio.run(go())


def test_iterating_subscription_ends_on_stop():
    src = RandomWalkSource({"BTCUSDT": 60000}, interval=0.001, seed=1)

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"])
        sub = feed.subscribe()
        await feed.start()
        n = 0
        async for _ in sub:
            n += 1
            if n == 5:
                await feed.stop()
        return n

    assert asyncio.run(go()) >= 5


def test_random_walk_disconnects_get_survived():
    src = RandomWalkSource({"BTCUSDT": 60000}, interval=0.001, disconnect_every=3, seed=2)

    async def go():
        feed = MarketDataFeed(src, ["BTCUSDT"], backoff_initial=0.001)
        sub = feed.subscribe()
        async with feed:
            for _ in range(10):
                await asyncio.wait_for(sub.get(), 1)
        return src

    assert asyncio.run(go()).connections >= 4
