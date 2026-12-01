# trading-infra

Two small, independent asyncio modules:

- **`market_data`**: keeps a live top-of-book feed running (Binance by default) and hands quotes to whoever needs them.
- **`order_executor`**: sends orders to an exchange without going over its rate limits. It also handles 429s, retries and cancel priority.

Neither module imports the other. You'd normally wire them together in a strategy, but they're kept apart on purpose so each can be tested and swapped out on its own.

Python 3.10+. The only runtime dependency is `websockets`, and you only need it for the real Binance feed.

```
pip install -r requirements.txt
python -m pytest tests

python examples/watch_quotes.py --sim          # offline
python examples/watch_quotes.py BTCUSDT        # live Binance
python examples/order_burst.py --orders 50
python examples/order_burst.py --no-limiter    # see the 429s you'd get otherwise
```

## Layout

```
market_data/
  models.py      Quote
  sources.py     BinanceBookTicker (websocket), RandomWalkSource (offline)
  feed.py        MarketDataFeed, Subscription
order_executor/
  limiter.py     SlidingWindow, RateLimiter
  executor.py    OrderExecutor
  models.py      Order, Ack
  errors.py      exchange error types
  paper.py       PaperExchange - in-memory venue with its own rate limit
examples/
tests/
```

---

## Market data

```python
feed = MarketDataFeed(BinanceBookTicker(), ["BTCUSDT", "ETHUSDT"], stale_after=5)
async with feed:
    q = await feed.wait_for("BTCUSDT", timeout=5)   # first quote
    feed.latest("ETHUSDT")                          # last seen, no await
    feed.is_stale("ETHUSDT")                        # older than stale_after?

    async for quote in feed.subscribe(["BTCUSDT"]):
        ...
```

### Decisions

**Top of book only (`@bookTicker`).** The goal was "live market data", and most consumers (pricing, sanity checks before sending an order, spread monitoring) only need best bid/ask. Keeping a full depth book means snapshot + diff sync and sequence-gap handling, which is a project of its own. The `QuoteSource` protocol is a single async generator, so a depth source can be added later without touching the feed.

**The source doesn't reconnect; the feed does.** A source just yields quotes until its connection breaks. `MarketDataFeed` owns the retry loop: exponential backoff from 0.5s up to 30s with jitter, and the backoff resets as soon as a quote gets through. This also covers Binance's forced disconnect every 24h with no special handling.

**Slow consumers lose old quotes and don't slow the feed down.** Every subscriber gets its own bounded queue (1000 by default). When it's full, the *oldest* quote is dropped and `sub.dropped` goes up. A stale best bid/ask has no value once a newer one exists, and the other choice (backpressure) would let one slow strategy stall the socket for everyone else. If a consumer needs every tick, give it a bigger `maxsize` and watch `dropped`.

**Staleness is checked by the caller.** The feed doesn't throw anything away when quotes get old. `is_stale()` compares local receive time with `stale_after`. The decision about what to do with an old price belongs to the caller ("don't quote", "widen", "cancel everything"), so the feed doesn't make it.

**Bad data is filtered at the edge.** Crossed quotes (bid > ask) and symbols we didn't subscribe to are dropped before they reach `latest()` or any subscriber.

**Timestamps are local receive time.** `bookTicker` has no exchange timestamp. `received_at` is `time.time()` when the message arrived, and that's also what staleness should be measured against.

---

## Order executor

```python
limiter = RateLimiter([
    SlidingWindow(1200, 60, "weight"),
    SlidingWindow(50, 10, "orders"),
])
executor = OrderExecutor(
    client, limiter,
    workers=4,
    place_cost={"weight": 1, "orders": 1},
    cancel_cost={"weight": 1},              # cancels don't count as orders on most venues
    max_queue_delay=2.0,
)
async with executor:
    ack = await executor.submit(Order("BTCUSDT", Side.BUY, 0.01, 60_000))
    await executor.cancel("BTCUSDT", ack.client_order_id)
```

`client` is anything with `place_order(order)` and `cancel_order(symbol, client_order_id)` coroutines that raise the error types in `errors.py`. `PaperExchange` is the reference implementation.

### Decisions

**Sliding window log, not a token bucket.** Exchanges publish limits as "N per window". A token bucket with capacity N and refill N/window can let through close to **2N** in a single window (empty the full bucket, then use everything that refills). That's exactly the burst that gets you a 429 or a temporary IP ban. A sliding log of `(timestamp, cost)` guarantees that no window of that length ever holds more than N, whether the exchange counts with fixed or rolling windows. The cost is memory proportional to the limit (a few thousand entries at most), which doesn't matter here.

**Several windows, all checked before anything is recorded.** Real venues enforce several limits at the same time. A request waits until *every* window has room, and only then gets recorded in all of them. Recording window by window would use up capacity in one window while the request was still blocked by another. Costs can be set per window, so a cancel can count against "weight" and not against "orders".

**Leave some headroom.** We record a request when we send it, but the exchange counts it when it arrives, and network jitter can squeeze requests closer together. Configure about 90% of the published limit. The example uses 9 for a limit of 10.

**FIFO waiting.** `acquire()` waits behind a lock, so requests go out in the order they asked. Without it, a request that just arrived can grab a free slot ahead of one that has been waiting, and under load the waiting one can be starved.

**Cancels go first.** Jobs sit in a priority queue, and cancels outrank new orders. When you're throttled and trying to get out of the market, the cancel shouldn't have to wait behind 40 new orders. One consequence: if you cancel an order that is *still queued*, the cancel can reach the exchange first and come back as "unknown order". Wait for the placement ack before cancelling (see `examples/order_burst.py`).

**Retries use the same client order id.** A timeout after sending means we don't know whether the order went through. Retrying with the same `client_order_id` is safe: the venue either accepts it or recognises the duplicate (`PaperExchange` returns the existing ack). A new id would risk filling twice. Only `TransientError` (timeouts, 5xx) and `RateLimitExceeded` are retried. `OrderRejected` is final.

**A 429 from the exchange pauses everyone.** If the venue rate-limits us anyway (a shared API key, another process, clock drift), the limiter pauses *all* traffic for `Retry-After` seconds, not only the request that failed. Ignoring a 429 on Binance escalates to a 418 IP ban.

**Orders can expire in the queue; cancels can't.** With `max_queue_delay` set, an order that waited too long (mostly on the limiter) fails with `OrderExpired` before it's sent. A limit price worked out from a quote 5 seconds ago probably isn't what you want on the book anymore. Cancels never expire.

**Shutdown.** `stop(drain=True)` (and a clean `async with` exit) sends everything still queued. `stop(drain=False)` fails pending futures with `ExecutorClosed`. Leaving the context manager because of an exception doesn't drain.

---

## Not done / would do next

- Full depth book (snapshot + diff, gap detection) as another `QuoteSource`
- A real exchange client (signed REST) for the executor. Only the paper venue is included
- Reading the venue's used-weight headers (`X-MBX-USED-WEIGHT-1M`) to resync the limiter
- Sharing the limiter across processes (Redis) when several bots use the same key
- Metrics export: the counters exist (`feed.reconnects`, `sub.dropped`, `executor.stats`) but nothing scrapes them
