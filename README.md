# Quant-Exec-Core

Two independent Python modules for the IX7 Quant Systems Engineering assessment:

1. **`market_data`**: consumes live ticks over WebSocket from a local publisher, fans them out to several strategies, builds 1-minute OHLC candles on exchange time and writes finished candles to CSV.
2. **`order_executor`**: a trade order executor that never sends more than **10 order actions (place + modify + cancel combined) in any rolling second**, even with many producers sending at once. A simulated exchange logs every dispatched request to CSV so the limit can be checked afterwards.

The modules don't import each other. Each has its own entry point and its own tests.

---

## Requirements and setup

- Python **3.11 or newer** (tested on 3.13 Linux and 3.15 Windows)
- One runtime dependency: `websockets` (pinned in `requirements.txt`). `pytest` is only needed for the tests.
- No database, no API keys, no internet. Everything runs on `127.0.0.1`.

```bash
python -m venv .venv
# Windows:      .venv\Scripts\activate
# Linux/macOS:  source .venv/bin/activate
pip install -r requirements.txt
```

## Running

**Market data module.** It starts its own local publisher by default:

```bash
python -m market_data                     # runs 2 minutes, writes output/candles.csv
python -m market_data --minutes 5
python -m market_data --interval 5        # 5-second candles, quicker to watch
```

To run the publisher as a separate process (closer to a real feed):

```bash
python -m market_data.publisher --port 8765          # terminal 1
python -m market_data --url ws://127.0.0.1:8765      # terminal 2
```

Stopping the publisher while the client runs shows the reconnect logic. Ctrl+C stops either one cleanly: open candles are written with `complete=0` and the file is closed.

**Order executor:**

```bash
python -m order_executor                                   # 5 producers, writes output/dispatched_actions.csv
python -m order_executor --producers 10 --orders 10 --latency 0.3
python -m order_executor.verify output/dispatched_actions.csv   # independent check of the log
```

## Tests

```bash
python -m pytest
```

59 tests, about 10 seconds. They cover tick validation, candle rules (boundaries, duplicates, out-of-order, late ticks), CSV schema and flushing, the real WebSocket path (fan-out, bad messages, reconnects, a publisher that starts late, slow consumers, full shutdown), the limiter's exact timing, and the executor under concurrent load from asyncio tasks and from OS threads.

Timing-sensitive tests use an injected fake clock, so they check exact timestamps without sleeping. A few integration tests run in real time on purpose.

## Example output

```
$ python -m market_data --minutes 1.1
16:36:02 INFO    candles: HDFCBANK  11:05 UTC  O 1675.20 H 1676.05 L 1671.00 C 1673.05 V 13358
16:36:02 INFO    candles: INFY      11:05 UTC  O 1519.90 H 1524.05 L 1516.65 C 1520.90 V 12138
...
16:36:41 INFO    market_data.recorder: writing 4 unfinished candle(s) with complete=0
ran 66s on ws://127.0.0.1:45301
messages 1325  valid ticks 1321  invalid 4  duplicates 26  late 0
candles written 8 -> output/candles.csv
signals: it-desk 40, all-desk 49
```

`output/candles.csv`:

```
instrument,start,end,open,high,low,close,volume,trades,complete
HDFCBANK,2026-12-01T11:07:00.000Z,2026-12-01T11:08:00.000Z,1673.90,1674.70,1670.50,1670.75,1155,13,0
```

```
$ python -m order_executor --producers 10 --orders 10 --latency 0.3
producers 10, actions requested 165
sent to exchange 88  merged into queued place 27  cancelled before sending 25  modifies dropped by a cancel 0  errors 0
took 8.35s
max actions in any rolling 1s window: 10 (limit 10) OK
```

`output/dispatched_actions.csv`:

```
seq,received_at_utc,received_mono,action,order_id,symbol,side,qty,price
1,2026-12-01T10:58:45.031478+00:00,164.309813,PLACE,C000001,INFY,BUY,85,1505.9
```

---

## Module 1: market data

### Components

| File | Responsibility |
|---|---|
| `publisher.py` | Local WebSocket server. Random-walk trades for 4 NSE names; can inject duplicates, out-of-order ticks and malformed messages. Runnable on its own. |
| `models.py` | `Tick`, `Candle`, and `parse_tick()`, which validates every field and converts timestamps to UTC. |
| `feed.py` | `MarketDataFeed`: one upstream connection, reconnect with backoff, parse once, fan out. `Subscription`: one bounded queue per strategy. |
| `candles.py` | `CandleAggregator`: OHLCV per instrument per interval on exchange time; duplicate and late-tick rules. |
| `recorder.py` | `CandleRecorder`: links the aggregator to the CSV writer; closes candles when the feed is quiet; flushes on shutdown. |
| `storage.py` | `CsvCandleWriter`: fixed schema, header once, flush per batch, fsync on close. |
| `strategies.py` | Sample `MovingAverageCross` strategy and a candle printer. |

### Data flow

```
publisher --ws--> MarketDataFeed --parse once--+--> CandleRecorder (inline) --> candles.csv
                                               +--> it-desk queue  --> strategy task
                                               +--> all-desk queue --> strategy task
```

### Tick handling rules (the open questions in the brief)

| Case | Decision | Why |
|---|---|---|
| Which candle a tick belongs to | Its **exchange** timestamp floored to the minute. `09:15:59.999` is in 09:15; `09:16:00.000` is in 09:16. | The brief requires exchange time; local arrival time drifts with network delay. |
| Open / close | Open = price of the **earliest** timestamp, close = price of the **latest**, whatever the arrival order. Equal timestamps: the later arrival is the close. | A late-arriving early trade is still the first trade of that minute. |
| Duplicates | Same instrument + timestamp + price + quantity as a tick already in that candle -> dropped and counted. | The feed has no trade ID, so this is the closest identity available. Trade-off: two genuinely identical trades in the same millisecond would count once. With a trade ID I'd use that. |
| Out of order, candle still open | Accepted normally. | |
| When a candle closes | When the **watermark** (latest exchange time seen on any instrument) passes candle end + `grace` (2s by default). | Gives stragglers a short window. The watermark is shared, so a quiet instrument's candle still closes on time. |
| Out of order, candle already closed | Dropped and counted as `late`. | The row is already on disk; rewriting CSV history would be worse. |
| Feed goes quiet | A 1s timer advances the watermark with an *estimated* exchange clock: last exchange time + local time since it arrived. | Otherwise the last candle before a pause would wait for the next tick. |
| Shutdown | Open candles are written with `complete=0`, then the file is fsynced and closed. | Nothing is lost, and readers can filter partial bars. |
| Invalid message | Logged at debug level, counted in `invalid`, skipped. The connection stays up. | One bad message shouldn't drop the feed. |

### Other design decisions

- **One upstream connection, parsed once.** Strategies never open their own sockets. Fan-out uses an instrument -> subscribers index, so each tick only touches the strategies that asked for that instrument.
- **Candles are built inline, strategies get queues.** Aggregation is a few comparisons, so it runs in the receive path and always sees every tick. Each strategy has its own bounded queue; a slow strategy loses its *oldest* ticks (counted in `dropped`) instead of stalling the feed or the candles.
- **Reconnect.** Exponential backoff from 0.5s to 10s with jitter, reset after a successful connect. Keepalive pings detect dead connections. Ticks sent while disconnected are lost, because the publisher has no replay.
- **CSV.** One file, fixed header; appending to a file with a different header is refused. Each batch of closed candles is flushed right away, so a crash only loses candles that were still open.

## Module 2: order executor

### Components

| File | Responsibility |
|---|---|
| `limiter.py` | `RollingWindowLimiter`: exact "at most N in any rolling window" limit. |
| `executor.py` | `OrderExecutor`: one queue for place/modify/cancel, a single dispatcher, thread-safe entry points. |
| `exchange.py` | `SimulatedExchange`: accepts everything, logs each request with timestamps to CSV. It does no rate limiting itself, so the log is honest evidence. |
| `verify.py` | Reads a dispatch log and reports the most actions in any rolling second. |
| `__main__.py` | Demo with several producers placing, modifying and cancelling at full speed. |

### How it works

```
producer tasks / threads --> priority queue --> dispatcher --> limiter.acquire() --> exchange.submit()
                                (cancel > modify > place, FIFO within)               reply awaited in its own task
```

1. Producers call `place / modify / cancel` (or the `*_threadsafe` versions from other threads). That only enqueues the action and returns a future. Producers never touch the limiter, so nothing can bypass it.
2. A **single dispatcher** takes the next action, waits for a slot, and sends it **in the same step, with no `await` in between**. The exchange sees the request at the time the slot was taken.
3. The reply is awaited in a separate task, so a slow exchange doesn't delay the next dispatch. With 0.5s replies, 20 actions still finish in about 1.5s instead of 10s.

### Design decisions

- **Sliding window log, not a token bucket or per-second counter.** The limiter keeps the timestamps of the last 10 dispatches (a `deque(maxlen=10)`). The next one is allowed only when the oldest is at least 1s old, so no rolling second can hold 11. A token bucket (capacity 10, refill 10/s) can let about 20 through in one second around a refill, and a fixed per-second counter can let 20 through across a second boundary (10 at 0.99s, 10 at 1.01s). Memory and time per check are O(1).
- **Safety margin (5ms).** The window used is 1.005s. It covers jitter between our timestamp and the exchange's. Throughput cost is 0.5%.
- **Single dispatcher.** Ordering and the limit are easy to reason about: one place takes slots. The limiter also has its own lock, so it stays correct if several dispatchers are ever used.
- **Priority: cancel > modify > place.** Removing risk beats adding it. A cancel queued behind a burst of new orders goes out first.
- **Not wasting slots** (the brief asks for efficient scheduling):
  - Cancelling an order whose PLACE is still queued removes both; nothing reaches the exchange (`CANCELLED_LOCALLY`).
  - Modifying an order whose PLACE is still queued updates the queued PLACE (`MERGED`).
  - A cancel drops any queued MODIFY of the same order (`SUPERSEDED`).
  These also stop a cancel or modify from overtaking its own placement.
- **asyncio, not threads, inside the executor.** The work is waiting on I/O and timers. One event loop needs no locks around the queue and order maps, because asyncio only switches tasks at `await`. Thread producers are still supported through `run_coroutine_threadsafe`.
- **Shutdown.** `stop()` (and a normal `async with` exit) sends everything still queued. `stop(drain=False)`, or an exception inside `async with`, fails queued actions with `ExecutorClosed`, including the one waiting for a slot. New actions after stop are refused.

## Performance considerations

- **Market data:** every message is parsed once, whatever the number of strategies. Fan-out is indexed by instrument. Candle updates are O(1) per tick; closing scans only open candles (at most two per instrument). CSV writes happen about once a minute per instrument, so a synchronous write and flush in the event loop costs microseconds. At very high tick rates, JSON parsing would be the bottleneck: `orjson`, or moving parsing to another process, would be the next step.
- **Executor:** throughput is capped at exactly the limit (10/s) whatever the exchange latency, because replies are awaited concurrently. Limiter checks are O(1). Dropping and merging queued actions means fewer of the 10 slots are spent on actions that would be pointless.
- **Tests** use a fake clock, so the timing logic is checked to the millisecond without slow, flaky sleeps.

## Limitations and next steps

- No replay after a reconnect, so ticks during the gap are lost and candles may be thin. A real feed would need sequence numbers plus a snapshot or replay request.
- The duplicate rule is a heuristic without trade IDs (see above).
- A tick with a timestamp far in the future would push the watermark forward and close candles early. A real system should reject ticks beyond a maximum clock skew.
- The executor handles one account/session limit in one process. Several processes sharing one limit would need a shared limiter, for example SQLite with a lock, or a small dispatcher service.
- The simulated exchange accepts everything. Rejections, partial fills and order state tracking are out of scope.

## Project layout

```
market_data/       publisher.py feed.py candles.py recorder.py storage.py models.py strategies.py __main__.py
order_executor/    limiter.py executor.py exchange.py verify.py models.py __main__.py
tests/             test_md_*.py (market data), test_ex_*.py (executor), conftest.py
requirements.txt   pinned versions
pytest.ini
```
