import asyncio
import csv
import random
import threading
import time

import pytest

from conftest import FakeClock
from order_executor import (ActionType, ExecutorClosed, OrderExecutor, RollingWindowLimiter,
                            Side, SimulatedExchange)
from order_executor.verify import max_in_window, read_times


def make(tmp_path, clock=None, latency=0.0):
    if clock is None:
        exchange = SimulatedExchange(tmp_path / "dispatched.csv", latency=latency).open()
        return exchange, OrderExecutor(exchange)
    exchange = SimulatedExchange(tmp_path / "dispatched.csv", clock=clock).open()
    limiter = RollingWindowLimiter(10, 1.0, margin=0, clock=clock, sleep=clock.sleep)
    return exchange, OrderExecutor(exchange, limiter, clock=clock)


def kinds(exchange):
    return [a.type for _, a in exchange.received]


def test_brief_example_4_place_3_modify_3_cancel_share_one_limit(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        async with ex:
            futs = [ex.place(f"N{i}", "INFY", Side.BUY, 10, 100.0) for i in range(4)]
            futs += [ex.modify(f"OLD{i}", price=101.0) for i in range(3)]   # orders already live
            futs += [ex.cancel(f"OLD{i + 3}") for i in range(3)]
            futs.append(ex.place("N_ELEVENTH", "INFY", Side.BUY, 10, 100.0))
            return await asyncio.gather(*futs)

    results = asyncio.run(go())
    times = [t for t, _ in exchange.received]
    assert len(times) == 11 and all(r.status == "SENT" for r in results)
    assert times[:10] == [1000.0] * 10
    assert times[10] >= 1001.0                     # 11th waited for the next rolling second
    assert exchange.received[10][1].order_id == "N_ELEVENTH"
    exchange.close()


def test_many_producers_mixed_actions_never_exceed_limit(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)
    rng = random.Random(7)

    async def producer(p):
        futs = []
        for i in range(12):
            oid = f"P{p}-{i}"
            futs.append(ex.place(oid, "TCS", Side.SELL, 5, 3400.0))
            await asyncio.sleep(0)  # let other producers interleave
        await clock.sleep(rng.uniform(0, 2))
        for i in range(12):
            r = rng.random()
            if r < 0.4:
                futs.append(ex.modify(f"P{p}-{i}", qty=7))
            elif r < 0.7:
                futs.append(ex.cancel(f"P{p}-{i}"))
        return await asyncio.gather(*futs)

    async def go():
        async with ex:
            return await asyncio.gather(*(producer(p) for p in range(6)))

    asyncio.run(go())
    times = [t for t, _ in exchange.received]
    assert max_in_window(times) <= 10
    assert set(kinds(exchange)) == {ActionType.PLACE, ActionType.MODIFY, ActionType.CANCEL}
    exchange.close()
    assert read_times(tmp_path / "dispatched.csv") == pytest.approx(times)  # CSV matches


def test_cancels_go_before_queued_new_orders(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        await ex.start()
        futs = [ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(15)]
        futs.append(ex.cancel("LIVE-1"))  # queued after 15 places, sent first
        await asyncio.gather(*futs)
        await ex.stop()

    asyncio.run(go())
    assert kinds(exchange)[0] is ActionType.CANCEL
    exchange.close()


def test_cancel_of_queued_order_costs_no_exchange_action(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        async with ex:
            futs = [ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(12)]
            cancel = ex.cancel("N11")  # N11 is still waiting for a slot
            return await asyncio.gather(*futs), await cancel

    places, cancel = asyncio.run(go())
    assert places[11].status == "CANCELLED_LOCALLY" and cancel.status == "CANCELLED_LOCALLY"
    assert len(exchange.received) == 11
    assert "N11" not in {a.order_id for _, a in exchange.received}
    exchange.close()


def test_modify_of_queued_order_is_folded_in(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        async with ex:
            futs = [ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(12)]
            mod = ex.modify("N11", qty=9, price=99.5)
            return await asyncio.gather(*futs, mod)

    *_, mod = asyncio.run(go())
    assert mod.status == "MERGED"
    last = exchange.received[-1][1]
    assert (last.order_id, last.type, last.qty, last.price) == ("N11", ActionType.PLACE, 9, 99.5)
    assert len(exchange.received) == 12
    exchange.close()


def test_cancel_drops_queued_modifies_of_same_order(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        async with ex:
            fill = [ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(10)]
            m1 = ex.modify("LIVE", price=1.0)
            m2 = ex.modify("LIVE", price=2.0)
            c = ex.cancel("LIVE")
            return await asyncio.gather(*fill, m1, m2, c)

    *_, m1, m2, c = asyncio.run(go())
    assert (m1.status, m2.status, c.status) == ("SUPERSEDED", "SUPERSEDED", "SENT")
    assert ActionType.MODIFY not in kinds(exchange)
    exchange.close()


def test_producers_on_other_threads(tmp_path):
    exchange, ex = make(tmp_path)
    results = []

    def worker(n):
        futs = [ex.place_threadsafe(f"T{n}-{i}", "INFY", Side.BUY, 1, 100.0) for i in range(8)]
        results.extend(f.result(timeout=10) for f in futs)

    async def go():
        async with ex:
            threads = [threading.Thread(target=worker, args=(n,)) for n in range(4)]
            for t in threads:
                t.start()
            await asyncio.to_thread(lambda: [t.join() for t in threads])

    asyncio.run(go())
    exchange.close()
    times = read_times(tmp_path / "dispatched.csv")
    assert len(results) == 32 and all(r.status == "SENT" for r in results)
    assert len(times) == 32 and max_in_window(times) <= 10


def test_slow_exchange_does_not_slow_dispatch(tmp_path):
    exchange, ex = make(tmp_path, latency=0.5)

    async def go():
        t0 = time.monotonic()
        async with ex:
            await asyncio.gather(*(ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(20)))
        return time.monotonic() - t0

    took = asyncio.run(go())
    exchange.close()
    # 2 windows of 10 + one 0.5s reply = ~1.5s. Waiting for each reply would take 10s.
    assert took < 2.5
    assert max_in_window(read_times(tmp_path / "dispatched.csv")) <= 10


def test_stop_without_drain_fails_queued_and_rejects_new(tmp_path):
    exchange, ex = make(tmp_path)

    async def go():
        await ex.start()
        futs = [ex.place(f"N{i}", "INFY", Side.BUY, 1, 100.0) for i in range(15)]
        await asyncio.sleep(0.2)  # first 10 go out, 5 wait for the next second
        await ex.stop(drain=False)
        with pytest.raises(ExecutorClosed):
            ex.cancel("N1")
        return await asyncio.gather(*futs, return_exceptions=True)

    results = asyncio.run(go())
    sent = [r for r in results if not isinstance(r, Exception)]
    failed = [r for r in results if isinstance(r, ExecutorClosed)]
    assert (len(sent), len(failed)) == (10, 5)
    assert len(exchange.received) == len(sent)
    exchange.close()


def test_dispatch_log_schema(tmp_path):
    clock = FakeClock()
    exchange, ex = make(tmp_path, clock)

    async def go():
        async with ex:
            await ex.place("A1", "INFY", Side.BUY, 5, 1520.5)
            await ex.modify("A1", price=1521.0)
            await ex.cancel("A1")

    asyncio.run(go())
    exchange.close()
    with open(tmp_path / "dispatched.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    assert [r["action"] for r in rows] == ["PLACE", "MODIFY", "CANCEL"]
    assert rows[0]["price"] == "1520.5" and rows[1]["price"] == "1521.0"
    assert [r["seq"] for r in rows] == ["1", "2", "3"]


def test_input_validation(tmp_path):
    exchange, ex = make(tmp_path)

    async def go():
        async with ex:
            with pytest.raises(ValueError):
                ex.place("X", "INFY", Side.BUY, 0, 100.0)
            with pytest.raises(ValueError):
                ex.modify("X")

    asyncio.run(go())
    exchange.close()
