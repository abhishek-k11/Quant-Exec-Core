import asyncio

import pytest

from conftest import FakeClock
from order_executor import RateLimiter, SlidingWindow


def test_window_allows_up_to_limit_then_waits():
    w = SlidingWindow(3, 1.0)
    for t in (0.0, 0.1, 0.2):
        assert w.wait_time(1, t) == 0
        w.record(1, t)
    assert w.wait_time(1, 0.3) == pytest.approx(0.7)
    assert w.wait_time(1, 1.0) == 0  # first one fell out


def test_window_wait_accounts_for_weights():
    w = SlidingWindow(10, 1.0)
    w.record(4, 0.0)
    w.record(4, 0.5)
    # need 6, have 2 free -> need the first entry (4) to expire
    assert w.wait_time(6, 0.6) == pytest.approx(0.4)
    # need 10 -> both have to go
    assert w.wait_time(10, 0.6) == pytest.approx(0.9)


def test_cost_larger_than_limit_is_an_error():
    with pytest.raises(ValueError):
        SlidingWindow(5, 1).wait_time(6, 0)


def test_never_exceeds_limit_in_any_window():
    clock = FakeClock()
    lim = RateLimiter([SlidingWindow(5, 1.0)], clock=clock, sleep=clock.sleep)
    stamps = []

    async def go():
        for _ in range(40):
            await lim.acquire()
            stamps.append(clock())

    asyncio.run(go())
    for i, t in enumerate(stamps):
        in_window = [s for s in stamps[: i + 1] if s > t - 1.0]
        assert len(in_window) <= 5
    # and it isn't needlessly slow: 40 requests at 5/s ~ 7s
    assert stamps[-1] - stamps[0] == pytest.approx(7.0, abs=0.01)


def test_multiple_windows_and_per_window_costs():
    clock = FakeClock()
    lim = RateLimiter([SlidingWindow(100, 60, "weight"), SlidingWindow(2, 1, "orders")],
                      clock=clock, sleep=clock.sleep)

    async def go():
        t0 = clock()
        await lim.acquire({"weight": 1, "orders": 1})
        await lim.acquire({"weight": 1, "orders": 1})
        # a cancel-ish call that only costs weight shouldn't wait on the order window
        await lim.acquire({"weight": 1})
        assert clock() == t0
        await lim.acquire({"weight": 1, "orders": 1})
        assert clock() - t0 == pytest.approx(1.0)

    asyncio.run(go())


def test_unknown_window_name_rejected():
    lim = RateLimiter([SlidingWindow(1, 1, "a")])
    with pytest.raises(KeyError):
        asyncio.run(lim.acquire({"b": 1}))


def test_pause_blocks_everyone():
    clock = FakeClock()
    lim = RateLimiter([SlidingWindow(100, 1)], clock=clock, sleep=clock.sleep)

    async def go():
        lim.pause(2.5)
        waited = await lim.acquire()
        assert waited == pytest.approx(2.5)

    asyncio.run(go())


def test_try_acquire():
    clock = FakeClock()
    lim = RateLimiter([SlidingWindow(1, 1)], clock=clock)
    assert lim.try_acquire()
    assert not lim.try_acquire()
    clock.now += 1
    assert lim.try_acquire()
