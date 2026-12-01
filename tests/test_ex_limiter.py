import asyncio

import pytest

from conftest import FakeClock
from order_executor import RollingWindowLimiter
from order_executor.verify import max_in_window


def test_max_in_window_helper():
    assert max_in_window([]) == 0
    assert max_in_window([0, 0.5, 0.999]) == 3
    assert max_in_window([0, 0.5, 1.0]) == 2      # window is [t, t+1)
    assert max_in_window([3, 1, 2, 1.5]) == 2     # order doesn't matter


def test_first_ten_go_immediately_eleventh_waits_a_full_second():
    clock = FakeClock()
    lim = RollingWindowLimiter(10, 1.0, margin=0, clock=clock, sleep=clock.sleep)

    async def go():
        return [await lim.acquire() for _ in range(11)]

    stamps = asyncio.run(go())
    assert stamps[:10] == [1000.0] * 10
    assert stamps[10] == pytest.approx(1001.0)


def test_steady_load_never_exceeds_limit():
    clock = FakeClock()
    lim = RollingWindowLimiter(10, 1.0, margin=0, clock=clock, sleep=clock.sleep)

    async def go():
        return [await lim.acquire() for _ in range(95)]

    stamps = asyncio.run(go())
    assert max_in_window(stamps) == 10
    assert stamps[-1] - stamps[0] == pytest.approx(9.0)  # 95 actions -> 10 windows, no slack


def test_many_concurrent_callers_cannot_slip_through():
    clock = FakeClock()
    lim = RollingWindowLimiter(10, 1.0, margin=0, clock=clock, sleep=clock.sleep)

    async def go():
        return await asyncio.gather(*(lim.acquire() for _ in range(57)))

    stamps = asyncio.run(go())
    assert max_in_window(stamps) == 10


def test_margin_adds_headroom():
    clock = FakeClock()
    lim = RollingWindowLimiter(2, 1.0, margin=0.01, clock=clock, sleep=clock.sleep)

    async def go():
        return [await lim.acquire() for _ in range(3)]

    assert asyncio.run(go())[2] == pytest.approx(1001.01)


def test_rejects_nonsense_config():
    with pytest.raises(ValueError):
        RollingWindowLimiter(0)
    with pytest.raises(ValueError):
        RollingWindowLimiter(10, margin=-1)
