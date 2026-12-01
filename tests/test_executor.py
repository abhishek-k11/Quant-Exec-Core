import asyncio

import pytest

from order_executor import (OrderExecutor, OrderExpired, OrderRejected, Order,
                            PaperExchange, RateLimiter, RateLimitExceeded,
                            RetriesExhausted, Side, SlidingWindow, TransientError,
                            ExecutorClosed)


def order(sym="BTCUSDT", px=100.0):
    return Order(sym, Side.BUY, 1, px)


def make(limit=5, window=0.2, exch_limit=None, **kw):
    ex = PaperExchange(limit=exch_limit or limit, window=window)
    lim = RateLimiter([SlidingWindow(limit, window)])
    kw.setdefault("retry_delay", 0.001)
    return ex, OrderExecutor(ex, lim, **kw)


def test_burst_is_spread_out_and_exchange_never_429s():
    ex, exe = make(limit=5, window=0.2, workers=4)

    async def go():
        async with exe:
            acks = await asyncio.gather(*(exe.submit(order()) for _ in range(23)))
        return acks

    acks = asyncio.run(go())
    assert len({a.exchange_order_id for a in acks}) == 23
    assert exe.stats["rate_limited"] == 0
    times = [t for _, _, t in ex.calls]
    assert times[-1] - times[0] >= 0.8  # 23 at 5 per 0.2s needs at least 4 full windows


def test_cancels_jump_the_queue():
    ex, exe = make(limit=1, window=0.05, workers=1)

    async def go():
        placed = [exe.submit(order()) for _ in range(5)]
        cancel = exe.cancel("BTCUSDT", "whatever")
        await exe.start()
        await asyncio.gather(*placed, cancel, return_exceptions=True)
        await exe.stop()

    asyncio.run(go())
    assert ex.calls[0][0] == "cancel"


def test_rejection_is_not_retried():
    ex, exe = make()

    async def go():
        async with exe:
            with pytest.raises(OrderRejected):
                await exe.submit(order("HALTED"))

    asyncio.run(go())
    assert len(ex.calls) == 1


def test_transient_error_retried_with_same_client_id():
    ex, exe = make()
    ex.fail_next(TransientError("timeout"), TransientError("502"))
    o = order()

    async def go():
        async with exe:
            return await exe.submit(o)

    ack = asyncio.run(go())
    assert ack.attempts == 3
    assert {cid for _, cid, _ in ex.calls} == {o.client_order_id}
    assert len(ex.orders) == 1


def test_gives_up_after_max_retries():
    ex, exe = make(max_retries=2)
    ex.fail_next(*[TransientError("down")] * 5)

    async def go():
        async with exe:
            with pytest.raises(RetriesExhausted):
                await exe.submit(order())

    asyncio.run(go())
    assert len(ex.calls) == 3


def test_exchange_429_pauses_the_limiter():
    # our limiter thinks 10/s is fine, the exchange only allows 3/s
    ex = PaperExchange(limit=3, window=0.3)
    lim = RateLimiter([SlidingWindow(10, 0.3)])
    exe = OrderExecutor(ex, lim, workers=1, max_retries=5)

    async def go():
        async with exe:
            return await asyncio.gather(*(exe.submit(order()) for _ in range(6)))

    acks = asyncio.run(go())
    assert len(acks) == 6
    assert exe.stats["rate_limited"] >= 1


def test_stale_orders_expire_in_queue():
    ex, exe = make(limit=1, window=0.1, workers=1, max_queue_delay=0.15)

    async def go():
        async with exe:
            return await asyncio.gather(*(exe.submit(order()) for _ in range(5)),
                                        return_exceptions=True)

    results = asyncio.run(go())
    assert any(isinstance(r, OrderExpired) for r in results)
    assert not isinstance(results[0], Exception)


def test_stop_without_drain_fails_pending():
    ex, exe = make(limit=1, window=1.0, workers=1)

    async def go():
        await exe.start()
        futs = [exe.submit(order()) for _ in range(3)]
        await asyncio.sleep(0.05)
        await exe.stop(drain=False)
        with pytest.raises(ExecutorClosed):
            exe.submit(order())
        return await asyncio.gather(*futs, return_exceptions=True)

    results = asyncio.run(go())
    assert not isinstance(results[0], Exception)
    assert all(isinstance(r, ExecutorClosed) for r in results[1:])


def test_order_validation():
    with pytest.raises(ValueError):
        Order("X", Side.SELL, 0, 10)
    with pytest.raises(ValueError):
        Order("X", Side.SELL, 1)  # limit with no price
