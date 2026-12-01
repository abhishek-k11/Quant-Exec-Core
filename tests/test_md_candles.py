from datetime import datetime, timedelta, timezone

from market_data import CandleAggregator, Tick

T0 = datetime(2026, 11, 17, 9, 15, tzinfo=timezone.utc)


def tick(sec: float, px: float, qty: int = 1, sym: str = "INFY") -> Tick:
    return Tick(sym, T0 + timedelta(seconds=sec), px, qty)


def feed(agg, *ticks):
    out = []
    for t in ticks:
        out += agg.add(t)
    return out


def test_ohlcv_for_one_minute():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(0.1, 100, 5), tick(10, 105, 2), tick(20, 98, 1), tick(59, 101, 4))
    [c] = feed(agg, tick(61, 200))  # first tick of the next minute closes 09:15
    assert (c.start, c.open, c.high, c.low, c.close, c.volume, c.trades) == (T0, 100, 105, 98, 101, 12, 4)
    assert c.end == T0 + timedelta(minutes=1) and c.complete


def test_interval_boundary():
    agg = CandleAggregator(grace=0)
    first = feed(agg, tick(59.999, 100), tick(60.000, 200))  # 09:16:00.000 closes 09:15
    assert [(c.start, c.close, c.trades) for c in first] == [(T0, 100, 1)]
    [second] = feed(agg, tick(120, 300))
    assert second.start == T0 + timedelta(minutes=1) and second.open == 200


def test_instruments_are_independent():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(1, 100, sym="INFY"), tick(2, 50, sym="TCS"), tick(3, 110, sym="INFY"))
    out = feed(agg, tick(61, 1, sym="INFY"))
    by = {c.instrument: c for c in out}
    assert by["INFY"].high == 110 and by["INFY"].volume == 2
    assert by["TCS"].open == 50 and by["TCS"].volume == 1


def test_quiet_instrument_still_closes():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(1, 50, sym="TCS"))
    out = feed(agg, tick(65, 100, sym="INFY"))  # only INFY keeps trading
    assert [c.instrument for c in out] == ["TCS"]


def test_duplicates_are_dropped():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(1, 100, 5), tick(1, 100, 5), tick(1, 100, 5))
    [c] = feed(agg, tick(61, 1))
    assert c.volume == 5 and c.trades == 1
    assert agg.stats["duplicates"] == 2


def test_same_time_different_trade_is_not_a_duplicate():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(1, 100, 5), tick(1, 100, 6), tick(1, 101, 5))
    [c] = feed(agg, tick(61, 1))
    assert c.trades == 3


def test_out_of_order_inside_open_candle_uses_exchange_time():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(30, 100), tick(50, 104), tick(5, 90), tick(40, 120))  # 5s arrives late
    [c] = feed(agg, tick(61, 1))
    assert c.open == 90      # earliest timestamp, not first arrival
    assert c.close == 104    # latest timestamp, not last arrival
    assert c.high == 120 and c.low == 90


def test_grace_period_accepts_late_ticks_then_closes():
    agg = CandleAggregator(grace=2)
    assert feed(agg, tick(10, 100), tick(61, 200)) == []      # 09:15 still open
    assert feed(agg, tick(59, 95)) == []                      # late, but inside grace
    [c] = feed(agg, tick(62.5, 201))                          # watermark passes 09:16:02
    assert c.low == 95 and c.close == 95


def test_tick_for_closed_candle_is_dropped():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(10, 100), tick(61, 200))
    assert feed(agg, tick(30, 1)) == []
    assert agg.stats["late"] == 1


def test_watermark_never_goes_back():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(61, 1))
    agg.advance_to(T0)
    assert agg.watermark == T0 + timedelta(seconds=61)


def test_flush_all_marks_partial_candles():
    agg = CandleAggregator(grace=0)
    feed(agg, tick(1, 100, sym="INFY"), tick(2, 50, sym="TCS"))
    out = agg.flush_all()
    assert {c.instrument for c in out} == {"INFY", "TCS"}
    assert not any(c.complete for c in out)
    assert agg.open_candles == 0


def test_other_interval_sizes():
    agg = CandleAggregator(interval=5, grace=0)
    out = feed(agg, tick(1, 100), tick(4.9, 101), tick(5.0, 102), tick(10, 1))
    assert [(c.start, c.close) for c in out] == [(T0, 101), (T0 + timedelta(seconds=5), 102)]
