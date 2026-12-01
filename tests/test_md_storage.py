import csv
from datetime import datetime, timedelta, timezone

import pytest

from market_data import Candle, CandleAggregator, CandleRecorder, CsvCandleWriter, Tick
from market_data.storage import FIELDS
from conftest import FakeClock

T0 = datetime(2026, 11, 17, 9, 15, tzinfo=timezone.utc)


def candle(sym="INFY", minute=0, complete=True):
    return Candle(sym, T0 + timedelta(minutes=minute), 60, 100, 110, 90, 105.5, 42, 7, complete)


def rows(path):
    with open(path, newline="") as f:
        return list(csv.reader(f))


def test_header_written_once_and_rows_appended(tmp_path):
    path = tmp_path / "out" / "candles.csv"
    with CsvCandleWriter(path) as w:
        w.write([candle(minute=0)])
    with CsvCandleWriter(path) as w:  # reopen = append, no second header
        w.write([candle(minute=1, complete=False)])
    r = rows(path)
    assert r[0] == FIELDS
    assert r[1] == ["INFY", "2026-11-17T09:15:00.000Z", "2026-11-17T09:16:00.000Z",
                    "100.00", "110.00", "90.00", "105.50", "42", "7", "1"]
    assert r[2][1] == "2026-11-17T09:16:00.000Z" and r[2][-1] == "0"
    assert len(r) == 3


def test_refuses_file_with_other_schema(tmp_path):
    path = tmp_path / "candles.csv"
    path.write_text("a,b,c\n1,2,3\n")
    with pytest.raises(ValueError):
        CsvCandleWriter(path).open()


def test_rows_are_on_disk_before_close(tmp_path):
    path = tmp_path / "candles.csv"
    w = CsvCandleWriter(path).open()
    w.write([candle()])
    assert len(rows(path)) == 2  # flushed immediately
    w.close()


def test_recorder_closes_candle_when_feed_goes_quiet(tmp_path):
    clock = FakeClock()
    rec = CandleRecorder(CandleAggregator(grace=2), CsvCandleWriter(tmp_path / "c.csv"), clock=clock)
    rec.writer.open()
    rec.on_tick(Tick("INFY", T0 + timedelta(seconds=50), 100, 1))
    clock.now += 5          # no more ticks: estimated exchange time 09:15:55
    rec.check_idle()
    assert rec.writer.rows == 0
    clock.now += 10         # estimated 09:16:05, past end + grace
    rec.check_idle()
    assert rec.writer.rows == 1
    rec.writer.close()
