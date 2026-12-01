import json
from datetime import datetime, timezone

import pytest

from market_data import Tick, TickError, parse_tick


def test_parses_the_brief_example():
    raw = '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": 25999.50, "ltq": 25}'
    t = parse_tick(raw)
    assert t == Tick("INFY", datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=timezone.utc), 25999.5, 25)


def test_round_trips_through_json():
    t = parse_tick('{"instrument": "tcs", "timestamp": "2026-11-17T14:45:00.125+05:30", "ltp": 10, "ltq": 3}')
    assert t.instrument == "TCS"
    assert t.ts == datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=timezone.utc)  # IST -> UTC
    assert parse_tick(t.to_json()) == t


BASE = {"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": 100.0, "ltq": 5}


@pytest.mark.parametrize("change", [
    {"instrument": ""},
    {"instrument": 7},
    {"ltp": 0},
    {"ltp": -1},
    {"ltp": "100"},
    {"ltp": True},
    {"ltp": float("inf")},
    {"ltq": 0},
    {"ltq": 2.5},
    {"ltq": "5"},
    {"timestamp": "2026-11-17T09:15:00"},   # no timezone
    {"timestamp": "yesterday"},
    {"timestamp": 1731834900},
])
def test_rejects_bad_fields(change):
    with pytest.raises(TickError):
        parse_tick(json.dumps({**BASE, **change}))


@pytest.mark.parametrize("raw", ["not json", "[1, 2]", "{}", '{"instrument": "INFY"}', b"\xff"])
def test_rejects_bad_messages(raw):
    with pytest.raises(TickError):
        parse_tick(raw)
