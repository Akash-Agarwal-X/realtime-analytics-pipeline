import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "generator"), str(ROOT / "airflow" / "dags")]

from backfill_sql import clamp_end, late_events_sql, recompute_sql  # noqa: E402
from events import REGIONS, SERVICES, fmt_time, make_event  # noqa: E402

NOW = datetime(2026, 12, 17, 12, 0, 0, tzinfo=timezone.utc)


def parse(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)


def test_event_shape_and_json():
    event = make_event(random.Random(1), NOW)
    assert set(event) == {
        "event_id", "service", "region", "endpoint", "status_code", "latency_ms", "bytes_sent", "event_time",
    }
    assert event["service"] in SERVICES and event["region"] in REGIONS
    assert event["endpoint"] in SERVICES[event["service"]]
    assert event["latency_ms"] > 0
    json.dumps(event)


def test_time_format_has_milliseconds():
    ts = datetime(2026, 12, 17, 9, 5, 7, 123456, tzinfo=timezone.utc)
    assert fmt_time(ts) == "2026-12-17 09:05:07.123"


def test_late_fraction_is_respected_and_late_events_are_1_to_10_minutes_old():
    rng = random.Random(42)
    events = [make_event(rng, NOW, late_fraction=0.1) for _ in range(5000)]
    ages = [(NOW - parse(e["event_time"])).total_seconds() for e in events]
    late = [a for a in ages if a > 0]
    assert 0.08 < len(late) / len(events) < 0.12
    assert all(60 <= a <= 600 for a in late)


def test_no_late_events_when_fraction_is_zero():
    rng = random.Random(7)
    assert all(make_event(rng, NOW, 0.0)["event_time"] == fmt_time(NOW) for _ in range(500))


def test_same_seed_gives_same_events():
    a = [make_event(random.Random(3), NOW) for _ in range(3)]
    b = [make_event(random.Random(3), NOW) for _ in range(3)]
    assert a == b


def test_errors_are_rarer_than_successes():
    rng = random.Random(5)
    codes = [make_event(rng, NOW)["status_code"] for _ in range(10000)]
    assert 0.005 < sum(c >= 500 for c in codes) / len(codes) < 0.05


def test_recompute_sql_bounds_and_versioning():
    sql = recompute_sql(NOW - timedelta(hours=2), NOW)
    assert "toDateTime64('2026-12-17 10:00:00', 3, 'UTC')" in sql
    assert "toDateTime64('2026-12-17 12:00:00', 3, 'UTC')" in sql
    assert "'backfill'" in sql and "toUnixTimestamp64Milli" in sql
    assert "GROUP BY window_start, service, region" in sql


def test_recompute_sql_rejects_empty_window():
    with pytest.raises(ValueError):
        recompute_sql(NOW, NOW)


def test_late_events_sql_uses_watermark_delay():
    assert "> 30" in late_events_sql(NOW - timedelta(hours=1), NOW)


def test_clamp_end_never_reaches_an_open_minute():
    now = datetime(2026, 12, 17, 12, 30, 45)
    assert clamp_end(datetime(2026, 12, 17, 13, 0), now) == datetime(2026, 12, 17, 12, 28)
    assert clamp_end(datetime(2026, 12, 17, 12, 0), now) == datetime(2026, 12, 17, 12, 0)
