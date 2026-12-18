"""SQL for recomputing per-minute metrics from raw events (kept free of Airflow imports so it can be tested)."""

from datetime import datetime, timedelta

TIME_FMT = "%Y-%m-%d %H:%M:%S"
# Streaming windows close 30 s after their end (the watermark delay). Never recompute a minute that
# is still open, or a partial count would replace the complete streaming row.
SAFETY = timedelta(minutes=2)


def clamp_end(end: datetime, now: datetime) -> datetime:
    """Limit `end` to whole minutes at least SAFETY in the past."""
    latest = (now - SAFETY).replace(second=0, microsecond=0)
    return min(end, latest)


def recompute_sql(start: datetime, end: datetime) -> str:
    """Recompute every (service, region, minute) in [start, end) from the raw events table.

    Rows get version = current time in ms, so they replace the streaming rows (version 0)
    and any earlier backfill of the same window when ClickHouse merges or a query uses FINAL.
    """
    if end <= start:
        raise ValueError("end must be after start")
    return f"""
INSERT INTO analytics.metrics_1m
SELECT
    toStartOfMinute(event_time)                         AS window_start,
    window_start + INTERVAL 1 MINUTE                    AS window_end,
    service,
    region,
    count()                                             AS requests,
    countIf(status_code >= 500)                         AS errors,
    avg(latency_ms)                                     AS avg_latency_ms,
    max(latency_ms)                                     AS max_latency_ms,
    toUInt64(toUnixTimestamp64Milli(now64(3)))          AS version,
    'backfill'                                          AS source
FROM analytics.events
WHERE event_time >= toDateTime64('{start.strftime(TIME_FMT)}', 3, 'UTC')
  AND event_time <  toDateTime64('{end.strftime(TIME_FMT)}', 3, 'UTC')
GROUP BY window_start, service, region
""".strip()


def late_events_sql(start: datetime, end: datetime) -> str:
    """Count events that arrived more than 30 s after their event time (missed by Flink's watermark)."""
    return f"""
SELECT count()
FROM analytics.events
WHERE event_time >= toDateTime64('{start.strftime(TIME_FMT)}', 3, 'UTC')
  AND event_time <  toDateTime64('{end.strftime(TIME_FMT)}', 3, 'UTC')
  AND dateDiff('second', event_time, ingested_at) > 30
""".strip()
