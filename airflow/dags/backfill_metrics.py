"""Hourly backfill: recompute per-minute metrics so late events are counted.

Flink's 1-minute windows close 30 seconds after the watermark passes, so events delayed longer
are missing from the streaming metrics. Every hour this DAG recomputes the previous two hours
from the raw events table. To reprocess any older range, trigger the DAG with
{"start": "2026-12-17 00:00:00", "end": "2026-12-17 06:00:00"}.
"""

import os
from datetime import datetime, timedelta, timezone

import clickhouse_connect
from airflow.decorators import dag, task

from backfill_sql import TIME_FMT, clamp_end, late_events_sql, recompute_sql


def client():
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"), port=8123, username="app", password="app"
    )


@dag(
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["backfill"],
)
def backfill_metrics():
    @task
    def window(**context) -> dict:
        conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
        if conf.get("start") and conf.get("end"):
            return {"start": conf["start"], "end": conf["end"]}
        end = context["data_interval_end"].replace(minute=0, second=0, microsecond=0)
        start = end - timedelta(hours=2)
        return {"start": start.strftime(TIME_FMT), "end": end.strftime(TIME_FMT)}

    @task
    def recompute(win: dict) -> dict:
        start = datetime.strptime(win["start"], TIME_FMT)
        end = clamp_end(datetime.strptime(win["end"], TIME_FMT), datetime.now(timezone.utc).replace(tzinfo=None))
        if end <= start:
            print("nothing to recompute: the window has not closed yet")
            return {"late_events": 0, **win}
        ch = client()
        late = ch.query(late_events_sql(start, end)).result_rows[0][0]
        ch.command(recompute_sql(start, end))
        print(f"recomputed {win['start']} to {end.strftime(TIME_FMT)}; {late} late events now counted")
        return {"late_events": late, **win}

    recompute(window())


backfill_metrics()
