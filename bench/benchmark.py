"""Compare the same analytics queries on ClickHouse (columnar) and PostgreSQL (row store).

Loads an identical, seeded data set into both, runs each query several times, and writes the
median timings and on-disk sizes to bench/results.md.

    docker compose --profile bench up -d clickhouse postgres
    pip install -r bench/requirements.txt
    python bench/benchmark.py --rows 5000000
"""

import argparse
import io
import random
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import clickhouse_connect
import psycopg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "generator"))
from events import make_event  # noqa: E402

COLUMNS = ["event_id", "service", "region", "endpoint", "status_code", "latency_ms", "bytes_sent", "event_time"]
END = datetime(2026, 12, 1, tzinfo=timezone.utc)
SPAN = timedelta(days=7)

QUERIES = {
    "Error rate by service, last 24 hours": (
        """SELECT service, countIf(status_code >= 500) / count() AS error_rate
           FROM {t} WHERE event_time >= toDateTime64('{since24}', 3, 'UTC') GROUP BY service ORDER BY service""",
        """SELECT service, avg((status_code >= 500)::int) AS error_rate
           FROM {t} WHERE event_time >= '{since24}' GROUP BY service ORDER BY service""",
    ),
    "p95 latency by region and hour, 7 days": (
        """SELECT region, toStartOfHour(event_time) AS h, quantileExact(0.95)(latency_ms)
           FROM {t} GROUP BY region, h ORDER BY region, h""",
        """SELECT region, date_trunc('hour', event_time) AS h,
                  percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
           FROM {t} GROUP BY region, h ORDER BY region, h""",
    ),
    "Top 10 endpoints by 5xx errors, 7 days": (
        """SELECT service, endpoint, countIf(status_code >= 500) AS errors
           FROM {t} GROUP BY service, endpoint ORDER BY errors DESC LIMIT 10""",
        """SELECT service, endpoint, count(*) FILTER (WHERE status_code >= 500) AS errors
           FROM {t} GROUP BY service, endpoint ORDER BY errors DESC LIMIT 10""",
    ),
    "Requests per minute for one service, 6 hours": (
        """SELECT toStartOfMinute(event_time) AS m, count() FROM {t}
           WHERE service = 'checkout' AND event_time >= toDateTime64('{since6}', 3, 'UTC') GROUP BY m ORDER BY m""",
        """SELECT date_trunc('minute', event_time) AS m, count(*) FROM {t}
           WHERE service = 'checkout' AND event_time >= '{since6}' GROUP BY m ORDER BY m""",
    ),
}


def generate(rows: int, seed: int):
    rng = random.Random(seed)
    step = SPAN / rows
    start = END - SPAN
    for i in range(rows):
        e = make_event(rng, start + step * i, late_fraction=0.0)
        yield [e[c] for c in COLUMNS]


def load_clickhouse(ch, rows: int, seed: int) -> None:
    ch.command("DROP TABLE IF EXISTS analytics.events_bench")
    ch.command("CREATE TABLE analytics.events_bench AS analytics.events")
    ch.command("ALTER TABLE analytics.events_bench REMOVE TTL")
    batch = []
    for r in generate(rows, seed):
        r[7] = datetime.strptime(r[7], "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
        batch.append(r)
        if len(batch) == 200_000:
            ch.insert("analytics.events_bench", batch, column_names=COLUMNS)
            batch = []
    if batch:
        ch.insert("analytics.events_bench", batch, column_names=COLUMNS)
    ch.command("OPTIMIZE TABLE analytics.events_bench FINAL")


def load_postgres(pg, rows: int, seed: int) -> None:
    with pg.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS events_bench")
        cur.execute(
            """CREATE TABLE events_bench (
                 event_id uuid, service text, region text, endpoint text, status_code smallint,
                 latency_ms real, bytes_sent integer, event_time timestamptz)"""
        )
        with cur.copy(f"COPY events_bench ({', '.join(COLUMNS)}) FROM STDIN") as copy:
            buf = io.StringIO()
            for i, r in enumerate(generate(rows, seed), 1):
                buf.write("\t".join(str(v) for v in r) + "+00\n")
                if i % 200_000 == 0:
                    copy.write(buf.getvalue())
                    buf = io.StringIO()
            copy.write(buf.getvalue())
        # The indexes a row-store deployment would typically add for these queries.
        cur.execute("CREATE INDEX ON events_bench (event_time)")
        cur.execute("CREATE INDEX ON events_bench (service, event_time)")
    pg.commit()
    pg.autocommit = True
    pg.execute("VACUUM ANALYZE events_bench")


def timed(fn, runs: int) -> float:
    fn()  # warm-up
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - t0)
    return statistics.median(samples) * 1000


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=5_000_000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--seed", type=int, default=2026)
    args = ap.parse_args()

    ch = clickhouse_connect.get_client(host="localhost", port=8123, username="app", password="app")
    pg = psycopg.connect("postgresql://app:app@localhost:5432/analytics")

    print(f"loading {args.rows:,} rows into each database...")
    load_clickhouse(ch, args.rows, args.seed)
    load_postgres(pg, args.rows, args.seed)

    params = {
        "since24": (END - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S"),
        "since6": (END - timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S"),
    }
    lines = [
        f"# Benchmark results\n",
        f"{args.rows:,} identical rows over 7 days; median of {args.runs} runs after a warm-up.",
        f"Run on {datetime.now().strftime('%Y-%m-%d')} on the machine that ran the script.\n",
        "| Query | PostgreSQL (ms) | ClickHouse (ms) | Speed-up |",
        "|---|---:|---:|---:|",
    ]
    speedups = []
    for name, (ch_sql, pg_sql) in QUERIES.items():
        ch_ms = timed(lambda: ch.query(ch_sql.format(t="analytics.events_bench", **params)), args.runs)
        pg_ms = timed(lambda: pg.execute(pg_sql.format(t="events_bench", **params)).fetchall(), args.runs)
        speedups.append(pg_ms / ch_ms)
        lines.append(f"| {name} | {pg_ms:,.1f} | {ch_ms:,.1f} | {pg_ms / ch_ms:,.1f}× |")
        print(lines[-1])

    ch_bytes = ch.query(
        "SELECT sum(bytes_on_disk) FROM system.parts WHERE database='analytics' AND table='events_bench' AND active"
    ).result_rows[0][0]
    pg_bytes = pg.execute("SELECT pg_total_relation_size('events_bench')").fetchone()[0]
    geo = statistics.geometric_mean(speedups)
    lines += [
        "",
        f"Geometric-mean speed-up: **{geo:.1f}×**\n",
        "| Storage | Size |",
        "|---|---:|",
        f"| PostgreSQL table + indexes | {pg_bytes / 1e6:,.1f} MB |",
        f"| ClickHouse (compressed) | {ch_bytes / 1e6:,.1f} MB |",
        f"| Reduction | {(1 - ch_bytes / pg_bytes) * 100:.0f}% |",
    ]
    out = ROOT / "bench" / "results.md"
    out.write_text("\n".join(lines) + "\n")
    print(f"\nwrote {out}")


if __name__ == "__main__":
    main()
