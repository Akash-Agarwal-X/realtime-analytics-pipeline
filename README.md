# Real-Time Analytics Pipeline

A streaming analytics pipeline for service traffic, latency and error events, inspired by how
Cloudflare runs HTTP analytics on ClickHouse. Events flow through Kafka, Flink computes per-minute
metrics, ClickHouse serves fast queries, Apache Iceberg keeps the raw history, and an Airflow job
recomputes metrics so that late events are counted.

> I first built this in March 2026 and later discarded that version. This repository is a rebuild
> from December 2026, so the commit history starts then.

## Architecture

```mermaid
flowchart LR
    G[Event generator<br/>~200 events/s, 5% late] --> K[(Kafka<br/>topic: events)]
    K --> F[Flink SQL<br/>1-minute tumbling windows<br/>30 s watermark]
    K --> CHR[ClickHouse Kafka engine]
    F --> KM[(Kafka<br/>topic: metrics_1m)]
    F --> I[(Iceberg table<br/>raw events, by day)]
    KM --> CHM[ClickHouse Kafka engine]
    CHR --> E[(analytics.events<br/>MergeTree)]
    CHM --> M[(analytics.metrics_1m<br/>ReplacingMergeTree)]
    A[Airflow, hourly] -- recompute from raw --> M
    E -. read by .-> A
```

| Component | Role |
|---|---|
| **Generator** (Python) | Produces traffic, latency and error events for 5 services in 4 regions. 5% are stamped 1–10 minutes in the past to simulate delayed delivery. |
| **Kafka** | Durable event log. Events are keyed by service, so each service's events stay ordered within a partition. |
| **Flink SQL** | Tumbling 1-minute windows per service and region (requests, 5xx errors, average and max latency), and writes every raw event to Iceberg. Checkpoints every 30 s with RocksDB state. |
| **ClickHouse** | Consumes both topics through Kafka-engine tables and materialized views. Raw events use per-column codecs (Delta for timestamps, Gorilla for latency, T64 for integers, LowCardinality for names). |
| **Apache Iceberg** | Raw events partitioned by day, as Parquet files with snapshots, for history and reprocessing. |
| **Airflow** | Hourly backfill that recomputes the previous two hours of metrics from raw events, so late events are included. Any older range can be reprocessed on demand. |

## How late events are handled

Flink's watermark trails the newest event time by 30 seconds, so each 1-minute window closes and emits
30 seconds after it ends. That keeps dashboards fresh, but events delayed longer than that miss their window.

ClickHouse still stores every raw event. The Airflow job recomputes each closed minute from raw events and
writes it with a higher `version`. `metrics_1m` is a `ReplacingMergeTree(version)`, so reading with `FINAL`
returns the corrected row. Streaming gives fast, approximate numbers, and the backfill makes them exact.

The backfill never touches a minute that hasn't closed yet (`clamp_end`). Otherwise a partial count could
replace a complete streaming row.

Example from a test run, requests per minute across all services:

| Minute | Streaming count | After backfill |
|---|---:|---:|
| 01:13 | 158 | 346 |
| 01:16 | 160 | 486 |
| 01:22 | 11,368 | 11,684 |

(The first minutes are small because the generator had just started. The gap is the late events the stream missed.)

## Run it

Requires Docker with about 8 GB of memory.

```bash
make up        # build and start everything
make status    # row counts and the latest minute of metrics
make test      # unit tests, no Docker needed (pip install pytest)
make down      # stop, keep data; `make reset` deletes data too
```

| UI | URL |
|---|---|
| Flink dashboard | http://localhost:8081 |
| Airflow | http://localhost:8080 (user `admin`; password: `docker compose exec airflow cat standalone_admin_password.txt`) |
| ClickHouse HTTP | http://localhost:8123 (user `app`, password `app`) |

Reprocess a range:

```bash
make backfill START="2026-12-17 00:00:00" END="2026-12-17 06:00:00"
```

Example queries (ClickHouse):

```sql
-- Error rate and p95 latency per service over the last hour
SELECT service,
       round(countIf(status_code >= 500) / count() * 100, 2) AS error_pct,
       round(quantile(0.95)(latency_ms), 1)                   AS p95_ms
FROM analytics.events
WHERE event_time >= now() - INTERVAL 1 HOUR
GROUP BY service ORDER BY error_pct DESC;

-- Corrected per-minute metrics
SELECT * FROM analytics.metrics_1m FINAL
WHERE service = 'checkout' ORDER BY window_start DESC LIMIT 10;
```

## Benchmark: ClickHouse vs PostgreSQL

`bench/benchmark.py` loads an identical, seeded data set (5 million rows over 7 days by default) into
ClickHouse and into PostgreSQL with the indexes a row store would normally have, then runs four dashboard
queries (error rate, p95 latency by hour, top failing endpoints, requests per minute) and compares median
query time and on-disk size.

```bash
make bench     # writes bench/results.md
```

Results depend on the machine, so run it yourself rather than trusting a number in a README.

## Design decisions

- **Flink SQL instead of a Java job:** the logic is windowed aggregation, which SQL expresses clearly,
  and it runs without a build step.
- **Two paths into ClickHouse:** raw events go straight from Kafka, so ClickHouse has every event even
  when Flink is restarting. Metrics come from Flink for freshness.
- **ReplacingMergeTree with versions:** the backfill can be rerun safely. The newest computation wins,
  and nothing has to be deleted.
- **Sort key `(service, region, event_time)`:** most queries filter by service and time, so ClickHouse
  reads only the matching ranges and columns.
- **Iceberg for history:** open Parquet files with snapshots and partitioning, readable by Spark, Trino,
  DuckDB or Flink, independent of ClickHouse's 30-day TTL.
- **At-least-once delivery:** the Kafka sink can emit a window again after a restart. `ReplacingMergeTree`
  removes those duplicates because they share the same key.

## Layout

```
generator/          event generator (events.py is pure and unit-tested)
flink/              Flink image with Kafka and Iceberg connectors; sql/pipeline.sql
clickhouse/         schema, Kafka-engine tables and materialized views
airflow/dags/       hourly backfill DAG and its SQL
bench/              ClickHouse vs PostgreSQL benchmark
tests/              unit tests
```
