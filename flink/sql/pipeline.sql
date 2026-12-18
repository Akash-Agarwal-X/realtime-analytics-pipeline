-- Streaming jobs: Kafka events -> 1-minute metrics (Kafka) and raw history (Iceberg).
SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';
SET 'pipeline.name' = 'rtap';

-- Source. Watermark allows 30 seconds of out-of-order events; later events miss their window
-- here and are corrected by the Airflow backfill, which recomputes from the raw table.
CREATE TABLE events (
  event_id     STRING,
  service      STRING,
  region       STRING,
  endpoint     STRING,
  status_code  INT,
  latency_ms   DOUBLE,
  bytes_sent   BIGINT,
  event_time   TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-rtap',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.timestamp-format.standard' = 'SQL'
);

-- Sink 1: per-minute metrics, consumed by ClickHouse.
CREATE TABLE metrics_1m (
  window_start    TIMESTAMP(3),
  window_end      TIMESTAMP(3),
  service         STRING,
  region          STRING,
  requests        BIGINT,
  errors          BIGINT,
  avg_latency_ms  DOUBLE,
  max_latency_ms  DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'metrics_1m',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL'
);

-- Sink 2: raw events in an Iceberg table, partitioned by day, for history and reprocessing.
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'hadoop',
  'warehouse' = 'file:///data/warehouse'
);
CREATE DATABASE IF NOT EXISTS lake.analytics;
CREATE TABLE IF NOT EXISTS lake.analytics.events (
  event_id     STRING,
  service      STRING,
  region       STRING,
  endpoint     STRING,
  status_code  INT,
  latency_ms   DOUBLE,
  bytes_sent   BIGINT,
  event_time   TIMESTAMP(3),
  event_date   STRING
) PARTITIONED BY (event_date) WITH ('format-version' = '2');

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO metrics_1m
  SELECT
    window_start,
    window_end,
    service,
    region,
    COUNT(*)                                          AS requests,
    COUNT(*) FILTER (WHERE status_code >= 500)        AS errors,
    AVG(latency_ms)                                   AS avg_latency_ms,
    MAX(latency_ms)                                   AS max_latency_ms
  FROM TABLE(TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, service, region;

  INSERT INTO lake.analytics.events
  SELECT event_id, service, region, endpoint, status_code, latency_ms, bytes_sent, event_time,
         DATE_FORMAT(event_time, 'yyyy-MM-dd') AS event_date
  FROM events;
END;
