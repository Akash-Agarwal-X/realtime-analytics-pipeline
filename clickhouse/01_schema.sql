-- Raw events: columnar MergeTree with codecs chosen per column.
CREATE TABLE IF NOT EXISTS analytics.events
(
    event_id     String CODEC(ZSTD(3)),
    service      LowCardinality(String),
    region       LowCardinality(String),
    endpoint     LowCardinality(String),
    status_code  UInt16 CODEC(T64, ZSTD(1)),
    latency_ms   Float32 CODEC(Gorilla, ZSTD(1)),
    bytes_sent   UInt32 CODEC(T64, ZSTD(1)),
    event_time   DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (service, region, event_time)
TTL toDateTime(event_time) + INTERVAL 30 DAY;

-- Kafka consumer for raw events. Every event lands here, including ones too late for Flink's window.
CREATE TABLE IF NOT EXISTS analytics.events_queue
(
    event_id     String,
    service      String,
    region       String,
    endpoint     String,
    status_code  UInt16,
    latency_ms   Float32,
    bytes_sent   UInt32,
    event_time   DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'events',
         kafka_group_name = 'clickhouse-events',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.events_mv TO analytics.events AS
SELECT event_id, service, region, endpoint, status_code, latency_ms, bytes_sent, event_time
FROM analytics.events_queue;

-- Per-minute metrics. Streaming rows arrive with version 0; the backfill writes a higher
-- version, and ReplacingMergeTree keeps the latest row for each (service, region, minute).
CREATE TABLE IF NOT EXISTS analytics.metrics_1m
(
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    service         LowCardinality(String),
    region          LowCardinality(String),
    requests        UInt64,
    errors          UInt64,
    avg_latency_ms  Float64,
    max_latency_ms  Float64,
    version         UInt64,
    source          LowCardinality(String)
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (service, region, window_start);

CREATE TABLE IF NOT EXISTS analytics.metrics_queue
(
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    service         String,
    region          String,
    requests        UInt64,
    errors          UInt64,
    avg_latency_ms  Float64,
    max_latency_ms  Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'metrics_1m',
         kafka_group_name = 'clickhouse-metrics',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.metrics_mv TO analytics.metrics_1m AS
SELECT window_start, window_end, service, region, requests, errors, avg_latency_ms, max_latency_ms,
       toUInt64(0) AS version, 'stream' AS source
FROM analytics.metrics_queue;
