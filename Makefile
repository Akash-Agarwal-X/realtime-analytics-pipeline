.PHONY: up down reset logs status test bench backfill query

up:            ## Start the pipeline (Kafka, generator, Flink, ClickHouse, Airflow)
	docker compose up -d --build

down:          ## Stop everything, keep data
	docker compose --profile bench down

reset:         ## Stop everything and delete all data
	docker compose --profile bench down -v

logs:
	docker compose logs -f --tail=50 generator flink-sql clickhouse

status:        ## Row counts and the latest minute of metrics
	@docker compose exec -T clickhouse clickhouse-client -u app --password app -q "SELECT 'raw events', count() FROM analytics.events UNION ALL SELECT 'metric rows', count() FROM analytics.metrics_1m FORMAT PrettyCompact"
	@docker compose exec -T clickhouse clickhouse-client -u app --password app -q "SELECT service, region, requests, errors, round(avg_latency_ms,1) AS avg_ms, source FROM analytics.metrics_1m FINAL WHERE window_start = (SELECT max(window_start) FROM analytics.metrics_1m) ORDER BY service, region FORMAT PrettyCompact"

test:          ## Unit tests (no Docker needed)
	python3 -m pytest -q tests

backfill:      ## Recompute metrics for a range: make backfill START="2026-12-17 00:00:00" END="2026-12-17 06:00:00"
	docker compose exec airflow airflow dags trigger backfill_metrics -c '{"start": "$(START)", "end": "$(END)"}'

bench:         ## ClickHouse vs PostgreSQL benchmark; writes bench/results.md
	docker compose --profile bench up -d clickhouse postgres
	python3 -m pip install -q -r bench/requirements.txt
	python3 bench/benchmark.py
