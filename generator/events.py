"""Synthetic traffic, latency and error events for the pipeline."""

import random
import uuid
from datetime import datetime, timedelta, timezone

SERVICES = {
    "checkout": ["/cart", "/pay", "/confirm"],
    "search": ["/query", "/suggest"],
    "auth": ["/login", "/refresh", "/logout"],
    "catalog": ["/item", "/list", "/reviews"],
    "edge": ["/static", "/health"],
}
REGIONS = ["us-east", "us-west", "eu-west", "ap-south"]
# Base latency per service in ms; real traffic has a long tail, modelled with a lognormal.
BASE_LATENCY = {"checkout": 120, "search": 60, "auth": 40, "catalog": 80, "edge": 15}


def fmt_time(ts: datetime) -> str:
    """Format as 'YYYY-MM-DD HH:MM:SS.mmm' in UTC, which Flink and ClickHouse both parse."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.") + f"{ts.microsecond // 1000:03d}"


def status_for(rng: random.Random, service: str, region: str) -> int:
    error_rate = 0.01
    if service == "checkout" and region == "ap-south":
        error_rate = 0.06  # one unhealthy pair, so dashboards have something to find
    r = rng.random()
    if r < error_rate:
        return rng.choice([500, 502, 503, 504])
    if r < error_rate + 0.04:
        return rng.choice([400, 401, 404, 429])
    return 200


def make_event(rng: random.Random, now: datetime, late_fraction: float = 0.05) -> dict:
    """One event. A `late_fraction` share is stamped 1-10 minutes in the past to simulate
    delayed delivery (mobile clients, retries, a lagging region)."""
    service = rng.choice(list(SERVICES))
    region = rng.choice(REGIONS)
    status = status_for(rng, service, region)
    latency = BASE_LATENCY[service] * rng.lognormvariate(0, 0.5)
    if status >= 500:
        latency *= 3
    event_time = now
    if rng.random() < late_fraction:
        event_time = now - timedelta(seconds=rng.uniform(60, 600))
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "service": service,
        "region": region,
        "endpoint": rng.choice(SERVICES[service]),
        "status_code": status,
        "latency_ms": round(latency, 2),
        "bytes_sent": int(rng.uniform(200, 50_000)),
        "event_time": fmt_time(event_time),
    }
