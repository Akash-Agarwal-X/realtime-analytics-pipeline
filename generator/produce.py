"""Send synthetic events to Kafka at a steady rate."""

import json
import os
import random
import signal
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from events import make_event

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
RATE = float(os.environ.get("EVENTS_PER_SECOND", "200"))
LATE_FRACTION = float(os.environ.get("LATE_FRACTION", "0.05"))
SEED = os.environ.get("SEED")

running = True


def stop(*_):
    global running
    running = False


def main() -> None:
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    rng = random.Random(int(SEED)) if SEED else random.Random()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20, "compression.type": "zstd"})
    sent, started, tick = 0, time.monotonic(), 0.1
    print(f"producing ~{RATE:.0f} events/s to {BOOTSTRAP} (late fraction {LATE_FRACTION})", flush=True)
    while running:
        batch_start = time.monotonic()
        for _ in range(max(1, int(RATE * tick))):
            event = make_event(rng, datetime.now(timezone.utc), LATE_FRACTION)
            # Key by service so one service's events stay ordered within a partition.
            producer.produce("events", key=event["service"], value=json.dumps(event))
            sent += 1
        producer.poll(0)
        if sent % 10_000 < RATE * tick:
            print(f"sent {sent} events in {time.monotonic() - started:.0f}s", flush=True)
        time.sleep(max(0.0, tick - (time.monotonic() - batch_start)))
    producer.flush(10)
    print(f"stopped after {sent} events", flush=True)


if __name__ == "__main__":
    main()
