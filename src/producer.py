"""Publish deterministic ride events to a Kafka-compatible broker."""

from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from confluent_kafka import Producer

ZONES = ("midtown", "chelsea", "soho", "financial_district", "upper_west", "astoria", "williamsburg")
PAYMENT_TYPES = ("card", "cash", "wallet")


def make_event(index: int, rng: random.Random, now: datetime) -> dict[str, Any]:
    """Build one representative ride event, including occasional bad records."""
    event_time = now - timedelta(seconds=rng.randint(0, 300))
    event: dict[str, Any] = {
        "ride_id": f"ride-{event_time:%Y%m%d}-{index:07d}",
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
        "pickup_zone": rng.choice(ZONES),
        "dropoff_zone": rng.choice(ZONES),
        "trip_distance_km": round(rng.uniform(0.4, 28.0), 2),
        "fare_amount": round(rng.uniform(5.0, 95.0), 2),
        "payment_type": rng.choice(PAYMENT_TYPES),
    }
    # Keep a small, deliberate stream of malformed business records to exercise filtering.
    if index % 97 == 0:
        event["fare_amount"] = -1.0
    elif index % 131 == 0:
        event["pickup_zone"] = ""
    return event


def delivery_report(error: object, message: object) -> None:
    if error is not None:
        print(f"delivery failed: {error}")


def publish(events: int, rate: float, seed: int, broker: str, topic: str) -> None:
    producer = Producer({"bootstrap.servers": broker, "client.id": "streamline-producer"})
    rng = random.Random(seed)
    anchor = datetime.now(timezone.utc).replace(microsecond=0)
    interval = 1.0 / rate if rate > 0 else 0.0

    for index in range(1, events + 1):
        event = make_event(index, rng, anchor)
        producer.produce(
            topic,
            key=event["ride_id"],
            value=json.dumps(event, separators=(",", ":")),
            callback=delivery_report,
        )
        producer.poll(0)
        if interval:
            time.sleep(interval)

    producer.flush()
    print(f"published {events} ride events to {broker}/{topic} (seed={seed})")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=500, help="number of events to publish")
    parser.add_argument("--rate", type=float, default=50, help="target events per second; 0 disables pacing")
    parser.add_argument("--seed", type=int, default=42, help="random seed for repeatable event values")
    parser.add_argument("--broker", default="localhost:19092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="mobility.rides", help="destination topic")
    args = parser.parse_args()
    if args.events < 1:
        parser.error("--events must be at least 1")
    if args.rate < 0:
        parser.error("--rate cannot be negative")
    return args


if __name__ == "__main__":
    args = parse_args()
    publish(args.events, args.rate, args.seed, args.broker, args.topic)
