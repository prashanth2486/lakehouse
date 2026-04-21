from __future__ import annotations

import argparse
import json
import os
import time
from datetime import UTC, datetime

from kafka import KafkaProducer

from ingestion.event_factory import EventFactory


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Produce synthetic e-commerce events to Kafka")
    parser.add_argument("--messages", type=int, default=1000, help="Total number of messages to publish")
    parser.add_argument(
        "--delay-ms",
        type=int,
        default=10,
        help="Delay between messages in milliseconds",
    )
    parser.add_argument(
        "--event-date",
        default=datetime.now(UTC).date().isoformat(),
        help="Logical event date in YYYY-MM-DD format (used for backfills)",
    )
    parser.add_argument(
        "--batch-id",
        default=datetime.now(UTC).strftime("%Y%m%dT%H%M%S"),
        help="Stable batch identifier for idempotent retries",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    event_date = datetime.strptime(args.event_date, "%Y-%m-%d").date()
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic = os.getenv("TOPIC_NAME", "ecommerce.events")
    event_factory = EventFactory(event_date=event_date, batch_id=args.batch_id, seed=args.batch_id)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        linger_ms=5,
    )

    for _ in range(args.messages):
        event = event_factory.generate_event()
        key = event.get("order_id") or event.get("session_id") or event["event_id"]
        producer.send(topic, key=key, value=event)
        time.sleep(args.delay_ms / 1000)

    producer.flush()
    producer.close()
    print(
        f"Produced {args.messages} events to topic '{topic}' "
        f"for event_date={args.event_date} batch_id={args.batch_id}."
    )


if __name__ == "__main__":
    main()
