from __future__ import annotations

import argparse
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from kafka import KafkaConsumer

COMMON_REQUIRED_FIELDS = {
    "event_id": str,
    "event_type": str,
    "event_ts": str,
    "user_id": str,
    "session_id": str,
}

EVENT_REQUIRED_FIELDS: dict[str, dict[str, type]] = {
    "order_created": {
        "order_id": str,
        "amount": (float, int),
        "currency": str,
        "item_count": int,
        "country": str,
    },
    "payment_completed": {
        "order_id": str,
        "payment_id": str,
        "amount": (float, int),
        "payment_method": str,
        "status": str,
    },
    "page_view": {
        "page": str,
        "referrer": str,
        "device": str,
        "country": str,
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consume Kafka events and write JSONL landing file")
    parser.add_argument("--max-messages", type=int, default=1000, help="Maximum messages to ingest")
    parser.add_argument(
        "--max-seconds",
        type=int,
        default=60,
        help="Maximum wall time in seconds before stopping",
    )
    parser.add_argument("--consumer-group", default="landing-loader", help="Kafka consumer group")
    parser.add_argument(
        "--output-file",
        required=True,
        help="Output JSONL file path, for example /opt/project/mnc-lakehouse/lakehouse/landing/events_20260101.jsonl",
    )
    parser.add_argument(
        "--dead-letter-file",
        required=True,
        help="Output JSONL path for invalid records, for example /opt/project/mnc-lakehouse/lakehouse/landing/dead_letter/dead_20260101.jsonl",
    )
    parser.add_argument("--batch-id", default=None, help="Expected batch id to ingest")
    parser.add_argument("--event-date", default=None, help="Expected event date in YYYY-MM-DD")
    return parser.parse_args()


def _is_instance(value: object, expected_type: type | tuple[type, ...]) -> bool:
    if expected_type == int and isinstance(value, bool):
        return False
    return isinstance(value, expected_type)


def validate_event(payload: dict) -> str | None:
    for field_name, field_type in COMMON_REQUIRED_FIELDS.items():
        if field_name not in payload:
            return f"missing_required_field:{field_name}"
        if not _is_instance(payload[field_name], field_type):
            return f"invalid_type:{field_name}"

    event_type = payload.get("event_type")
    if event_type not in EVENT_REQUIRED_FIELDS:
        return f"unsupported_event_type:{event_type}"

    try:
        datetime.fromisoformat(str(payload["event_ts"]))
    except ValueError:
        return "invalid_event_ts"

    required_by_type = EVENT_REQUIRED_FIELDS[event_type]
    for field_name, field_type in required_by_type.items():
        if field_name not in payload:
            return f"missing_required_field:{field_name}"
        if not _is_instance(payload[field_name], field_type):
            return f"invalid_type:{field_name}"

    return None


def main() -> None:
    args = parse_args()
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic = os.getenv("TOPIC_NAME", "ecommerce.events")

    output_path = Path(args.output_file)
    dead_letter_path = Path(args.dead_letter_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    dead_letter_path.parent.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=args.consumer_group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=max(30000, args.max_seconds * 1000),
    )

    consumed_valid = 0
    consumed_invalid = 0
    consumed_total = 0
    start_time = time.time()

    with output_path.open("w", encoding="utf-8") as valid_file, dead_letter_path.open("w", encoding="utf-8") as dead_file:
        for message in consumer:
            consumed_total += 1
            event = message.value
            if args.batch_id and event.get("batch_id") != args.batch_id:
                continue
            if args.event_date and event.get("event_date") != args.event_date:
                continue

            error_reason = validate_event(event)

            if error_reason:
                dead_letter = {
                    "reason": error_reason,
                    "ingested_at": datetime.now(UTC).isoformat(),
                    "payload": event,
                }
                dead_file.write(json.dumps(dead_letter))
                dead_file.write("\n")
                consumed_invalid += 1
            else:
                valid_file.write(json.dumps(event))
                valid_file.write("\n")
                consumed_valid += 1

            if consumed_total % 200 == 0:
                consumer.commit()

            if consumed_valid >= args.max_messages or (time.time() - start_time) >= args.max_seconds:
                break

    consumer.commit()
    consumer.close()

    print(
        f"Wrote {consumed_valid} valid events to {output_path} and {consumed_invalid} invalid events "
        f"to dead letter {dead_letter_path} from topic '{topic}'."
    )


if __name__ == "__main__":
    main()
