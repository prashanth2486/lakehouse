from __future__ import annotations

import argparse
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from ingestion.event_factory import EventFactory


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create deterministic fixture data and load Bronze Iceberg table")
    parser.add_argument("--messages", type=int, default=200, help="Number of fixture events")
    parser.add_argument(
        "--event-date",
        default=datetime.now(UTC).date().isoformat(),
        help="Event date in YYYY-MM-DD",
    )
    parser.add_argument(
        "--batch-id",
        default="ci-batch",
        help="Batch id used to make deterministic fixtures",
    )
    parser.add_argument(
        "--output-file",
        default="/tmp/ci_events.jsonl",
        help="Temporary JSONL path to generate before Bronze load",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    event_date = datetime.strptime(args.event_date, "%Y-%m-%d").date()
    output_file = Path(args.output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    event_factory = EventFactory(event_date=event_date, batch_id=args.batch_id, seed=args.batch_id)
    with output_file.open("w", encoding="utf-8") as out:
        for _ in range(args.messages):
            out.write(json.dumps(event_factory.generate_event()))
            out.write("\n")

    subprocess.run(
        ["python", "spark/load_bronze_iceberg.py", "--input-file", str(output_file)],
        check=True,
    )
    print(f"Fixture generated and loaded into Bronze from {output_file}")


if __name__ == "__main__":
    main()
