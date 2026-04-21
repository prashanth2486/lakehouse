from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path

from lakehouse_spark.session import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Monitor freshness and row counts for lakehouse tables")
    parser.add_argument("--expected-date", required=True, help="Date to validate in YYYY-MM-DD format")
    parser.add_argument("--freshness-hours", type=int, default=6, help="Maximum allowed freshness lag in hours")
    parser.add_argument("--min-bronze-rows", type=int, default=1, help="Minimum bronze rows expected for the date")
    parser.add_argument("--min-gold-rows", type=int, default=1, help="Minimum gold rows expected for the date")
    parser.add_argument(
        "--metrics-file",
        default=None,
        help="Optional JSON file path for writing health metrics",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    expected_date = date.fromisoformat(args.expected_date)

    spark = get_spark("monitor-pipeline-health")
    bronze_stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS row_count,
            MAX(ingested_at) AS max_ingested_at
        FROM lakehouse.bronze.events_bronze
        WHERE event_date = DATE('{expected_date.isoformat()}')
        """
    ).collect()[0]
    gold_stats = spark.sql(
        f"""
        SELECT COUNT(*) AS row_count
        FROM lakehouse.silver_gold.kpi_daily
        WHERE event_date = DATE('{expected_date.isoformat()}')
        """
    ).collect()[0]
    spark.stop()

    bronze_row_count = int(bronze_stats["row_count"] or 0)
    gold_row_count = int(gold_stats["row_count"] or 0)
    max_ingested_at = bronze_stats["max_ingested_at"]

    failures: list[str] = []
    freshness_lag_hours: float | None = None

    if bronze_row_count < args.min_bronze_rows:
        failures.append(f"bronze_row_count_too_low:{bronze_row_count}<{args.min_bronze_rows}")
    if gold_row_count < args.min_gold_rows:
        failures.append(f"gold_row_count_too_low:{gold_row_count}<{args.min_gold_rows}")

    if max_ingested_at is None:
        failures.append("bronze_freshness_missing_max_ingested_at")
    else:
        now_utc = datetime.now(UTC)
        max_ingested_at_utc = max_ingested_at.replace(tzinfo=UTC)
        freshness_lag_hours = (now_utc - max_ingested_at_utc).total_seconds() / 3600
        if freshness_lag_hours > args.freshness_hours:
            failures.append(f"bronze_stale:{freshness_lag_hours:.2f}h>{args.freshness_hours}h")

    metrics = {
        "checked_at": datetime.now(UTC).isoformat(),
        "expected_date": expected_date.isoformat(),
        "bronze_row_count": bronze_row_count,
        "gold_row_count": gold_row_count,
        "max_ingested_at": max_ingested_at.isoformat() if max_ingested_at else None,
        "freshness_lag_hours": freshness_lag_hours,
        "status": "failed" if failures else "ok",
        "failures": failures,
    }

    if args.metrics_file:
        metrics_path = Path(args.metrics_file)
        metrics_path.parent.mkdir(parents=True, exist_ok=True)
        metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    print(json.dumps(metrics, indent=2))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
