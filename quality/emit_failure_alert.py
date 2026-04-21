from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Emit structured Airflow failure alert logs")
    parser.add_argument(
        "--alert-dir",
        default="/opt/project/mnc-lakehouse/monitoring/alerts",
        help="Directory for alert JSON logs",
    )
    parser.add_argument("--reason", default="pipeline_failed", help="Alert reason")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    event_time = datetime.now(UTC)
    payload = {
        "alert_time": event_time.isoformat(),
        "reason": args.reason,
        "dag_id": os.getenv("AIRFLOW_CTX_DAG_ID"),
        "task_id": os.getenv("AIRFLOW_CTX_TASK_ID"),
        "run_id": os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
        "execution_date": os.getenv("AIRFLOW_CTX_EXECUTION_DATE"),
    }

    alert_dir = Path(args.alert_dir)
    alert_dir.mkdir(parents=True, exist_ok=True)
    alert_file = alert_dir / f"alert_{event_time.strftime('%Y%m%dT%H%M%SZ')}.json"
    alert_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    print(f"ALERT: {json.dumps(payload)}")
    print(f"Alert written to {alert_file}")


if __name__ == "__main__":
    main()
