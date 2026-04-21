from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/project/mnc-lakehouse")
DBT_DIR = f"{PROJECT_ROOT}/transformations/dbt"
LANDING_DIR = os.getenv("LANDING_DIR", f"{PROJECT_ROOT}/lakehouse/landing")
MONITORING_DIR = f"{PROJECT_ROOT}/monitoring"

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

TARGET_DATE = "{{ dag_run.conf.get('target_date') or (data_interval_start | ds) }}"
TARGET_DATE_NODASH = "{{ (dag_run.conf.get('target_date') or (data_interval_start | ds)) | replace('-', '') }}"
BATCH_ID = "{{ dag_run.conf.get('batch_id') or ts_nodash }}"
LANDING_FILE = f"{LANDING_DIR}/events_{TARGET_DATE_NODASH}_{BATCH_ID}.jsonl"
DEAD_LETTER_FILE = f"{LANDING_DIR}/dead_letter/dead_{TARGET_DATE_NODASH}_{BATCH_ID}.jsonl"
HEALTH_METRICS_FILE = f"{MONITORING_DIR}/metrics/health_{TARGET_DATE_NODASH}_{BATCH_ID}.json"

with DAG(
    dag_id="ecommerce_lakehouse_pipeline",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["kafka", "iceberg", "dbt", "quality", "portfolio"],
) as dag:
    produce_events = BashOperator(
        task_id="produce_events",
        bash_command=(
            f"python {PROJECT_ROOT}/ingestion/produce_events.py "
            "--messages 2000 --delay-ms 2 "
            f"--event-date {TARGET_DATE} "
            f"--batch-id {BATCH_ID}"
        ),
    )

    consume_to_landing = BashOperator(
        task_id="consume_to_landing",
        bash_command=(
            f"python {PROJECT_ROOT}/ingestion/consume_to_landing.py "
            f"--output-file {LANDING_FILE} "
            f"--dead-letter-file {DEAD_LETTER_FILE} "
            f"--consumer-group landing-loader-{BATCH_ID} "
            f"--batch-id {BATCH_ID} "
            f"--event-date {TARGET_DATE} "
            "--max-messages 2000 --max-seconds 90"
        ),
    )

    load_bronze_iceberg = BashOperator(
        task_id="load_bronze_iceberg",
        bash_command=(
            f"python {PROJECT_ROOT}/spark/load_bronze_iceberg.py "
            f"--input-file {LANDING_FILE}"
        ),
    )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"dbt deps --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"dbt run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target dev",
        env={"TARGET_DATE": TARGET_DATE},
        append_env=True,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target dev",
        env={"TARGET_DATE": TARGET_DATE},
        append_env=True,
    )

    gx_validate = BashOperator(
        task_id="gx_validate",
        bash_command=f"python {PROJECT_ROOT}/quality/validate_daily_kpis.py",
        env={"GOLD_EXPECTED_DATE": TARGET_DATE},
        append_env=True,
    )

    monitor_pipeline_health = BashOperator(
        task_id="monitor_pipeline_health",
        bash_command=(
            f"python {PROJECT_ROOT}/quality/monitor_pipeline_health.py "
            f"--expected-date {TARGET_DATE} "
            "--freshness-hours 6 --min-bronze-rows 1 --min-gold-rows 1 "
            f"--metrics-file {HEALTH_METRICS_FILE}"
        ),
    )

    alert_on_failure = BashOperator(
        task_id="alert_on_failure",
        bash_command=(
            f"python {PROJECT_ROOT}/quality/emit_failure_alert.py "
            "--reason dag_task_failure"
        ),
        trigger_rule=TriggerRule.ONE_FAILED,
        retries=0,
    )

    produce_events >> consume_to_landing >> load_bronze_iceberg >> dbt_deps >> dbt_run >> dbt_test >> gx_validate >> monitor_pipeline_health
    [
        produce_events,
        consume_to_landing,
        load_bronze_iceberg,
        dbt_deps,
        dbt_run,
        dbt_test,
        gx_validate,
        monitor_pipeline_health,
    ] >> alert_on_failure
