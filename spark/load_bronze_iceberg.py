from __future__ import annotations

import argparse
from pathlib import Path

import pyspark.sql.functions as F

from lakehouse_spark.session import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load landing JSONL file into Iceberg bronze table")
    parser.add_argument("--input-file", required=True, help="Path to the JSONL landing file")
    return parser.parse_args()


def ensure_bronze_table(spark) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.bronze.events_bronze (
            event_id STRING,
            event_type STRING,
            event_ts TIMESTAMP,
            user_id STRING,
            session_id STRING,
            order_id STRING,
            payment_id STRING,
            amount DOUBLE,
            currency STRING,
            item_count INT,
            country STRING,
            payment_method STRING,
            status STRING,
            page STRING,
            referrer STRING,
            device STRING,
            batch_id STRING,
            event_date DATE,
            source_file STRING,
            raw_payload STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_ts), event_type)
        """
    )
    existing_columns = {
        row.col_name
        for row in spark.sql("DESCRIBE TABLE lakehouse.bronze.events_bronze").collect()
        if row.col_name and not str(row.col_name).startswith("#")
    }
    alter_columns = []
    if "batch_id" not in existing_columns:
        alter_columns.append("batch_id STRING")
    if "event_date" not in existing_columns:
        alter_columns.append("event_date DATE")
    if "source_file" not in existing_columns:
        alter_columns.append("source_file STRING")
    if alter_columns:
        spark.sql(f"ALTER TABLE lakehouse.bronze.events_bronze ADD COLUMNS ({', '.join(alter_columns)})")


def main() -> None:
    args = parse_args()
    input_path = Path(args.input_file)
    if not input_path.exists():
        raise FileNotFoundError(f"Landing file not found: {input_path}")

    spark = get_spark("load-bronze-iceberg")
    ensure_bronze_table(spark)

    df = spark.read.json(str(input_path))
    if df.rdd.isEmpty():
        print(f"No records found in {input_path}; skipping load.")
        spark.stop()
        return

    bronze_df = (
        df.withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("item_count", F.col("item_count").cast("int"))
        .withColumn("batch_id", F.col("batch_id").cast("string"))
        .withColumn("event_date", F.coalesce(F.to_date("event_date"), F.to_date("event_ts")))
        .withColumn("source_file", F.lit(str(input_path)))
        .withColumn("raw_payload", F.to_json(F.struct(*[F.col(c) for c in df.columns])))
        .withColumn("ingested_at", F.current_timestamp())
        .dropDuplicates(["event_id"])
    )

    selected_df = bronze_df.select(
        "event_id",
        "event_type",
        "event_ts",
        "user_id",
        "session_id",
        "order_id",
        "payment_id",
        "amount",
        "currency",
        "item_count",
        "country",
        "payment_method",
        "status",
        "page",
        "referrer",
        "device",
        "batch_id",
        "event_date",
        "source_file",
        "raw_payload",
        "ingested_at",
    )
    selected_df.createOrReplaceTempView("incoming_events")
    spark.sql(
        """
        MERGE INTO lakehouse.bronze.events_bronze AS target
        USING incoming_events AS source
        ON target.event_id = source.event_id
        WHEN MATCHED THEN UPDATE SET
            event_type = source.event_type,
            event_ts = source.event_ts,
            user_id = source.user_id,
            session_id = source.session_id,
            order_id = source.order_id,
            payment_id = source.payment_id,
            amount = source.amount,
            currency = source.currency,
            item_count = source.item_count,
            country = source.country,
            payment_method = source.payment_method,
            status = source.status,
            page = source.page,
            referrer = source.referrer,
            device = source.device,
            batch_id = source.batch_id,
            event_date = source.event_date,
            source_file = source.source_file,
            raw_payload = source.raw_payload,
            ingested_at = source.ingested_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    print(f"Loaded landing file into lakehouse.bronze.events_bronze: {input_path}")
    spark.stop()


if __name__ == "__main__":
    main()
