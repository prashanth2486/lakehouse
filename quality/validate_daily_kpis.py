from __future__ import annotations

import os
import sys

from great_expectations.dataset import PandasDataset

from lakehouse_spark.session import get_spark


def run_expectations() -> bool:
    spark = get_spark("gx-validate-kpi-daily")
    gold_schema = os.getenv("GOLD_SCHEMA", "silver_gold")
    gold_table = os.getenv("GOLD_TABLE", "kpi_daily")
    expected_date = os.getenv("GOLD_EXPECTED_DATE")
    table_df = spark.table(f"lakehouse.{gold_schema}.{gold_table}")
    if expected_date:
        table_df = table_df.where(f"event_date = DATE('{expected_date}')")
    df = table_df.toPandas()
    spark.stop()

    dataset = PandasDataset(df)
    checks = [
        dataset.expect_table_row_count_to_be_between(min_value=1),
        dataset.expect_column_values_to_not_be_null("event_date"),
        dataset.expect_column_values_to_be_between("gross_revenue", min_value=0),
        dataset.expect_column_values_to_be_between("payment_success_rate", min_value=0, max_value=1),
        dataset.expect_column_values_to_be_between("session_to_order_rate", min_value=0),
    ]

    return all(result["success"] for result in checks)


def main() -> None:
    success = run_expectations()
    if not success:
        print("Great Expectations validation failed for lakehouse.silver_gold.kpi_daily")
        sys.exit(1)
    print("Great Expectations validation passed for lakehouse.silver_gold.kpi_daily")


if __name__ == "__main__":
    main()
