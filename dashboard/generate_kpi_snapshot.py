from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt

from lakehouse_spark.session import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate a dashboard-style KPI snapshot image from Gold table")
    parser.add_argument(
        "--output",
        default="/opt/project/mnc-lakehouse/docs/images/kpi_dashboard.png",
        help="Output PNG path",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    spark = get_spark("generate-kpi-snapshot")
    kpi_df = (
        spark.table("lakehouse.silver_gold.kpi_daily")
        .orderBy("event_date")
        .toPandas()
    )
    spark.stop()

    if kpi_df.empty:
        raise RuntimeError("No rows found in lakehouse.silver_gold.kpi_daily")

    kpi_df["event_date"] = kpi_df["event_date"].astype(str)
    fig, axes = plt.subplots(2, 2, figsize=(14, 8))
    fig.suptitle("E-commerce Gold KPIs", fontsize=16, fontweight="bold")

    axes[0, 0].plot(kpi_df["event_date"], kpi_df["gross_revenue"], marker="o", color="#1f77b4")
    axes[0, 0].set_title("Gross Revenue")
    axes[0, 0].set_ylabel("Revenue")
    axes[0, 0].tick_params(axis="x", rotation=30)

    axes[0, 1].bar(kpi_df["event_date"], kpi_df["orders_created"], color="#2ca02c")
    axes[0, 1].set_title("Orders Created")
    axes[0, 1].set_ylabel("Orders")
    axes[0, 1].tick_params(axis="x", rotation=30)

    axes[1, 0].plot(kpi_df["event_date"], kpi_df["payment_success_rate"], marker="o", color="#ff7f0e")
    axes[1, 0].set_title("Payment Success Rate")
    axes[1, 0].set_ylabel("Rate")
    axes[1, 0].set_ylim(0, 1)
    axes[1, 0].tick_params(axis="x", rotation=30)

    axes[1, 1].plot(kpi_df["event_date"], kpi_df["session_to_order_rate"], marker="o", color="#9467bd")
    axes[1, 1].set_title("Session to Order Rate")
    axes[1, 1].set_ylabel("Rate")
    axes[1, 1].tick_params(axis="x", rotation=30)

    for ax in axes.flat:
        ax.grid(alpha=0.25, linestyle="--")

    plt.tight_layout()
    fig.savefig(output_path, dpi=160, bbox_inches="tight")
    print(f"Dashboard snapshot written to {output_path}")


if __name__ == "__main__":
    main()
