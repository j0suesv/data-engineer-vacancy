from __future__ import annotations

import logging
from collections.abc import Iterable

import polars as pl

from pipeline.config import PATHS
from pipeline.io_utils import read_parquet, write_parquet
from pipeline.quality import (
    QualityReporter,
    non_negative_check,
    null_check,
    row_count_check,
)

logger = logging.getLogger(__name__)
STAGE = "gold"

DELIVERED = "delivered"
CANCELED = "canceled"

GOLD_TABLES: tuple[str, ...] = (
    "gold_sales_by_state",
    "gold_product_performance",
    "gold_customer_segments",
    "gold_monthly_kpis",
)


def _line_value() -> pl.Expr:
    return (pl.col("quantity") * pl.col("unit_price")).alias("line_value")


def _quintile_score(column: str, *, descending: bool) -> pl.Expr:
    rank = pl.col(column).rank(method="average") / pl.len()
    if descending:
        rank = 1 - rank
    return (rank * 5).ceil().clip(1, 5).cast(pl.Int64)


def gold_sales_by_state(
    orders: pl.DataFrame, items: pl.DataFrame, customers: pl.DataFrame
) -> pl.DataFrame:
    delivered = orders.filter(pl.col("status") == DELIVERED).select("order_id", "customer_id")
    enriched = (
        delivered.join(items.select("order_id", "quantity", "unit_price"), on="order_id")
        .with_columns(_line_value())
        .join(customers.select("customer_id", "state"), on="customer_id")
    )
    return (
        enriched.group_by("state")
        .agg(
            pl.col("line_value").sum().round(2).alias("revenue"),
            pl.col("order_id").n_unique().alias("n_orders"),
        )
        .with_columns(
            (pl.col("revenue") / pl.col("n_orders")).round(2).alias("avg_ticket"),
        )
        .sort("revenue", descending=True)
    )


def gold_product_performance(
    items: pl.DataFrame,
    products: pl.DataFrame,
    orders: pl.DataFrame,
    reviews: pl.DataFrame,
) -> pl.DataFrame:
    item_status = items.select("order_id", "product_id", "quantity", "unit_price").join(
        orders.select("order_id", "status"), on="order_id"
    )
    with_value = item_status.with_columns(
        _line_value(),
        (pl.col("status") == CANCELED).cast(pl.Float64).alias("is_cancel"),
    )

    order_avg_score = reviews.group_by("order_id").agg(
        pl.col("score").mean().alias("order_avg_score")
    )
    with_score = with_value.join(order_avg_score, on="order_id", how="left")

    metrics = with_score.group_by("product_id").agg(
        pl.col("line_value").sum().round(2).alias("revenue"),
        pl.col("quantity").sum().alias("units_sold"),
        pl.col("order_avg_score").mean().round(3).alias("avg_score"),
        pl.col("is_cancel").mean().round(4).alias("cancel_rate"),
    )

    return (
        metrics.join(
            products.select("product_id", "product_name", "category"),
            on="product_id",
            how="left",
        )
        .sort("revenue", descending=True)
    )


def gold_customer_segments(
    orders: pl.DataFrame, items: pl.DataFrame
) -> pl.DataFrame:
    delivered = orders.filter(pl.col("status") == DELIVERED).select(
        "order_id", "customer_id", "order_date"
    )
    line_value = items.select("order_id", "quantity", "unit_price").with_columns(_line_value())
    order_value = line_value.group_by("order_id").agg(
        pl.col("line_value").sum().alias("order_value")
    )
    enriched = delivered.join(order_value, on="order_id", how="left")

    reference_date = enriched.select(pl.col("order_date").max()).item()

    rfm = (
        enriched.group_by("customer_id")
        .agg(
            ((pl.lit(reference_date) - pl.col("order_date").max()).dt.total_days())
            .cast(pl.Int64)
            .alias("recency_days"),
            pl.col("order_id").n_unique().alias("frequency"),
            pl.col("order_value").sum().round(2).alias("monetary"),
        )
        .with_columns(
            _quintile_score("recency_days", descending=True).alias("r_score"),
            _quintile_score("frequency", descending=False).alias("f_score"),
            _quintile_score("monetary", descending=False).alias("m_score"),
        )
        .with_columns(
            (pl.col("r_score") + pl.col("f_score") + pl.col("m_score")).alias("rfm_score")
        )
        .with_columns(
            pl.when(pl.col("rfm_score") >= 13)
            .then(pl.lit("Champions"))
            .when(pl.col("rfm_score") >= 10)
            .then(pl.lit("Loyal"))
            .when(pl.col("rfm_score") >= 7)
            .then(pl.lit("At Risk"))
            .otherwise(pl.lit("Lost"))
            .alias("segment")
        )
        .sort("rfm_score", descending=True)
    )
    return rfm


def gold_monthly_kpis(
    orders: pl.DataFrame, items: pl.DataFrame, reviews: pl.DataFrame
) -> pl.DataFrame:
    orders_with_month = orders.with_columns(
        pl.col("order_date").dt.strftime("%Y-%m").alias("year_month")
    )

    items_with_status = items.select(
        "order_id", "quantity", "unit_price"
    ).join(
        orders_with_month.select("order_id", "status", "year_month"),
        on="order_id",
    )
    line_value = items_with_status.with_columns(_line_value())

    revenue = (
        line_value.filter(pl.col("status") == DELIVERED)
        .group_by("year_month")
        .agg(
            pl.col("line_value").sum().round(2).alias("revenue"),
            pl.col("order_id").n_unique().alias("n_orders"),
        )
    )

    cancellations = (
        orders_with_month.filter(pl.col("status") == CANCELED)
        .group_by("year_month")
        .agg(pl.col("order_id").n_unique().alias("n_cancellations"))
    )

    reviews_monthly = (
        reviews.with_columns(pl.col("created_at").dt.strftime("%Y-%m").alias("year_month"))
        .group_by("year_month")
        .agg(pl.col("score").mean().round(3).alias("avg_review_score"))
    )

    combined = (
        revenue.join(cancellations, on="year_month", how="full", coalesce=True)
        .join(reviews_monthly, on="year_month", how="full", coalesce=True)
        .with_columns(
            pl.col("revenue").fill_null(0.0),
            pl.col("n_orders").fill_null(0),
            pl.col("n_cancellations").fill_null(0),
        )
        .sort("year_month")
    )
    return combined


_METRIC_COLUMNS: dict[str, tuple[str, ...]] = {
    "gold_sales_by_state": ("revenue", "n_orders", "avg_ticket"),
    "gold_product_performance": ("revenue", "units_sold", "cancel_rate"),
    "gold_customer_segments": ("recency_days", "frequency", "monetary", "rfm_score"),
    "gold_monthly_kpis": ("revenue", "n_orders", "n_cancellations"),
}


def _emit_gold_checks(
    table: str,
    df: pl.DataFrame,
    *,
    metric_columns: Iterable[str],
    non_negative_columns: Iterable[str],
    reporter: QualityReporter,
) -> None:
    reporter.add(row_count_check(df, df, table=table, stage=STAGE))
    for col in metric_columns:
        reporter.add(null_check(df, col, table=table, stage=STAGE))
    for col in non_negative_columns:
        reporter.add(non_negative_check(df, col, table=table, stage=STAGE))


def run_gold(reporter: QualityReporter | None = None) -> QualityReporter:
    PATHS.ensure()
    reporter = reporter or QualityReporter()

    customers = read_parquet("silver", "customers")
    products = read_parquet("silver", "products")
    orders = read_parquet("silver", "orders")
    items = read_parquet("silver", "order_items")
    reviews = read_parquet("silver", "reviews")

    sales = gold_sales_by_state(orders, items, customers)
    write_parquet(sales, "gold", "gold_sales_by_state")
    _emit_gold_checks(
        "gold_sales_by_state",
        sales,
        metric_columns=_METRIC_COLUMNS["gold_sales_by_state"],
        non_negative_columns=("revenue", "n_orders", "avg_ticket"),
        reporter=reporter,
    )

    perf = gold_product_performance(items, products, orders, reviews)
    write_parquet(perf, "gold", "gold_product_performance")
    _emit_gold_checks(
        "gold_product_performance",
        perf,
        metric_columns=_METRIC_COLUMNS["gold_product_performance"],
        non_negative_columns=("revenue", "units_sold", "cancel_rate"),
        reporter=reporter,
    )

    segments = gold_customer_segments(orders, items)
    write_parquet(segments, "gold", "gold_customer_segments")
    _emit_gold_checks(
        "gold_customer_segments",
        segments,
        metric_columns=_METRIC_COLUMNS["gold_customer_segments"],
        non_negative_columns=("recency_days", "frequency", "monetary"),
        reporter=reporter,
    )

    kpis = gold_monthly_kpis(orders, items, reviews)
    write_parquet(kpis, "gold", "gold_monthly_kpis")
    _emit_gold_checks(
        "gold_monthly_kpis",
        kpis,
        metric_columns=_METRIC_COLUMNS["gold_monthly_kpis"],
        non_negative_columns=("revenue", "n_orders", "n_cancellations"),
        reporter=reporter,
    )

    return reporter
