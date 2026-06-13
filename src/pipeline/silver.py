from __future__ import annotations

import logging
from collections.abc import Iterable

import polars as pl

from pipeline.config import (
    EMAIL_REGEX,
    PATHS,
    PRIMARY_KEYS,
    SCORE_MAX,
    SCORE_MIN,
    SOURCE_TABLES,
    VALID_BRAZIL_STATES,
    VALID_ORDER_STATUS,
    VALID_PAYMENT_TYPES,
)
from pipeline.io_utils import read_parquet, write_parquet
from pipeline.quality import (
    DQCheck,
    QualityReporter,
    duplicate_check,
    null_check,
    row_count_check,
)

logger = logging.getLogger(__name__)
STAGE = "silver"

INGEST_METADATA_COLUMNS = ("_source_file", "_ingested_at")


def _drop_metadata(df: pl.DataFrame) -> pl.DataFrame:
    return df.drop([c for c in INGEST_METADATA_COLUMNS if c in df.columns])


def _split(
    df: pl.DataFrame, valid_mask: pl.Expr, reason: str
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split df by `valid_mask`. Nulls in the mask are treated as invalid.

    Returned `invalid` carries a `reject_reason` column.
    """
    valid_only = valid_mask.fill_null(False)
    valid = df.filter(valid_only)
    invalid = df.filter(~valid_only).with_columns(pl.lit(reason).alias("reject_reason"))
    return valid, invalid


def _split_by_fk(
    df: pl.DataFrame,
    parent: pl.DataFrame,
    *,
    child_column: str,
    parent_column: str | None = None,
    reason: str,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    parent_column = parent_column or child_column
    flag = f"__fk_ok_{child_column}"
    parent_keys = (
        parent.select(pl.col(parent_column).alias(child_column))
        .drop_nulls()
        .unique()
        .with_columns(pl.lit(True).alias(flag))
    )
    annotated = df.join(parent_keys, on=child_column, how="left")
    valid, invalid = _split(annotated, pl.col(flag), reason)
    return valid.drop(flag), invalid.drop(flag)


def _empty_rejects_like(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(pl.lit(None, dtype=pl.String).alias("reject_reason")).head(0)


def _concat_rejects(parts: Iterable[pl.DataFrame], *, like: pl.DataFrame) -> pl.DataFrame:
    parts = [p for p in parts if p.height > 0]
    if not parts:
        return _empty_rejects_like(_drop_metadata(like))
    return pl.concat(parts, how="vertical_relaxed")


def _parse_datetime(col: str) -> pl.Expr:
    return pl.col(col).str.to_datetime(strict=False, time_unit="us").alias(col)


def silver_customers(bronze: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze).unique(subset=["customer_id"], keep="first")
    df = df.with_columns(
        pl.col("customer_name").str.strip_chars(),
        pl.col("state").str.strip_chars().str.to_uppercase(),
        pl.col("email").str.strip_chars().str.to_lowercase(),
        _parse_datetime("created_at"),
    )
    df, r_email = _split(df, pl.col("email").str.contains(EMAIL_REGEX), "invalid_email")
    df, r_state = _split(df, pl.col("state").is_in(VALID_BRAZIL_STATES), "invalid_state")
    rejects = _concat_rejects([r_email, r_state], like=bronze)
    return df, rejects


def silver_products(bronze: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze).unique(subset=["product_id"], keep="first")
    df, r_price = _split(df, pl.col("price") > 0, "invalid_price")
    df = df.with_columns(pl.col("category").fill_null("unknown"))
    rejects = _concat_rejects([r_price], like=bronze)
    return df, rejects


def silver_orders(
    bronze: pl.DataFrame, customers: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze).unique(subset=["order_id"], keep="first")
    df = df.with_columns(
        pl.col("status").str.strip_chars().str.to_lowercase(),
        _parse_datetime("order_date"),
        _parse_datetime("approved_at"),
        _parse_datetime("delivered_at"),
    )
    df, r_status = _split(df, pl.col("status").is_in(VALID_ORDER_STATUS), "invalid_status")
    df, r_date = _split(df, pl.col("order_date").is_not_null(), "missing_order_date")
    df, r_fk = _split_by_fk(
        df, customers, child_column="customer_id", reason="fk_customer_missing"
    )
    rejects = _concat_rejects([r_status, r_date, r_fk], like=bronze)
    return df, rejects


def silver_order_items(
    bronze: pl.DataFrame, orders: pl.DataFrame, products: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze)
    df, r_qty = _split(df, pl.col("quantity") > 0, "invalid_quantity")
    df, r_price = _split(df, pl.col("unit_price").is_not_null(), "missing_unit_price")
    df, r_fk_order = _split_by_fk(
        df, orders, child_column="order_id", reason="fk_order_missing"
    )
    df, r_fk_product = _split_by_fk(
        df, products, child_column="product_id", reason="fk_product_missing"
    )
    rejects = _concat_rejects(
        [r_qty, r_price, r_fk_order, r_fk_product], like=bronze
    )
    return df, rejects


def silver_payments(
    bronze: pl.DataFrame, orders: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze).with_columns(
        pl.col("payment_type").str.strip_chars().str.to_lowercase()
    )
    df, r_type = _split(
        df, pl.col("payment_type").is_in(VALID_PAYMENT_TYPES), "invalid_payment_type"
    )
    df, r_amount = _split(df, pl.col("amount") > 0, "invalid_amount")
    df, r_fk = _split_by_fk(df, orders, child_column="order_id", reason="fk_order_missing")
    rejects = _concat_rejects([r_type, r_amount, r_fk], like=bronze)
    return df, rejects


def silver_reviews(
    bronze: pl.DataFrame, orders: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame]:
    df = _drop_metadata(bronze).unique(subset=["review_id"], keep="first")
    df = df.with_columns(_parse_datetime("created_at"))
    df, r_score = _split(
        df,
        pl.col("score").is_between(SCORE_MIN, SCORE_MAX, closed="both"),
        "invalid_score",
    )
    df, r_fk = _split_by_fk(df, orders, child_column="order_id", reason="fk_order_missing")
    rejects = _concat_rejects([r_score, r_fk], like=bronze)
    return df, rejects


def _persist(
    table: str,
    silver: pl.DataFrame,
    rejects: pl.DataFrame,
    bronze: pl.DataFrame,
    reporter: QualityReporter,
) -> None:
    write_parquet(silver, "silver", table)
    write_parquet(rejects, "silver", f"{table}_rejects")

    reporter.add(row_count_check(bronze, silver, table=table, stage=STAGE))

    if rejects.height > 0:
        for row in (
            rejects.group_by("reject_reason")
            .agg(pl.len().alias("n"))
            .sort("reject_reason")
            .iter_rows(named=True)
        ):
            reporter.add(
                DQCheck(
                    check_name=f"reject:{row['reject_reason']}",
                    table=table,
                    column=None,
                    records_checked=bronze.height,
                    records_failed=int(row["n"]),
                    stage=STAGE,
                )
            )

    pk = PRIMARY_KEYS.get(table)
    if pk is not None:
        reporter.add(duplicate_check(silver, pk, table=table, stage=STAGE))
    for col in silver.columns:
        reporter.add(null_check(silver, col, table=table, stage=STAGE))

    logger.info(
        "[silver] %s: %d → %d (rechazados %d)",
        table,
        bronze.height,
        silver.height,
        rejects.height,
    )


def run_silver(reporter: QualityReporter | None = None) -> QualityReporter:
    PATHS.ensure()
    reporter = reporter or QualityReporter()
    bronze_dfs = {t: read_parquet("bronze", t) for t in SOURCE_TABLES}

    customers, rej = silver_customers(bronze_dfs["customers"])
    _persist("customers", customers, rej, bronze_dfs["customers"], reporter)

    products, rej = silver_products(bronze_dfs["products"])
    _persist("products", products, rej, bronze_dfs["products"], reporter)

    orders, rej = silver_orders(bronze_dfs["orders"], customers)
    _persist("orders", orders, rej, bronze_dfs["orders"], reporter)

    items, rej = silver_order_items(bronze_dfs["order_items"], orders, products)
    _persist("order_items", items, rej, bronze_dfs["order_items"], reporter)

    payments, rej = silver_payments(bronze_dfs["payments"], orders)
    _persist("payments", payments, rej, bronze_dfs["payments"], reporter)

    reviews, rej = silver_reviews(bronze_dfs["reviews"], orders)
    _persist("reviews", reviews, rej, bronze_dfs["reviews"], reporter)

    return reporter
