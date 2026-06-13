from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from pipeline.quality import (
    DQ_REPORT_SCHEMA,
    DQCheck,
    QualityReporter,
    _pct,
    duplicate_check,
    fk_check,
    membership_check,
    non_negative_check,
    null_check,
    range_check,
    regex_check,
    row_count_check,
)


def test_pct_handles_zero():
    assert _pct(0, 0) == 0.0
    assert _pct(5, 0) == 0.0
    assert _pct(1, 4) == 25.0


def test_null_check_counts_nulls(customers_df: pl.DataFrame):
    check = null_check(customers_df, "email", table="customers", stage="bronze")
    assert check.records_checked == 5
    assert check.records_failed == 1
    assert check.column == "email"


def test_duplicate_check_single_key(customers_df: pl.DataFrame):
    check = duplicate_check(customers_df, "customer_id", table="customers", stage="bronze")
    assert check.records_failed == 1


def test_duplicate_check_multi_key(reviews_df: pl.DataFrame):
    check = duplicate_check(
        reviews_df, ["review_id", "order_id"], table="reviews", stage="bronze"
    )
    assert check.records_failed == 1
    assert check.column == "review_id,order_id"


def test_range_check_excludes_nulls(reviews_df: pl.DataFrame):
    check = range_check(
        reviews_df, "score", min_value=1, max_value=5, table="reviews", stage="silver"
    )
    assert check.records_failed == 3  # 0, 7, 7


def test_fk_check_detects_orphans(orders_df: pl.DataFrame):
    parent = pl.DataFrame({"customer_id": ["C1", "C2"]})
    check = fk_check(
        orders_df,
        parent,
        child_column="customer_id",
        parent_column="customer_id",
        table="orders",
        stage="silver",
    )
    assert check.records_failed == 1


def test_regex_check_email(customers_df: pl.DataFrame):
    check = regex_check(
        customers_df,
        "email",
        r"^[^@\s]+@[^@\s]+\.[^@\s]+$",
        table="customers",
        stage="silver",
    )
    assert check.records_failed == 1
    assert check.records_checked == 4  # excluye 1 null


def test_row_count_check(orders_df: pl.DataFrame):
    df_out = orders_df.head(2)
    check = row_count_check(orders_df, df_out, table="orders", stage="silver")
    assert check.records_checked == 4
    assert check.records_failed == 2


def test_non_negative_check_counts_negatives(orders_df: pl.DataFrame):
    check = non_negative_check(orders_df, "amount", table="orders", stage="silver")
    assert check.records_checked == 4
    assert check.records_failed == 1


def test_reporter_add_many_extends_buffer(tmp_path: Path):
    reporter = QualityReporter(path=tmp_path / "dq.parquet")
    reporter.add_many(
        [
            DQCheck("null_check", "t", "a", 10, 1, "bronze"),
            DQCheck("null_check", "t", "b", 10, 2, "bronze"),
        ]
    )
    reporter.flush()
    df = pl.read_parquet(tmp_path / "dq.parquet")
    assert df.height == 2
    assert df["records_failed"].to_list() == [1, 2]


def test_membership_check(orders_df: pl.DataFrame):
    check = membership_check(
        orders_df,
        "status",
        allowed=["delivered", "canceled", "processing"],
        table="orders",
        stage="bronze",
    )
    assert check.records_failed == 2  # 'Canceled' y 'DELIVERED' fallan (case-sensitive)


def test_reporter_writes_and_appends(tmp_path: Path):
    path = tmp_path / "dq_report.parquet"
    ts = datetime(2026, 1, 1, tzinfo=UTC)
    reporter = QualityReporter(path=path, executed_at=ts)
    reporter.add(DQCheck("null_check", "t", "c", 100, 5, "bronze"))
    reporter.flush()
    df1 = pl.read_parquet(path)
    assert df1.height == 1
    assert df1["pct_failed"][0] == 5.0
    assert df1.schema == DQ_REPORT_SCHEMA

    reporter.add(DQCheck("range_check", "t", "c", 200, 10, "silver"))
    reporter.flush()
    df2 = pl.read_parquet(path)
    assert df2.height == 2
    assert sorted(df2["stage"].to_list()) == ["bronze", "silver"]


def test_reporter_empty_flush_is_noop(tmp_path: Path):
    path = tmp_path / "dq.parquet"
    QualityReporter(path=path).flush()
    assert not path.exists()


def test_to_dataframe_empty_has_schema():
    df = QualityReporter(path=Path("/tmp/x")).to_dataframe()
    assert df.height == 0
    assert df.schema == DQ_REPORT_SCHEMA


@pytest.mark.parametrize(
    "failed,checked,expected",
    [(0, 100, 0.0), (50, 100, 50.0), (1, 3, 33.3333)],
)
def test_pct_rounding(failed, checked, expected):
    assert _pct(failed, checked) == expected
