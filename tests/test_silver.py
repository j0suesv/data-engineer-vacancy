from __future__ import annotations

import polars as pl
import pytest

from pipeline.silver import (
    _split,
    _split_by_fk,
    silver_customers,
    silver_order_items,
    silver_orders,
    silver_payments,
    silver_products,
    silver_reviews,
)


def _bronze(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        pl.lit("x.csv").alias("_source_file"),
        pl.lit(None, dtype=pl.Datetime).alias("_ingested_at"),
    )


def test_split_treats_null_mask_as_invalid():
    df = pl.DataFrame({"x": [1, 2, None]})
    valid, invalid = _split(df, pl.col("x") > 0, "bad")
    assert valid.height == 2
    assert invalid.height == 1
    assert invalid["reject_reason"].to_list() == ["bad"]


def test_split_by_fk_rejects_orphans_and_nulls():
    child = pl.DataFrame({"id": ["A", "B", "C", None]})
    parent = pl.DataFrame({"id": ["A", "B"]})
    valid, invalid = _split_by_fk(child, parent, child_column="id", reason="orphan")
    assert valid["id"].to_list() == ["A", "B"]
    assert invalid.height == 2
    assert "__fk_ok_id" not in valid.columns
    assert "__fk_ok_id" not in invalid.columns


def test_silver_customers_dedupes_and_rejects():
    bronze = _bronze(
        pl.DataFrame(
            {
                "customer_id": ["C1", "C2", "C2", "C3", "C4", "C5"],
                "customer_name": ["A", "B", "B", "C", "D", "E"],
                "email": ["a@x.com", "b@x.com", "b@x.com", "no-arroba", "d@x.com", "e@x.com"],
                "city": ["X", "Y", "Y", "Z", "W", "V"],
                "state": ["SP", "BA", "BA", "MG", "MG", "??"],
                "created_at": [
                    "2024-01-01 00:00:00",
                    "2024-01-02 00:00:00",
                    "2024-01-02 00:00:00",
                    "2024-01-03 00:00:00",
                    "2024-01-04 00:00:00",
                    "2024-01-05 00:00:00",
                ],
            }
        )
    )
    silver, rejects = silver_customers(bronze)
    assert set(silver["customer_id"].to_list()) == {"C1", "C2", "C4"}
    assert set(rejects["reject_reason"].unique().to_list()) == {"invalid_email", "invalid_state"}
    assert silver["created_at"].dtype == pl.Datetime("us")
    assert "_source_file" not in silver.columns


def test_silver_products_rejects_bad_prices_and_fills_category():
    bronze = _bronze(
        pl.DataFrame(
            {
                "product_id": ["P1", "P2", "P3"],
                "product_name": ["a", "b", "c"],
                "category": ["sports", None, "food"],
                "price": [10.0, -5.0, 0.0],
                "weight_kg": [1.0, 2.0, 3.0],
            }
        )
    )
    silver, rejects = silver_products(bronze)
    assert silver["product_id"].to_list() == ["P1"]
    assert silver["category"].to_list() == ["sports"]
    assert rejects.height == 2
    assert set(rejects["reject_reason"].to_list()) == {"invalid_price"}


def test_silver_orders_normalizes_and_filters_fk():
    customers = pl.DataFrame({"customer_id": ["C1", "C2"]})
    bronze = _bronze(
        pl.DataFrame(
            {
                "order_id": ["O1", "O2", "O3", "O4", "O5"],
                "customer_id": ["C1", "C2", "C99", "C1", "C1"],
                "status": ["delivered", "Canceled", "DELIVERED", "weird_state", "shipped"],
                "order_date": [
                    "2024-01-01 00:00:00",
                    "2024-02-01 00:00:00",
                    "2024-03-01 00:00:00",
                    "2024-04-01 00:00:00",
                    None,
                ],
                "approved_at": [None, None, None, None, None],
                "delivered_at": [None, None, None, None, None],
            },
            schema_overrides={
                "approved_at": pl.String,
                "delivered_at": pl.String,
            },
        )
    )
    silver, rejects = silver_orders(bronze, customers)
    assert set(silver["status"].to_list()) == {"delivered", "canceled"}
    assert set(rejects["reject_reason"].unique().to_list()) == {
        "invalid_status",
        "missing_order_date",
        "fk_customer_missing",
    }


def test_silver_order_items_rejects_invalid():
    orders = pl.DataFrame({"order_id": ["O1"]})
    products = pl.DataFrame({"product_id": ["P1"]})
    bronze = _bronze(
        pl.DataFrame(
            {
                "item_id": ["I1", "I2", "I3", "I4", "I5"],
                "order_id": ["O1", "O1", "O99", "O1", "O1"],
                "product_id": ["P1", "P1", "P1", "P99", "P1"],
                "quantity": [1, -1, 1, 1, 1],
                "unit_price": [10.0, 10.0, 10.0, 10.0, None],
                "freight_value": [1.0, 1.0, 1.0, 1.0, 1.0],
            }
        )
    )
    silver, rejects = silver_order_items(bronze, orders, products)
    assert silver["item_id"].to_list() == ["I1"]
    assert set(rejects["reject_reason"].unique().to_list()) == {
        "invalid_quantity",
        "missing_unit_price",
        "fk_order_missing",
        "fk_product_missing",
    }


def test_silver_payments_normalizes_type():
    orders = pl.DataFrame({"order_id": ["O1"]})
    bronze = _bronze(
        pl.DataFrame(
            {
                "payment_id": ["PA1", "PA2", "PA3", "PA4"],
                "order_id": ["O1", "O1", "O1", "O99"],
                "payment_type": ["PIX", "bitcoin", "credit_card", "credit_card"],
                "installments": [1, 1, 3, 1],
                "amount": [100.0, 50.0, -10.0, 200.0],
            }
        )
    )
    silver, rejects = silver_payments(bronze, orders)
    assert silver["payment_type"].to_list() == ["pix"]
    reasons = set(rejects["reject_reason"].unique().to_list())
    assert reasons == {"invalid_payment_type", "invalid_amount", "fk_order_missing"}


def test_silver_reviews_clips_scores_and_filters_fk():
    orders = pl.DataFrame({"order_id": ["O1", "O2"]})
    bronze = _bronze(
        pl.DataFrame(
            {
                "review_id": ["R1", "R2", "R2", "R3", "R4"],
                "order_id": ["O1", "O2", "O2", "O1", "O99"],
                "score": [5, 7, 7, 3, 4],
                "title": ["a", "b", "b", "c", "d"],
                "comment": [None, None, None, "x", "y"],
                "created_at": [
                    "2024-01-01 00:00:00",
                    "2024-01-02 00:00:00",
                    "2024-01-02 00:00:00",
                    "2024-01-03 00:00:00",
                    "2024-01-04 00:00:00",
                ],
            }
        )
    )
    silver, rejects = silver_reviews(bronze, orders)
    assert set(silver["review_id"].to_list()) == {"R1", "R3"}
    assert set(rejects["reject_reason"].unique().to_list()) == {"invalid_score", "fk_order_missing"}


@pytest.mark.parametrize("table_fn", [silver_customers, silver_products])
def test_no_duplicates_in_silver_pk(table_fn):
    if table_fn is silver_customers:
        bronze = _bronze(
            pl.DataFrame(
                {
                    "customer_id": ["C1", "C1"],
                    "customer_name": ["A", "A"],
                    "email": ["a@x.com", "a@x.com"],
                    "city": ["x", "x"],
                    "state": ["SP", "SP"],
                    "created_at": ["2024-01-01 00:00:00", "2024-01-01 00:00:00"],
                }
            )
        )
        pk = "customer_id"
    else:
        bronze = _bronze(
            pl.DataFrame(
                {
                    "product_id": ["P1", "P1"],
                    "product_name": ["a", "a"],
                    "category": ["x", "x"],
                    "price": [10.0, 10.0],
                    "weight_kg": [1.0, 1.0],
                }
            )
        )
        pk = "product_id"

    silver, _ = table_fn(bronze)
    assert silver[pk].n_unique() == silver.height
