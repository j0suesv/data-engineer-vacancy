from __future__ import annotations

from datetime import datetime

import polars as pl
import pytest

from pipeline.gold import (
    gold_customer_segments,
    gold_monthly_kpis,
    gold_product_performance,
    gold_sales_by_state,
)


@pytest.fixture
def silver_set() -> dict[str, pl.DataFrame]:
    customers = pl.DataFrame(
        {
            "customer_id": ["C1", "C2", "C3"],
            "state": ["SP", "SP", "BA"],
        }
    )
    products = pl.DataFrame(
        {
            "product_id": ["P1", "P2"],
            "product_name": ["A", "B"],
            "category": ["sports", "books"],
        }
    )
    orders = pl.DataFrame(
        {
            "order_id": ["O1", "O2", "O3", "O4"],
            "customer_id": ["C1", "C1", "C2", "C3"],
            "status": ["delivered", "delivered", "delivered", "canceled"],
            "order_date": [
                datetime(2024, 1, 15),
                datetime(2024, 2, 10),
                datetime(2024, 2, 12),
                datetime(2024, 3, 5),
            ],
        }
    )
    items = pl.DataFrame(
        {
            "item_id": ["I1", "I2", "I3", "I4", "I5"],
            "order_id": ["O1", "O2", "O2", "O3", "O4"],
            "product_id": ["P1", "P1", "P2", "P2", "P1"],
            "quantity": [2, 1, 3, 1, 1],
            "unit_price": [100.0, 50.0, 20.0, 200.0, 80.0],
        }
    )
    reviews = pl.DataFrame(
        {
            "review_id": ["R1", "R2", "R3"],
            "order_id": ["O1", "O2", "O3"],
            "score": [5, 4, 3],
            "created_at": [
                datetime(2024, 1, 20),
                datetime(2024, 2, 15),
                datetime(2024, 2, 18),
            ],
        }
    )
    return {
        "customers": customers,
        "products": products,
        "orders": orders,
        "items": items,
        "reviews": reviews,
    }


def test_sales_by_state_aggregates_delivered_only(silver_set):
    out = gold_sales_by_state(silver_set["orders"], silver_set["items"], silver_set["customers"])
    by_state = {row["state"]: row for row in out.iter_rows(named=True)}
    assert "BA" not in by_state  # solo viene de orden cancelada
    assert by_state["SP"]["n_orders"] == 3
    assert by_state["SP"]["revenue"] == pytest.approx(200 + 50 + 60 + 200)
    assert by_state["SP"]["avg_ticket"] == pytest.approx(by_state["SP"]["revenue"] / 3)


def test_product_performance_metrics(silver_set):
    out = gold_product_performance(
        silver_set["items"],
        silver_set["products"],
        silver_set["orders"],
        silver_set["reviews"],
    )
    by_product = {row["product_id"]: row for row in out.iter_rows(named=True)}
    assert by_product["P1"]["units_sold"] == 4
    assert by_product["P2"]["units_sold"] == 4
    assert by_product["P1"]["cancel_rate"] == pytest.approx(1 / 3, abs=1e-3)
    assert by_product["P2"]["cancel_rate"] == 0.0


def test_customer_segments_returns_all_required_columns(silver_set):
    out = gold_customer_segments(silver_set["orders"], silver_set["items"])
    assert set(["customer_id", "recency_days", "frequency", "monetary", "segment"]).issubset(
        set(out.columns)
    )
    assert out["segment"].null_count() == 0
    valid_segments = {"Champions", "Loyal", "At Risk", "Lost"}
    assert set(out["segment"].unique()).issubset(valid_segments)


def test_monthly_kpis_counts_cancellations(silver_set):
    out = gold_monthly_kpis(silver_set["orders"], silver_set["items"], silver_set["reviews"])
    by_month = {row["year_month"]: row for row in out.iter_rows(named=True)}
    assert by_month["2024-03"]["n_cancellations"] == 1
    assert by_month["2024-03"]["revenue"] == 0.0
    assert by_month["2024-01"]["revenue"] == pytest.approx(200.0)
    assert by_month["2024-02"]["n_orders"] == 2


def test_monthly_kpis_no_negative_revenue(silver_set):
    out = gold_monthly_kpis(silver_set["orders"], silver_set["items"], silver_set["reviews"])
    assert (out["revenue"] >= 0).all()
    assert (out["n_orders"] >= 0).all()
    assert (out["n_cancellations"] >= 0).all()


def test_sales_by_state_revenue_equals_sum_over_states(silver_set):
    out = gold_sales_by_state(silver_set["orders"], silver_set["items"], silver_set["customers"])
    total = out["revenue"].sum()
    expected = 200 + 50 + 60 + 200  # los 4 line_items de órdenes delivered de C1/C2
    assert total == pytest.approx(expected)
