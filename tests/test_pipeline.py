"""Integración end-to-end: corre Bronze → Silver → Gold sobre CSVs sintéticos."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl

from pipeline.bronze import run_bronze
from pipeline.config import SOURCE_TABLES
from pipeline.gold import GOLD_TABLES, run_gold
from pipeline.quality import QualityReporter
from pipeline.silver import run_silver


def _write_csv(path: Path, df: pl.DataFrame) -> None:
    df.write_csv(path)


def _seed_raw(raw: Path) -> None:
    _write_csv(
        raw / "customers.csv",
        pl.DataFrame(
            {
                "customer_id": [f"C{i:03d}" for i in range(1, 21)] + ["C001", "CBAD"],
                "customer_name": ["Name"] * 22,
                "email": ["ok@x.com"] * 20 + ["ok@x.com", "no-at"],
                "city": ["X"] * 22,
                "state": ["SP"] * 20 + ["SP", "SP"],
                "created_at": ["2024-01-01 00:00:00"] * 22,
            }
        ),
    )
    _write_csv(
        raw / "products.csv",
        pl.DataFrame(
            {
                "product_id": [f"P{i:03d}" for i in range(1, 6)],
                "product_name": [f"P{i}" for i in range(1, 6)],
                "category": ["sports", "books", None, "food", "beauty"],
                "price": [100.0, 200.0, -5.0, 50.0, 80.0],
                "weight_kg": [1.0, 2.0, 0.5, 1.5, 0.8],
            }
        ),
    )
    _write_csv(
        raw / "orders.csv",
        pl.DataFrame(
            {
                "order_id": [f"O{i:03d}" for i in range(1, 13)],
                "customer_id": [
                    "C001", "C002", "C003", "C004", "C005",
                    "C006", "C007", "C008", "C009", "C010",
                    "CXXX", "C001",
                ],
                "status": [
                    "delivered", "delivered", "DELIVERED", "canceled",
                    "delivered", "shipped", "weird", "delivered",
                    "delivered", "delivered", "delivered", "delivered",
                ],
                "order_date": [
                    "2024-01-10 00:00:00", "2024-01-15 00:00:00",
                    "2024-02-01 00:00:00", "2024-02-10 00:00:00",
                    "2024-02-20 00:00:00", "2024-03-01 00:00:00",
                    "2024-03-05 00:00:00", "2024-03-15 00:00:00",
                    "2024-03-20 00:00:00", "2024-04-01 00:00:00",
                    "2024-04-05 00:00:00", "2024-04-10 00:00:00",
                ],
                "approved_at": ["2024-01-11 00:00:00"] * 12,
                "delivered_at": ["2024-01-20 00:00:00"] * 12,
            }
        ),
    )
    _write_csv(
        raw / "order_items.csv",
        pl.DataFrame(
            {
                "item_id": [f"I{i:03d}" for i in range(1, 13)],
                "order_id": [f"O{i:03d}" for i in range(1, 13)],
                "product_id": ["P001"] * 6 + ["P002"] * 4 + ["P999", "P001"],
                "quantity": [1, 2, 1, 3, 1, 2, 1, 1, 2, 1, 1, 0],
                "unit_price": [100.0] * 12,
                "freight_value": [5.0] * 12,
            }
        ),
    )
    _write_csv(
        raw / "payments.csv",
        pl.DataFrame(
            {
                "payment_id": [f"PA{i:03d}" for i in range(1, 8)],
                "order_id": ["O001", "O002", "O003", "O004", "O005", "OXXX", "O006"],
                "payment_type": ["pix", "boleto", "credit_card", "credit_card", "bitcoin", "pix", "pix"],
                "installments": [1, 1, 3, 1, 1, 1, 1],
                "amount": [100.0, 200.0, 100.0, 300.0, 100.0, 50.0, 200.0],
            }
        ),
    )
    _write_csv(
        raw / "reviews.csv",
        pl.DataFrame(
            {
                "review_id": [f"R{i:03d}" for i in range(1, 8)],
                "order_id": ["O001", "O002", "O003", "OXXX", "O005", "O008", "O009"],
                "score": [5, 4, 3, 5, 9, 4, 5],
                "title": ["a", "b", "c", "d", "e", "f", "g"],
                "comment": [None, None, "ok", "ok", "ok", "ok", "ok"],
                "created_at": ["2024-02-01 00:00:00"] * 7,
            }
        ),
    )


def test_pipeline_end_to_end_produces_all_artifacts(isolated_paths):
    _seed_raw(isolated_paths.raw)

    reporter = QualityReporter(executed_at=datetime(2026, 1, 1).astimezone())
    run_bronze(reporter)
    run_silver(reporter)
    run_gold(reporter)
    reporter.flush()

    for t in SOURCE_TABLES:
        assert (isolated_paths.bronze / f"{t}.parquet").exists()
        assert (isolated_paths.silver / f"{t}.parquet").exists()
        assert (isolated_paths.silver / f"{t}_rejects.parquet").exists()

    for name in GOLD_TABLES:
        assert (isolated_paths.gold / f"{name}.parquet").exists()

    dq = pl.read_parquet(isolated_paths.quality / "dq_report.parquet")
    assert set(dq["stage"].unique()) == {"bronze", "silver", "gold"}


def test_pipeline_rejects_have_reasons_and_no_metadata_in_silver(isolated_paths):
    _seed_raw(isolated_paths.raw)
    reporter = QualityReporter()
    run_bronze(reporter)
    run_silver(reporter)

    for t in SOURCE_TABLES:
        rej = pl.read_parquet(isolated_paths.silver / f"{t}_rejects.parquet")
        if rej.height > 0:
            assert "reject_reason" in rej.columns
            assert rej["reject_reason"].null_count() == 0

        silver = pl.read_parquet(isolated_paths.silver / f"{t}.parquet")
        assert "_source_file" not in silver.columns
        assert "_ingested_at" not in silver.columns


def test_pipeline_row_count_invariant(isolated_paths):
    """Para cada tabla: filas_bronze - filas_silver = filas_rejects + duplicados_eliminados."""
    _seed_raw(isolated_paths.raw)
    reporter = QualityReporter()
    run_bronze(reporter)
    run_silver(reporter)

    for t in SOURCE_TABLES:
        bronze = pl.read_parquet(isolated_paths.bronze / f"{t}.parquet")
        silver = pl.read_parquet(isolated_paths.silver / f"{t}.parquet")
        rejects = pl.read_parquet(isolated_paths.silver / f"{t}_rejects.parquet")
        pk_cols = [
            c for c in ("customer_id", "product_id", "order_id", "item_id", "payment_id", "review_id")
            if c in bronze.columns and bronze.columns.index(c) == 0
        ]
        if pk_cols:
            duplicates = bronze.height - bronze.unique(subset=pk_cols).height
        else:
            duplicates = bronze.height - bronze.unique().height
        assert bronze.height == silver.height + rejects.height + duplicates, t


def test_pipeline_gold_metrics_are_non_negative(isolated_paths):
    _seed_raw(isolated_paths.raw)
    reporter = QualityReporter()
    run_bronze(reporter)
    run_silver(reporter)
    run_gold(reporter)

    sales = pl.read_parquet(isolated_paths.gold / "gold_sales_by_state.parquet")
    assert (sales["revenue"] >= 0).all()
    assert (sales["avg_ticket"] >= 0).all()

    perf = pl.read_parquet(isolated_paths.gold / "gold_product_performance.parquet")
    assert (perf["revenue"] >= 0).all()
    assert (perf["units_sold"] >= 0).all()
    assert (perf["cancel_rate"].is_between(0, 1)).all()
