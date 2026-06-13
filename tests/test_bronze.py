from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from pipeline.bronze import add_ingest_metadata, ingest_table
from pipeline.quality import QualityReporter


def test_add_ingest_metadata_appends_columns():
    df = pl.DataFrame({"id": [1, 2, 3]})
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    out = add_ingest_metadata(df, source_file="customers.csv", ingested_at=ts)
    assert "_source_file" in out.columns
    assert "_ingested_at" in out.columns
    assert out["_source_file"].unique().to_list() == ["customers.csv"]
    assert out["_ingested_at"][0] == ts
    assert out.height == 3


@pytest.fixture
def raw_csv_factory(tmp_path: Path, monkeypatch):
    from pipeline import config, io_utils

    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    quality_dir = tmp_path / "quality"
    for d in (raw_dir, bronze_dir, quality_dir):
        d.mkdir(parents=True)

    new_paths = config.Paths(
        root=tmp_path,
        raw=raw_dir,
        bronze=bronze_dir,
        silver=tmp_path / "silver",
        gold=tmp_path / "gold",
        quality=quality_dir,
    )
    monkeypatch.setattr(config, "PATHS", new_paths)
    monkeypatch.setattr(io_utils, "PATHS", new_paths)

    def _write(name: str, df: pl.DataFrame) -> None:
        df.write_csv(raw_dir / f"{name}.csv")

    return _write, bronze_dir


def test_ingest_table_writes_parquet_and_reports_checks(raw_csv_factory):
    write_csv, bronze_dir = raw_csv_factory
    write_csv(
        "customers",
        pl.DataFrame(
            {
                "customer_id": ["C1", "C2", "C2"],
                "customer_name": ["A", None, "B"],
                "email": ["a@x.com", "b@x.com", "b@x.com"],
                "city": ["X", "Y", "Z"],
                "state": ["SP", "BA", "MG"],
                "created_at": ["2024-01-01", "2024-01-02", "2024-01-03"],
            }
        ),
    )
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    reporter = QualityReporter(path=bronze_dir / "dq.parquet", executed_at=ts)

    bronze = ingest_table("customers", reporter=reporter, ingested_at=ts)

    assert (bronze_dir / "customers.parquet").exists()
    assert bronze.height == 3
    assert "_source_file" in bronze.columns

    report = reporter.to_dataframe()
    assert (report["check_name"] == "duplicate_check").sum() == 1
    assert (report["check_name"] == "null_check").sum() == 6  # 6 columnas raw
    assert (report["check_name"] == "row_count_check").sum() == 1
    dup_row = report.filter(pl.col("check_name") == "duplicate_check").row(0, named=True)
    assert dup_row["records_failed"] == 1
