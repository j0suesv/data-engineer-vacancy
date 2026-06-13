from __future__ import annotations

import logging
from datetime import datetime, timezone

import polars as pl

from pipeline.config import PATHS, PRIMARY_KEYS, SOURCE_TABLES
from pipeline.io_utils import read_raw_csv, write_parquet
from pipeline.quality import (
    QualityReporter,
    duplicate_check,
    null_check,
    row_count_check,
)

logger = logging.getLogger(__name__)

STAGE = "bronze"


def add_ingest_metadata(
    df: pl.DataFrame,
    *,
    source_file: str,
    ingested_at: datetime,
) -> pl.DataFrame:
    return df.with_columns(
        pl.lit(source_file).alias("_source_file"),
        pl.lit(ingested_at).alias("_ingested_at"),
    )


def ingest_table(
    table: str,
    *,
    reporter: QualityReporter,
    ingested_at: datetime,
) -> pl.DataFrame:
    raw = read_raw_csv(table)
    bronze = add_ingest_metadata(
        raw, source_file=f"{table}.csv", ingested_at=ingested_at
    )

    reporter.add(row_count_check(raw, bronze, table=table, stage=STAGE))

    for column in raw.columns:
        reporter.add(null_check(raw, column, table=table, stage=STAGE))

    pk = PRIMARY_KEYS.get(table)
    if pk is not None:
        reporter.add(duplicate_check(raw, pk, table=table, stage=STAGE))

    write_parquet(bronze, "bronze", table)
    logger.info("[bronze] %s ingerido (%d filas).", table, bronze.height)
    return bronze


def run_bronze(reporter: QualityReporter | None = None) -> QualityReporter:
    PATHS.ensure()
    reporter = reporter or QualityReporter()
    ingested_at = reporter.executed_at or datetime.now(timezone.utc)

    for table in SOURCE_TABLES:
        ingest_table(table, reporter=reporter, ingested_at=ingested_at)

    return reporter
