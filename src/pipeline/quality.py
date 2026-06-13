from __future__ import annotations

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from pipeline.config import DQ_REPORT_FILENAME, PATHS

logger = logging.getLogger(__name__)

Stage = str

DQ_REPORT_SCHEMA: dict[str, pl.DataType] = {
    "check_name": pl.String,
    "table": pl.String,
    "column": pl.String,
    "records_checked": pl.Int64,
    "records_failed": pl.Int64,
    "pct_failed": pl.Float64,
    "stage": pl.String,
    "executed_at": pl.Datetime(time_zone="UTC"),
}


@dataclass(frozen=True)
class DQCheck:
    check_name: str
    table: str
    column: str | None
    records_checked: int
    records_failed: int
    stage: Stage


def _pct(failed: int, checked: int) -> float:
    if checked <= 0:
        return 0.0
    return round(100.0 * failed / checked, 4)


def null_check(df: pl.DataFrame, column: str, *, table: str, stage: Stage) -> DQCheck:
    failed = int(df.get_column(column).null_count())
    return DQCheck("null_check", table, column, df.height, failed, stage)


def duplicate_check(
    df: pl.DataFrame,
    subset: str | Sequence[str],
    *,
    table: str,
    stage: Stage,
    check_name: str = "duplicate_check",
) -> DQCheck:
    keys = [subset] if isinstance(subset, str) else list(subset)
    unique_count = df.unique(subset=keys).height
    failed = df.height - unique_count
    return DQCheck(check_name, table, ",".join(keys), df.height, failed, stage)


def range_check(
    df: pl.DataFrame,
    column: str,
    *,
    min_value: float,
    max_value: float,
    table: str,
    stage: Stage,
) -> DQCheck:
    non_null = df.filter(pl.col(column).is_not_null())
    failed = non_null.filter(
        ~pl.col(column).is_between(min_value, max_value, closed="both")
    ).height
    return DQCheck("range_check", table, column, non_null.height, failed, stage)


def fk_check(
    child: pl.DataFrame,
    parent: pl.DataFrame,
    *,
    child_column: str,
    parent_column: str,
    table: str,
    stage: Stage,
) -> DQCheck:
    parent_keys = parent.select(pl.col(parent_column).alias(child_column)).unique()
    matched = child.join(parent_keys, on=child_column, how="inner").height
    failed = child.height - matched
    return DQCheck("fk_check", table, child_column, child.height, failed, stage)


def regex_check(
    df: pl.DataFrame,
    column: str,
    pattern: str,
    *,
    table: str,
    stage: Stage,
) -> DQCheck:
    non_null = df.filter(pl.col(column).is_not_null())
    matched = non_null.filter(pl.col(column).str.contains(pattern)).height
    failed = non_null.height - matched
    return DQCheck("regex_check", table, column, non_null.height, failed, stage)


def row_count_check(
    df_in: pl.DataFrame,
    df_out: pl.DataFrame,
    *,
    table: str,
    stage: Stage,
) -> DQCheck:
    delta = df_in.height - df_out.height
    return DQCheck("row_count_check", table, None, df_in.height, delta, stage)


def membership_check(
    df: pl.DataFrame,
    column: str,
    allowed: Iterable[str],
    *,
    table: str,
    stage: Stage,
) -> DQCheck:
    allowed_set = list(allowed)
    non_null = df.filter(pl.col(column).is_not_null())
    failed = non_null.filter(~pl.col(column).is_in(allowed_set)).height
    return DQCheck("membership_check", table, column, non_null.height, failed, stage)


def non_negative_check(
    df: pl.DataFrame,
    column: str,
    *,
    table: str,
    stage: Stage,
) -> DQCheck:
    non_null = df.filter(pl.col(column).is_not_null())
    failed = non_null.filter(pl.col(column) < 0).height
    return DQCheck("non_negative_check", table, column, non_null.height, failed, stage)


class QualityReporter:
    """Acumula DQCheck en memoria y los persiste en `dq_report.parquet` (append)."""

    def __init__(
        self,
        path: Path | None = None,
        executed_at: datetime | None = None,
    ) -> None:
        self.path = path or (PATHS.quality / DQ_REPORT_FILENAME)
        self.executed_at = executed_at or datetime.now(timezone.utc)
        self._buffer: list[DQCheck] = []

    def add(self, check: DQCheck) -> None:
        self._buffer.append(check)

    def add_many(self, checks: Iterable[DQCheck]) -> None:
        self._buffer.extend(checks)

    def to_dataframe(self) -> pl.DataFrame:
        if not self._buffer:
            return pl.DataFrame(schema=DQ_REPORT_SCHEMA)
        rows = {
            "check_name": [c.check_name for c in self._buffer],
            "table": [c.table for c in self._buffer],
            "column": [c.column for c in self._buffer],
            "records_checked": [c.records_checked for c in self._buffer],
            "records_failed": [c.records_failed for c in self._buffer],
            "pct_failed": [_pct(c.records_failed, c.records_checked) for c in self._buffer],
            "stage": [c.stage for c in self._buffer],
            "executed_at": [self.executed_at] * len(self._buffer),
        }
        return pl.DataFrame(rows, schema=DQ_REPORT_SCHEMA)

    def flush(self) -> Path:
        if not self._buffer:
            logger.info("QualityReporter sin entradas, nada que persistir.")
            return self.path

        new_df = self.to_dataframe()
        self.path.parent.mkdir(parents=True, exist_ok=True)

        if self.path.exists():
            existing = pl.read_parquet(self.path)
            combined = pl.concat([existing, new_df], how="vertical_relaxed")
        else:
            combined = new_df

        combined.write_parquet(self.path)
        logger.info(
            "DQ report actualizado en %s (+%d filas, total %d).",
            self.path,
            len(self._buffer),
            combined.height,
        )
        self._buffer.clear()
        return self.path
