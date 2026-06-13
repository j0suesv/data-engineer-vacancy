from __future__ import annotations

import logging
from pathlib import Path
from typing import Literal

import polars as pl

from pipeline.config import PATHS

logger = logging.getLogger(__name__)

Layer = Literal["bronze", "silver", "gold", "quality"]


def read_raw_csv(name: str) -> pl.DataFrame:
    path = PATHS.raw / f"{name}.csv"
    logger.info("Leyendo raw csv: %s", path)
    return pl.read_csv(path, infer_schema_length=10_000, try_parse_dates=False)


def _layer_dir(layer: Layer) -> Path:
    return {
        "bronze": PATHS.bronze,
        "silver": PATHS.silver,
        "gold": PATHS.gold,
        "quality": PATHS.quality,
    }[layer]


def write_parquet(df: pl.DataFrame, layer: Layer, name: str) -> Path:
    target = _layer_dir(layer) / f"{name}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(target)
    logger.info("Escrito %s (%d filas)", target, df.height)
    return target


def read_parquet(layer: Layer, name: str) -> pl.DataFrame:
    return pl.read_parquet(_layer_dir(layer) / f"{name}.parquet")
