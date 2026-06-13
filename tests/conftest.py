from __future__ import annotations

import sys
from pathlib import Path

import polars as pl
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


@pytest.fixture
def isolated_paths(tmp_path: Path, monkeypatch):
    """Redirige todos los `PATHS` del paquete a `tmp_path`. Útil para tests E2E."""
    from pipeline import bronze, config, gold, io_utils, quality, silver

    raw = tmp_path / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    new_paths = config.Paths(
        root=tmp_path,
        raw=raw,
        bronze=tmp_path / "bronze",
        silver=tmp_path / "silver",
        gold=tmp_path / "gold",
        quality=tmp_path / "quality",
    )
    new_paths.ensure()
    for module in (config, io_utils, quality, bronze, silver, gold):
        monkeypatch.setattr(module, "PATHS", new_paths, raising=False)
    return new_paths


@pytest.fixture
def customers_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "customer_id": ["C1", "C2", "C3", "C4", "C4"],
            "email": ["a@x.com", "b@x.com", None, "no-arroba", "c@x.com"],
            "state": ["SP", "BA", "??", "MG", "MG"],
        }
    )


@pytest.fixture
def orders_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "order_id": ["O1", "O2", "O3", "O4"],
            "customer_id": ["C1", "C2", "CX", "C1"],
            "status": ["delivered", "Canceled", "DELIVERED", "processing"],
            "amount": [100.0, -5.0, 50.0, 200.0],
        }
    )


@pytest.fixture
def reviews_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "review_id": ["R1", "R2", "R3", "R4", "R4"],
            "order_id": ["O1", "O2", "O99", "O1", "O1"],
            "score": [5, 0, 3, 7, 7],
        }
    )
