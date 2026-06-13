from __future__ import annotations

import sys
from pathlib import Path

import polars as pl
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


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
