from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT", "./data")).resolve()


@dataclass(frozen=True)
class Paths:
    root: Path
    raw: Path
    bronze: Path
    silver: Path
    gold: Path
    quality: Path

    @classmethod
    def from_env(cls) -> Paths:
        root = _data_root()
        return cls(
            root=root,
            raw=root / "raw",
            bronze=root / "bronze",
            silver=root / "silver",
            gold=root / "gold",
            quality=root / "quality",
        )

    def ensure(self) -> None:
        for p in (self.bronze, self.silver, self.gold, self.quality):
            p.mkdir(parents=True, exist_ok=True)


PATHS = Paths.from_env()

SOURCE_TABLES: tuple[str, ...] = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "reviews",
)

PRIMARY_KEYS: dict[str, str] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "item_id",
    "payments": "payment_id",
    "reviews": "review_id",
}

VALID_ORDER_STATUS: frozenset[str] = frozenset(
    {"processing", "delivered", "canceled", "shipped", "invoiced", "approved", "unavailable"}
)

VALID_PAYMENT_TYPES: frozenset[str] = frozenset(
    {"credit_card", "boleto", "voucher", "debit_card", "pix"}
)

VALID_BRAZIL_STATES: frozenset[str] = frozenset(
    {
        "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA",
        "MT", "MS", "MG", "PA", "PB", "PR", "PE", "PI", "RJ", "RN",
        "RS", "RO", "RR", "SC", "SP", "SE", "TO",
    }
)

SCORE_MIN: int = 1
SCORE_MAX: int = 5

EMAIL_REGEX: str = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

DQ_REPORT_FILENAME: str = "dq_report.parquet"
