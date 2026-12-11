"""수집 원본 표 행 모양."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, ClassVar


@dataclass(slots=True)
class BaseRecord:
    """테이블 row 공통."""

    schema_name: ClassVar[str] = "source"

    @property
    def table_name(self) -> str:
        raise NotImplementedError

    @classmethod
    def column_types(cls) -> list[tuple[str, str]]:
        return []

    def to_dict(self, *, exclude_none: bool = True) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in asdict(self).items():
            if exclude_none and value is None:
                continue
            out[key] = value
        return out


@dataclass(slots=True)
class SourceStockPrice(BaseRecord):
    """``source.stock_price``"""

    base_dt: str
    stock_code: str
    stock_name: str | None = None
    market_name: str | None = None
    close_price: str | None = None
    open_price: str | None = None
    high_price: str | None = None
    low_price: str | None = None
    trade_volume: str | None = None
    trade_value: str | None = None
    change_rate: str | None = None
    market_cap: str | None = None
    listed_shares: str | None = None
    collected_at: str | None = None

    schema_name: ClassVar[str] = "source"

    @property
    def table_name(self) -> str:
        return "stock_price"

    @classmethod
    def column_types(cls) -> list[tuple[str, str]]:
        return [
            ("base_dt", "TEXT"),
            ("stock_code", "TEXT"),
            ("stock_name", "TEXT"),
            ("market_name", "TEXT"),
            ("close_price", "TEXT"),
            ("open_price", "TEXT"),
            ("high_price", "TEXT"),
            ("low_price", "TEXT"),
            ("trade_volume", "TEXT"),
            ("trade_value", "TEXT"),
            ("change_rate", "TEXT"),
            ("market_cap", "TEXT"),
            ("listed_shares", "TEXT"),
            ("collected_at", "TEXT"),
        ]


STOCK_PRICE_TABLE = "stock_price"
STOCK_PRICE_COLUMN_TYPES = SourceStockPrice.column_types()
