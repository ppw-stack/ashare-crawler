"""Read-side service for persisted ELTDX shortline snapshots."""

from __future__ import annotations

from datetime import date
from typing import Any

from ashare_crawler.storage.duckdb_store import DuckDBStore


class ShortlineService:
    """Service exposing shortline sentiment, limit-up ladder, and theme strength queries."""

    def __init__(self, duckdb_store: DuckDBStore) -> None:
        self.duckdb_store = duckdb_store

    def get_overview(self, trade_date: date | None = None) -> dict[str, Any]:
        """Return the shortline overview for ``trade_date``, defaulting to the latest day."""
        return self.duckdb_store.query_shortline_overview(trade_date=trade_date)
