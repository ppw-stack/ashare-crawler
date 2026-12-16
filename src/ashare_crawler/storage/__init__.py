"""Parquet and DuckDB storage layer."""

from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore

__all__ = ["DuckDBStore", "ParquetStore"]
