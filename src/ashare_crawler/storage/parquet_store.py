"""Partitioned Parquet storage with idempotent upsert/deduplication."""

import threading
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_crawler.models.market import AdjFactor, KlineBar

_KLINE_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("period", pa.string()),
        ("adjust", pa.string()),
        ("trade_date", pa.date32()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("amount", pa.float64()),
        ("amplitude", pa.float64()),
        ("pct_change", pa.float64()),
        ("change_amount", pa.float64()),
        ("turnover_rate", pa.float64()),
        ("source", pa.string()),
    ]
)

_ADJ_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("ex_date", pa.date32()),
        ("qfq_factor", pa.float64()),
        ("hfq_factor", pa.float64()),
        ("source", pa.string()),
    ]
)


def _atomic_write_table(table: pa.Table, target_path: Path) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp_path, compression="zstd")
    tmp_path.replace(target_path)


def _fill_derived_bar_fields(rows: list[dict[str, Any]]) -> None:
    """Fill missing change_amount, pct_change, and amplitude from previous close."""
    prev_key: tuple[object, object] | None = None
    prev_close: float | None = None
    for row in rows:
        cur_key = (row["symbol"], row["adjust"])
        close_val = float(row["close"])
        high_val = float(row["high"])
        low_val = float(row["low"])

        if prev_key == cur_key and prev_close is not None and prev_close > 0:
            if row["change_amount"] is None:
                row["change_amount"] = round(close_val - prev_close, 4)
            if row["pct_change"] is None:
                row["pct_change"] = round((close_val - prev_close) / prev_close * 100.0, 2)
            if row["amplitude"] is None:
                row["amplitude"] = round((high_val - low_val) / prev_close * 100.0, 2)

        prev_key = cur_key
        prev_close = close_val


class ParquetStore:
    """Manages Hive-partitioned Parquet files for K-lines and adjustment factors."""

    def __init__(self, parquet_dir: Path) -> None:
        self.parquet_dir = parquet_dir
        self.kline_dir = parquet_dir / "kline"
        self.adj_dir = parquet_dir / "adj_factor"
        self._lock = threading.RLock()
        self.kline_dir.mkdir(parents=True, exist_ok=True)
        self.adj_dir.mkdir(parents=True, exist_ok=True)

    def has_klines(self) -> bool:
        """Return True if at least one K-line Parquet file exists."""
        return any(self.kline_dir.rglob("*.parquet"))

    def kline_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet with hive partitioning."""
        return str(self.kline_dir / "**" / "*.parquet")

    def _write_partition(self, part_path: Path, rows: list[dict[str, Any]]) -> None:
        rows.sort(key=lambda r: (str(r["symbol"]), str(r["adjust"]), r["trade_date"]))
        _fill_derived_bar_fields(rows)
        table = pa.Table.from_pylist(rows, schema=_KLINE_SCHEMA)
        _atomic_write_table(table, part_path)

    def _migrate_legacy_partition(self, period_val: str, year: int) -> None:
        """Split a legacy `(period, year)` partition into per-adjust partitions."""
        legacy_path = self.kline_dir / f"period={period_val}" / f"year={year}" / "data.parquet"
        if not legacy_path.exists():
            return
        legacy_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in pq.read_table(legacy_path).to_pylist():
            legacy_rows[str(row["adjust"])].append(row)

        for adjust_val, adjust_rows in legacy_rows.items():
            part_path = (
                self.kline_dir
                / f"period={period_val}"
                / f"year={year}"
                / f"adjust={adjust_val}"
                / "data.parquet"
            )
            merged: dict[tuple[str, str, str, object], dict[str, Any]] = {}
            if part_path.exists():
                for row in pq.read_table(part_path).to_pylist():
                    key = (row["symbol"], row["period"], row["adjust"], row["trade_date"])
                    merged[key] = row
            for row in adjust_rows:
                key = (row["symbol"], row["period"], row["adjust"], row["trade_date"])
                merged[key] = row
            self._write_partition(part_path, list(merged.values()))
        legacy_path.unlink()

    def save_klines(self, bars: list[KlineBar]) -> int:
        """Upsert K-line bars into `(period, year, adjust)` Parquet partitions."""
        if not bars:
            return 0

        grouped: dict[tuple[str, int, str], list[KlineBar]] = defaultdict(list)
        for bar in bars:
            grouped[(bar.period.value, bar.trade_date.year, bar.adjust.value)].append(bar)

        with self._lock:
            for period_val, year in {(period_val, year) for period_val, year, _ in grouped}:
                self._migrate_legacy_partition(period_val, year)

            written = 0
            for (period_val, year, adjust_val), group in grouped.items():
                # Keep full columns in file body for direct inspection; querying via glob without
                # hive_partitioning avoids partition-column schema conflicts.
                part_path = (
                    self.kline_dir
                    / f"period={period_val}"
                    / f"year={year}"
                    / f"adjust={adjust_val}"
                    / "data.parquet"
                )

                merged: dict[tuple[str, str, str, object], dict[str, Any]] = {}
                if part_path.exists():
                    existing_tbl = pq.read_table(part_path)
                    for row in existing_tbl.to_pylist():
                        key = (row["symbol"], row["period"], row["adjust"], row["trade_date"])
                        merged[key] = row

                for bar in group:
                    key = (bar.symbol, bar.period.value, bar.adjust.value, bar.trade_date)
                    merged[key] = {
                        "symbol": bar.symbol,
                        "period": bar.period.value,
                        "adjust": bar.adjust.value,
                        "trade_date": bar.trade_date,
                        "open": bar.open,
                        "high": bar.high,
                        "low": bar.low,
                        "close": bar.close,
                        "volume": bar.volume,
                        "amount": bar.amount,
                        "amplitude": bar.amplitude,
                        "pct_change": bar.pct_change,
                        "change_amount": bar.change_amount,
                        "turnover_rate": bar.turnover_rate,
                        "source": bar.source,
                    }
                    written += 1

                self._write_partition(part_path, list(merged.values()))

            return written

    def save_adj_factors(self, factors: list[AdjFactor]) -> int:
        """Upsert adjustment factors into Parquet."""
        if not factors:
            return 0

        part_path = self.adj_dir / "adj_factor.parquet"
        with self._lock:
            merged: dict[tuple[str, object], dict[str, object]] = {}
            if part_path.exists():
                existing_tbl = pq.read_table(part_path)
                for row in existing_tbl.to_pylist():
                    merged[(row["symbol"], row["ex_date"])] = row

            for f in factors:
                merged[(f.symbol, f.ex_date)] = {
                    "symbol": f.symbol,
                    "ex_date": f.ex_date,
                    "qfq_factor": f.qfq_factor,
                    "hfq_factor": f.hfq_factor,
                    "source": f.source,
                }

            rows = sorted(merged.values(), key=lambda r: (str(r["symbol"]), r["ex_date"]))
            table = pa.Table.from_pylist(rows, schema=_ADJ_SCHEMA)
            _atomic_write_table(table, part_path)
            return len(factors)
