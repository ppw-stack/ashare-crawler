"""Partitioned Parquet storage with idempotent upsert/deduplication."""

import threading
import zlib
from collections import defaultdict
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_crawler.models.market import (
    AdjFactor,
    AdjustType,
    AuctionTick,
    IntradayBar,
    KlineBar,
    KlinePeriod,
)

_KLINE_ROW_GROUP_SIZE = 50_000
_CYQ_NUM_BUCKETS = 16


def cyq_bucket(symbol: str) -> str:
    """Deterministic 2-digit bucket id (`00`..`15`) for partitioning CYQ Parquet files."""
    return f"{zlib.crc32(symbol.encode('utf-8')) % _CYQ_NUM_BUCKETS:02d}"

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

_INTRADAY_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("trade_date", pa.date32()),
        ("trade_time", pa.string()),
        ("price", pa.float64()),
        ("avg_price", pa.float64()),
        ("prev_close", pa.float64()),
        ("volume", pa.float64()),
        ("amount", pa.float64()),
        ("pct_change", pa.float64()),
        ("source", pa.string()),
    ]
)

_INDICATOR_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("period", pa.string()),
        ("adjust", pa.string()),
        ("trade_date", pa.date32()),
        ("macd_dif", pa.float64()),
        ("macd_dea", pa.float64()),
        ("macd_hist", pa.float64()),
        ("kdj_k", pa.float64()),
        ("kdj_d", pa.float64()),
        ("kdj_j", pa.float64()),
        ("rsi6", pa.float64()),
        ("rsi12", pa.float64()),
        ("rsi24", pa.float64()),
        ("boll_upper", pa.float64()),
        ("boll_mid", pa.float64()),
        ("boll_lower", pa.float64()),
    ]
)

_CYQ_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("adjust", pa.string()),
        ("trade_date", pa.date32()),
        ("close", pa.float64()),
        ("benefit_part", pa.float64()),
        ("avg_cost", pa.float64()),
        ("cost_90_low", pa.float64()),
        ("cost_90_high", pa.float64()),
        ("concentration_90", pa.float64()),
        ("cost_70_low", pa.float64()),
        ("cost_70_high", pa.float64()),
        ("concentration_70", pa.float64()),
        ("distribution_json", pa.string()),
        ("total_input_bars", pa.int64()),
        ("valid_turnover_bars", pa.int64()),
        ("missing_turnover_bars", pa.int64()),
        ("turnover_coverage", pa.float64()),
        ("updated_at", pa.timestamp("us")),
    ]
)

_CYQ_COLUMNS = tuple(field.name for field in _CYQ_SCHEMA)

_AUCTION_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("trade_date", pa.date32()),
        ("trade_time", pa.string()),
        ("price", pa.float64()),
        ("prev_close", pa.float64()),
        ("volume", pa.float64()),
        ("amount", pa.float64()),
        ("deal_count", pa.int64()),
        ("bs_flag", pa.string()),
        ("pct_change", pa.float64()),
        ("source", pa.string()),
    ]
)


def _atomic_write_table(
    table: pa.Table,
    target_path: Path,
    *,
    row_group_size: int | None = None,
) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp_path, compression="zstd", row_group_size=row_group_size)
    tmp_path.replace(target_path)


def _fill_derived_bar_fields(
    rows: list[dict[str, Any]],
    prior_closes: dict[tuple[str, str], float] | None = None,
) -> None:
    """Fill missing change_amount, pct_change, and amplitude from previous close.

    When ``prior_closes`` is provided, the first bar of each ``(symbol, adjust)``
    series in the partition seeds its ``prev_close`` from the prior year's final bar.
    """
    prev_key: tuple[object, object] | None = None
    prev_close: float | None = None
    for row in rows:
        cur_key = (row["symbol"], row["adjust"])
        close_val = float(row["close"])
        high_val = float(row["high"])
        low_val = float(row["low"])

        ref_close: float | None = None
        if prev_key == cur_key:
            ref_close = prev_close
        elif prior_closes is not None:
            ref_close = prior_closes.get((str(row["symbol"]), str(row["adjust"])))

        if ref_close is not None and ref_close > 0:
            if row["change_amount"] is None:
                row["change_amount"] = round(close_val - ref_close, 4)
            if row["pct_change"] is None:
                row["pct_change"] = round((close_val - ref_close) / ref_close * 100.0, 2)
            if row["amplitude"] is None:
                row["amplitude"] = round((high_val - low_val) / ref_close * 100.0, 2)

        prev_key = cur_key
        prev_close = close_val


class ParquetStore:
    """Manages Hive-partitioned Parquet files for K-lines and adjustment factors."""

    def __init__(self, parquet_dir: Path) -> None:
        self.parquet_dir = parquet_dir
        self.kline_dir = parquet_dir / "kline"
        self.adj_dir = parquet_dir / "adj_factor"
        self.intraday_dir = parquet_dir / "intraday"
        self.indicators_dir = parquet_dir / "indicators"
        self.cyq_dir = parquet_dir / "cyq"
        self.auction_dir = parquet_dir / "auction"
        self._lock = threading.RLock()
        self._row_count_cache: dict[str, tuple[int, int, int]] = {}
        self._intraday_row_count_cache: dict[str, tuple[int, int, int]] = {}
        self._indicator_row_count_cache: dict[str, tuple[int, int, int]] = {}
        self._cyq_row_count_cache: dict[str, tuple[int, int, int]] = {}
        self._auction_row_count_cache: dict[str, tuple[int, int, int]] = {}
        self.kline_dir.mkdir(parents=True, exist_ok=True)
        self.adj_dir.mkdir(parents=True, exist_ok=True)
        self.intraday_dir.mkdir(parents=True, exist_ok=True)
        self.indicators_dir.mkdir(parents=True, exist_ok=True)
        self.cyq_dir.mkdir(parents=True, exist_ok=True)
        self.auction_dir.mkdir(parents=True, exist_ok=True)

    def has_klines(self) -> bool:
        """Return True if at least one K-line Parquet file exists."""
        return any(self.kline_dir.rglob("*.parquet"))

    def has_intraday(self) -> bool:
        """Return True if at least one intraday Parquet file exists."""
        return any(self.intraday_dir.rglob("*.parquet"))

    def has_indicators(self) -> bool:
        """Return True if at least one technical indicator Parquet file exists."""
        return any(self.indicators_dir.rglob("*.parquet"))

    def has_cyq(self) -> bool:
        """Return True if at least one CYQ Parquet file exists."""
        return any(self.cyq_dir.rglob("*.parquet"))

    def has_auction(self) -> bool:
        """Return True if at least one pre-market auction Parquet file exists."""
        return any(self.auction_dir.rglob("*.parquet"))

    def kline_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet with hive partitioning."""
        return str(self.kline_dir / "**" / "*.parquet")

    def intraday_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet over intraday partitions."""
        return str(self.intraday_dir / "**" / "*.parquet")

    def indicators_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet over indicator partitions."""
        return str(self.indicators_dir / "**" / "*.parquet")

    def cyq_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet over CYQ partitions."""
        return str(self.cyq_dir / "**" / "*.parquet")

    def auction_glob(self) -> str:
        """Return glob pattern for DuckDB read_parquet over pre-market auction partitions."""
        return str(self.auction_dir / "**" / "*.parquet")

    def intraday_files(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[Path]:
        """Return sorted intraday Parquet file paths matching the given date range."""
        if not self.intraday_dir.exists():
            return []

        matched: list[tuple[date, Path]] = []
        for d_dir in self.intraday_dir.glob("date=*"):
            if not d_dir.is_dir():
                continue
            date_str = d_dir.name.removeprefix("date=")
            try:
                dt_val = date.fromisoformat(date_str)
            except ValueError:
                continue
            if start_date is not None and dt_val < start_date:
                continue
            if end_date is not None and dt_val > end_date:
                continue
            part_file = d_dir / "data.parquet"
            if part_file.is_file():
                matched.append((dt_val, part_file))

        matched.sort(key=lambda item: item[0])
        return [p for _, p in matched]

    def count_intraday_rows(self) -> int:
        """Return total intraday row count using Parquet footer metadata with mtime+size cache."""
        if not self.intraday_dir.exists():
            return 0
        total = 0
        seen: set[str] = set()
        for path in self.intraday_dir.rglob("*.parquet"):
            if not path.is_file():
                continue
            key = str(path)
            seen.add(key)
            try:
                st = path.stat()
            except OSError:
                continue
            cached = self._intraday_row_count_cache.get(key)
            if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                total += cached[2]
                continue
            try:
                num_rows = int(pq.read_metadata(path).num_rows)
            except Exception:
                continue
            self._intraday_row_count_cache[key] = (st.st_mtime_ns, st.st_size, num_rows)
            total += num_rows

        if len(self._intraday_row_count_cache) > len(seen):
            for stale_key in list(self._intraday_row_count_cache.keys()):
                if stale_key not in seen:
                    self._intraday_row_count_cache.pop(stale_key, None)
        return total

    def kline_files(
        self,
        period: KlinePeriod | None = None,
        adjust: AdjustType | None = None,
        start_year: int | None = None,
        end_year: int | None = None,
    ) -> list[Path]:
        """Return sorted K-line Parquet file paths matching the given partition filters."""
        if not self.kline_dir.exists():
            return []

        if period is not None:
            period_dirs = [self.kline_dir / f"period={period.value}"]
        else:
            period_dirs = sorted(self.kline_dir.glob("period=*"))

        matched: list[tuple[int, Path]] = []
        for p_dir in period_dirs:
            if not p_dir.is_dir():
                continue
            for y_dir in p_dir.glob("year=*"):
                if not y_dir.is_dir():
                    continue
                year_str = y_dir.name.removeprefix("year=")
                try:
                    year_val = int(year_str)
                except ValueError:
                    continue
                if start_year is not None and year_val < start_year:
                    continue
                if end_year is not None and year_val > end_year:
                    continue

                if adjust is not None:
                    adj_file = y_dir / f"adjust={adjust.value}" / "data.parquet"
                    if adj_file.is_file():
                        matched.append((year_val, adj_file))
                    # Include legacy un-split partition if present
                    legacy_file = y_dir / "data.parquet"
                    if legacy_file.is_file():
                        matched.append((year_val, legacy_file))
                else:
                    for f in sorted(y_dir.rglob("*.parquet")):
                        if f.is_file():
                            matched.append((year_val, f))

        matched.sort(key=lambda item: (item[0], str(item[1])))
        return [p for _, p in matched]

    def count_kline_rows(self) -> int:
        """Return total K-line row count using Parquet footer metadata with mtime+size cache."""
        if not self.kline_dir.exists():
            return 0
        total = 0
        seen: set[str] = set()
        for path in self.kline_dir.rglob("*.parquet"):
            if not path.is_file():
                continue
            key = str(path)
            seen.add(key)
            try:
                st = path.stat()
            except OSError:
                continue
            cached = self._row_count_cache.get(key)
            if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                total += cached[2]
                continue
            try:
                num_rows = int(pq.read_metadata(path).num_rows)
            except Exception:
                continue
            self._row_count_cache[key] = (st.st_mtime_ns, st.st_size, num_rows)
            total += num_rows

        # Prune removed files from cache
        if len(self._row_count_cache) > len(seen):
            for stale_key in list(self._row_count_cache.keys()):
                if stale_key not in seen:
                    self._row_count_cache.pop(stale_key, None)
        return total

    def _load_prior_year_closes(
        self, period_val: str, year: int, adjust_val: str
    ) -> dict[tuple[str, str], float]:
        """Return each `(symbol, adjust)`'s final close price from `year - 1`."""
        prev_part = (
            self.kline_dir
            / f"period={period_val}"
            / f"year={year - 1}"
            / f"adjust={adjust_val}"
            / "data.parquet"
        )
        if not prev_part.exists():
            prev_part = self.kline_dir / f"period={period_val}" / f"year={year - 1}" / "data.parquet"
            if not prev_part.exists():
                return {}
        tbl = pq.read_table(prev_part, columns=["symbol", "adjust", "trade_date", "close"])
        latest: dict[tuple[str, str], tuple[date, float]] = {}
        for row in tbl.to_pylist():
            key = (str(row["symbol"]), str(row["adjust"]))
            dt = row["trade_date"]
            prev = latest.get(key)
            if prev is None or dt > prev[0]:
                latest[key] = (dt, float(row["close"]))
        return {k: v[1] for k, v in latest.items()}

    def _write_partition(
        self,
        part_path: Path,
        rows: list[dict[str, Any]],
        period_val: str | None = None,
        year: int | None = None,
        adjust_val: str | None = None,
    ) -> None:
        rows.sort(key=lambda r: (str(r["symbol"]), str(r["adjust"]), r["trade_date"]))
        prior_closes: dict[tuple[str, str], float] | None = None
        if period_val is not None and year is not None and adjust_val is not None:
            needs_prior = False
            seen_keys: set[tuple[str, str]] = set()
            for r in rows:
                k = (str(r["symbol"]), str(r["adjust"]))
                if k in seen_keys:
                    continue
                seen_keys.add(k)
                if r["change_amount"] is None or r["pct_change"] is None or r["amplitude"] is None:
                    needs_prior = True
                    break
            if needs_prior:
                prior_closes = self._load_prior_year_closes(period_val, year, adjust_val)
        _fill_derived_bar_fields(rows, prior_closes=prior_closes)
        table = pa.Table.from_pylist(rows, schema=_KLINE_SCHEMA)
        _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)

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
            for (period_val, year, adjust_val), group in sorted(grouped.items()):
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

                self._write_partition(
                    part_path,
                    list(merged.values()),
                    period_val=period_val,
                    year=year,
                    adjust_val=adjust_val,
                )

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

    def save_intraday(self, bars: list[IntradayBar]) -> int:
        """Upsert 1-minute intraday bars into per-day (`date=YYYY-MM-DD`) Parquet partitions."""
        if not bars:
            return 0

        grouped: dict[date, list[IntradayBar]] = defaultdict(list)
        for bar in bars:
            grouped[bar.trade_date].append(bar)

        with self._lock:
            written = 0
            for trade_dt, group in grouped.items():
                part_path = self.intraday_dir / f"date={trade_dt.isoformat()}" / "data.parquet"
                merged: dict[tuple[str, date, str], dict[str, Any]] = {}
                if part_path.exists():
                    existing_tbl = pq.read_table(part_path)
                    for row in existing_tbl.to_pylist():
                        key = (str(row["symbol"]), row["trade_date"], str(row["trade_time"]))
                        merged[key] = row

                for bar in group:
                    key = (bar.symbol, bar.trade_date, bar.trade_time)
                    merged[key] = {
                        "symbol": bar.symbol,
                        "trade_date": bar.trade_date,
                        "trade_time": bar.trade_time,
                        "price": bar.price,
                        "avg_price": bar.avg_price,
                        "prev_close": bar.prev_close,
                        "volume": bar.volume,
                        "amount": bar.amount,
                        "pct_change": bar.pct_change,
                        "source": bar.source,
                    }
                    written += 1

                rows = sorted(
                    merged.values(),
                    key=lambda r: (str(r["symbol"]), r["trade_date"], str(r["trade_time"])),
                )
                table = pa.Table.from_pylist(rows, schema=_INTRADAY_SCHEMA)
                _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)

            return written

    def indicator_files(
        self,
        period: KlinePeriod | None = None,
        adjust: AdjustType | None = None,
        start_year: int | None = None,
        end_year: int | None = None,
    ) -> list[Path]:
        """Return sorted indicator Parquet file paths matching the given partition filters."""
        if not self.indicators_dir.exists():
            return []

        if period is not None:
            period_dirs = [self.indicators_dir / f"period={period.value}"]
        else:
            period_dirs = sorted(self.indicators_dir.glob("period=*"))

        matched: list[tuple[int, Path]] = []
        for p_dir in period_dirs:
            if not p_dir.is_dir():
                continue
            for y_dir in p_dir.glob("year=*"):
                if not y_dir.is_dir():
                    continue
                year_str = y_dir.name.removeprefix("year=")
                try:
                    year_val = int(year_str)
                except ValueError:
                    continue
                if start_year is not None and year_val < start_year:
                    continue
                if end_year is not None and year_val > end_year:
                    continue

                if adjust is not None:
                    adj_file = y_dir / f"adjust={adjust.value}" / "data.parquet"
                    if adj_file.is_file():
                        matched.append((year_val, adj_file))
                else:
                    for f in sorted(y_dir.rglob("*.parquet")):
                        if f.is_file():
                            matched.append((year_val, f))

        matched.sort(key=lambda item: (item[0], str(item[1])))
        return [p for _, p in matched]

    def count_indicator_rows(self) -> int:
        """Return total indicator row count using Parquet footer metadata with mtime+size cache."""
        if not self.indicators_dir.exists():
            return 0
        total = 0
        seen: set[str] = set()
        for path in self.indicators_dir.rglob("*.parquet"):
            if not path.is_file():
                continue
            key = str(path)
            seen.add(key)
            try:
                st = path.stat()
            except OSError:
                continue
            cached = self._indicator_row_count_cache.get(key)
            if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                total += cached[2]
                continue
            try:
                num_rows = int(pq.read_metadata(path).num_rows)
            except Exception:
                continue
            self._indicator_row_count_cache[key] = (st.st_mtime_ns, st.st_size, num_rows)
            total += num_rows

        if len(self._indicator_row_count_cache) > len(seen):
            for stale_key in list(self._indicator_row_count_cache.keys()):
                if stale_key not in seen:
                    self._indicator_row_count_cache.pop(stale_key, None)
        return total

    def save_indicators(
        self,
        rows: list[dict[str, Any]],
        *,
        replace_partitions: bool = False,
    ) -> int:
        """Upsert precomputed technical indicator rows into `(period, year, adjust)` Parquet partitions."""
        if not rows:
            return 0

        grouped: dict[tuple[str, int, str], list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            dt = row["trade_date"]
            grouped[(str(row["period"]), dt.year, str(row["adjust"]))].append(row)

        with self._lock:
            written = 0
            for (period_val, year, adjust_val), group in sorted(grouped.items()):
                part_path = (
                    self.indicators_dir
                    / f"period={period_val}"
                    / f"year={year}"
                    / f"adjust={adjust_val}"
                    / "data.parquet"
                )
                merged: dict[tuple[str, str, str, object], dict[str, Any]] = {}
                if not replace_partitions and part_path.exists():
                    existing_tbl = pq.read_table(part_path)
                    for existing in existing_tbl.to_pylist():
                        key = (
                            str(existing["symbol"]),
                            str(existing["period"]),
                            str(existing["adjust"]),
                            existing["trade_date"],
                        )
                        merged[key] = existing

                for row in group:
                    key = (
                        str(row["symbol"]),
                        str(row["period"]),
                        str(row["adjust"]),
                        row["trade_date"],
                    )
                    merged[key] = row
                    written += 1

                sorted_rows = sorted(
                    merged.values(),
                    key=lambda r: (str(r["symbol"]), str(r["adjust"]), r["trade_date"]),
                )
                table = pa.Table.from_pylist(sorted_rows, schema=_INDICATOR_SCHEMA)
                _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)

            return written

    def replace_indicator_partition(
        self,
        period_val: str,
        year: int,
        adjust_val: str,
        columns: dict[str, list[Any]],
    ) -> int:
        """Atomically replace a single `(period, year, adjust)` indicator Parquet partition."""
        row_count = len(columns.get("symbol", []))
        if row_count == 0:
            return 0
        part_path = (
            self.indicators_dir
            / f"period={period_val}"
            / f"year={year}"
            / f"adjust={adjust_val}"
            / "data.parquet"
        )
        with self._lock:
            table = pa.Table.from_pydict(columns, schema=_INDICATOR_SCHEMA)
            _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)
        return row_count

    def cyq_files(
        self,
        adjust: AdjustType | None = None,
        symbol: str | None = None,
        start_year: int | None = None,
        end_year: int | None = None,
    ) -> list[Path]:
        """Return sorted CYQ Parquet file paths matching the given partition filters."""
        if not self.cyq_dir.exists():
            return []

        bucket_val = cyq_bucket(symbol) if symbol is not None else None
        matched: list[tuple[int, Path]] = []
        for y_dir in self.cyq_dir.glob("year=*"):
            if not y_dir.is_dir():
                continue
            year_str = y_dir.name.removeprefix("year=")
            try:
                year_val = int(year_str)
            except ValueError:
                continue
            if start_year is not None and year_val < start_year:
                continue
            if end_year is not None and year_val > end_year:
                continue

            if adjust is not None:
                adj_dirs = [y_dir / f"adjust={adjust.value}"]
            else:
                adj_dirs = sorted(y_dir.glob("adjust=*"))

            for a_dir in adj_dirs:
                if not a_dir.is_dir():
                    continue
                if bucket_val is not None:
                    b_file = a_dir / f"bucket={bucket_val}" / "data.parquet"
                    if b_file.is_file():
                        matched.append((year_val, b_file))
                else:
                    for f in sorted(a_dir.rglob("*.parquet")):
                        if f.is_file():
                            matched.append((year_val, f))

        matched.sort(key=lambda item: (item[0], str(item[1])))
        return [p for _, p in matched]

    def count_cyq_rows(self) -> int:
        """Return total CYQ row count using Parquet footer metadata with mtime+size cache."""
        if not self.cyq_dir.exists():
            return 0
        total = 0
        seen: set[str] = set()
        for path in self.cyq_dir.rglob("*.parquet"):
            if not path.is_file():
                continue
            key = str(path)
            seen.add(key)
            try:
                st = path.stat()
            except OSError:
                continue
            cached = self._cyq_row_count_cache.get(key)
            if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                total += cached[2]
                continue
            try:
                num_rows = int(pq.read_metadata(path).num_rows)
            except Exception:
                continue
            self._cyq_row_count_cache[key] = (st.st_mtime_ns, st.st_size, num_rows)
            total += num_rows

        if len(self._cyq_row_count_cache) > len(seen):
            for stale_key in list(self._cyq_row_count_cache.keys()):
                if stale_key not in seen:
                    self._cyq_row_count_cache.pop(stale_key, None)
        return total

    def save_cyq_rows(self, rows: Sequence[tuple[Any, ...]]) -> int:
        """Upsert precomputed CYQ row tuples into `(year, adjust, bucket)` Parquet partitions."""
        if not rows:
            return 0

        now = datetime.now()
        grouped: dict[tuple[int, str, str], list[tuple[Any, ...]]] = defaultdict(list)
        for row in rows:
            sym = str(row[0])
            adj_val = str(row[1])
            dt: date = row[2]
            full_row = (*row, now) if len(row) == 17 else row
            grouped[(dt.year, adj_val, cyq_bucket(sym))].append(full_row)

        with self._lock:
            written = 0
            for (year, adj_val, bkt), group in sorted(grouped.items()):
                part_path = (
                    self.cyq_dir
                    / f"year={year}"
                    / f"adjust={adj_val}"
                    / f"bucket={bkt}"
                    / "data.parquet"
                )
                merged: dict[tuple[str, str, date], tuple[Any, ...]] = {}
                if part_path.exists():
                    existing_tbl = pq.read_table(part_path)
                    cols = [existing_tbl.column(c).to_pylist() for c in _CYQ_COLUMNS]
                    for existing in zip(*cols, strict=True):
                        merged[(str(existing[0]), str(existing[1]), existing[2])] = existing

                for row in group:
                    merged[(str(row[0]), str(row[1]), row[2])] = row
                    written += 1

                sorted_rows = sorted(merged.values(), key=lambda r: (str(r[0]), r[2]))
                cols_out = list(zip(*sorted_rows, strict=True))
                pydict = {
                    name: list(vals) for name, vals in zip(_CYQ_COLUMNS, cols_out, strict=True)
                }
                table = pa.Table.from_pydict(pydict, schema=_CYQ_SCHEMA)
                _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)

            return written

    def delete_cyq_dates(
        self,
        symbol: str,
        adjust: AdjustType,
        trade_dates: Sequence[date],
    ) -> int:
        """Delete stored CYQ rows for specific `(symbol, adjust, trade_date)` keys."""
        if not trade_dates:
            return 0

        bkt = cyq_bucket(symbol)
        adj_val = adjust.value
        dates_by_year: dict[int, set[date]] = defaultdict(set)
        for dt in trade_dates:
            dates_by_year[dt.year].add(dt)

        removed_total = 0
        with self._lock:
            for year, drop_dates in dates_by_year.items():
                part_path = (
                    self.cyq_dir
                    / f"year={year}"
                    / f"adjust={adj_val}"
                    / f"bucket={bkt}"
                    / "data.parquet"
                )
                if not part_path.exists():
                    continue
                existing_tbl = pq.read_table(part_path)
                cols = [existing_tbl.column(c).to_pylist() for c in _CYQ_COLUMNS]
                kept: list[tuple[Any, ...]] = []
                removed = 0
                for row in zip(*cols, strict=True):
                    if str(row[0]) == symbol and str(row[1]) == adj_val and row[2] in drop_dates:
                        removed += 1
                    else:
                        kept.append(row)
                if removed == 0:
                    continue
                removed_total += removed
                if not kept:
                    part_path.unlink()
                else:
                    cols_out = list(zip(*kept, strict=True))
                    pydict = {
                        name: list(vals) for name, vals in zip(_CYQ_COLUMNS, cols_out, strict=True)
                    }
                    table = pa.Table.from_pydict(pydict, schema=_CYQ_SCHEMA)
                    _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)
        return removed_total

    def auction_files(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[Path]:
        """Return sorted pre-market auction Parquet file paths matching the given date range."""
        if not self.auction_dir.exists():
            return []
        matched: list[tuple[date, Path]] = []
        for d_dir in self.auction_dir.glob("date=*"):
            if not d_dir.is_dir():
                continue
            date_str = d_dir.name.removeprefix("date=")
            try:
                dt_val = date.fromisoformat(date_str)
            except ValueError:
                continue
            if start_date is not None and dt_val < start_date:
                continue
            if end_date is not None and dt_val > end_date:
                continue
            part_file = d_dir / "data.parquet"
            if part_file.is_file():
                matched.append((dt_val, part_file))
        matched.sort(key=lambda item: item[0])
        return [p for _, p in matched]

    def count_auction_rows(self) -> int:
        """Return total pre-market auction row count using Parquet footer metadata cache."""
        if not self.auction_dir.exists():
            return 0
        total = 0
        seen: set[str] = set()
        for path in self.auction_dir.rglob("*.parquet"):
            if not path.is_file():
                continue
            key = str(path)
            seen.add(key)
            try:
                st = path.stat()
            except OSError:
                continue
            cached = self._auction_row_count_cache.get(key)
            if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
                total += cached[2]
                continue
            try:
                num_rows = int(pq.read_metadata(path).num_rows)
            except Exception:
                continue
            self._auction_row_count_cache[key] = (st.st_mtime_ns, st.st_size, num_rows)
            total += num_rows

        if len(self._auction_row_count_cache) > len(seen):
            for stale_key in list(self._auction_row_count_cache.keys()):
                if stale_key not in seen:
                    self._auction_row_count_cache.pop(stale_key, None)
        return total

    def auction_symbols_for_date(self, trade_date: date) -> set[str]:
        """Return distinct stock symbols already stored in the auction partition for ``trade_date``."""
        part_path = self.auction_dir / f"date={trade_date.isoformat()}" / "data.parquet"
        if not part_path.exists():
            return set()
        try:
            tbl = pq.read_table(part_path, columns=["symbol"])
        except Exception:
            return set()
        return {str(sym) for sym in tbl.column("symbol").to_pylist() if sym}

    def save_auction(self, ticks: list[AuctionTick]) -> int:
        """Upsert pre-market call-auction ticks into per-day (`date=YYYY-MM-DD`) Parquet files."""
        if not ticks:
            return 0

        grouped: dict[date, list[AuctionTick]] = defaultdict(list)
        for tick in ticks:
            grouped[tick.trade_date].append(tick)

        with self._lock:
            written = 0
            for trade_dt, group in grouped.items():
                part_path = self.auction_dir / f"date={trade_dt.isoformat()}" / "data.parquet"
                merged: dict[tuple[str, date, str], dict[str, Any]] = {}
                if part_path.exists():
                    existing_tbl = pq.read_table(part_path)
                    for row in existing_tbl.to_pylist():
                        key = (str(row["symbol"]), row["trade_date"], str(row["trade_time"]))
                        merged[key] = row

                for tick in group:
                    key = (tick.symbol, tick.trade_date, tick.trade_time)
                    merged[key] = {
                        "symbol": tick.symbol,
                        "trade_date": tick.trade_date,
                        "trade_time": tick.trade_time,
                        "price": tick.price,
                        "prev_close": tick.prev_close,
                        "volume": tick.volume,
                        "amount": tick.amount,
                        "deal_count": tick.deal_count,
                        "bs_flag": tick.bs_flag,
                        "pct_change": tick.pct_change,
                        "source": tick.source,
                    }
                    written += 1

                rows = sorted(
                    merged.values(),
                    key=lambda r: (str(r["symbol"]), r["trade_date"], str(r["trade_time"])),
                )
                table = pa.Table.from_pylist(rows, schema=_AUCTION_SCHEMA)
                _atomic_write_table(table, part_path, row_group_size=_KLINE_ROW_GROUP_SIZE)

            return written
