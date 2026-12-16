"""DuckDB metadata store and analytical query engine over Parquet files."""

from datetime import date, datetime
from pathlib import Path
import threading
from typing import Any

import duckdb

from ashare_crawler.models.market import (
    AdjustType,
    ConceptBoard,
    HeatRank,
    KlinePeriod,
    KlineWithMA,
    RealtimeQuote,
    StockInfo,
)
from ashare_crawler.storage.parquet_store import ParquetStore

_STANDARD_MA = (5, 10, 20, 60, 120, 250)


class DuckDBStore:
    """Thread-safe DuckDB store for metadata, snapshots, and Parquet MA queries."""

    def __init__(self, db_path: Path, parquet_store: ParquetStore) -> None:
        self.db_path = db_path
        self.parquet_store = parquet_store
        self._lock = threading.RLock()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(self.db_path))
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS stock_universe (
                    symbol VARCHAR PRIMARY KEY,
                    code VARCHAR NOT NULL,
                    name VARCHAR NOT NULL,
                    market VARCHAR NOT NULL,
                    industry VARCHAR,
                    list_date DATE,
                    status VARCHAR NOT NULL,
                    source VARCHAR NOT NULL,
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS sync_checkpoints (
                    symbol VARCHAR NOT NULL,
                    period VARCHAR NOT NULL,
                    adjust VARCHAR NOT NULL,
                    last_trade_date DATE NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (symbol, period, adjust)
                );

                CREATE TABLE IF NOT EXISTS sync_jobs (
                    job_id VARCHAR PRIMARY KEY,
                    job_type VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    total_items INTEGER NOT NULL,
                    completed_items INTEGER NOT NULL,
                    failed_items INTEGER NOT NULL,
                    message VARCHAR,
                    created_at TIMESTAMP NOT NULL,
                    finished_at TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS realtime_snapshots (
                    symbol VARCHAR PRIMARY KEY,
                    name VARCHAR NOT NULL,
                    price DOUBLE NOT NULL,
                    prev_close DOUBLE,
                    open DOUBLE,
                    high DOUBLE,
                    low DOUBLE,
                    volume DOUBLE NOT NULL,
                    amount DOUBLE NOT NULL,
                    pct_change DOUBLE,
                    turnover_rate DOUBLE,
                    pe_ttm DOUBLE,
                    pb DOUBLE,
                    total_mv DOUBLE,
                    quote_time TIMESTAMP NOT NULL,
                    source VARCHAR NOT NULL
                );

                CREATE TABLE IF NOT EXISTS concept_boards (
                    board_code VARCHAR PRIMARY KEY,
                    board_name VARCHAR NOT NULL,
                    pct_change DOUBLE,
                    leading_stock VARCHAR,
                    stock_count INTEGER,
                    source VARCHAR NOT NULL,
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS heat_ranks (
                    source VARCHAR NOT NULL,
                    rank INTEGER NOT NULL,
                    symbol VARCHAR NOT NULL,
                    name VARCHAR NOT NULL,
                    score DOUBLE,
                    pct_change DOUBLE,
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (source, rank)
                );
                """
            )
            self.refresh_views()

    def refresh_views(self) -> None:
        """Create or refresh DuckDB views pointing at Parquet files."""
        with self._lock:
            if self.parquet_store.has_klines():
                glob_path = self.parquet_store.kline_glob().replace("'", "''")
                self._conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW v_kline AS
                    SELECT * FROM read_parquet('{glob_path}')
                    """
                )

    def upsert_stocks(self, stocks: list[StockInfo]) -> int:
        if not stocks:
            return 0
        now = datetime.now()
        rows = [
            (
                s.symbol,
                s.code,
                s.name,
                s.market,
                s.industry,
                s.list_date,
                s.status,
                s.source,
                now,
            )
            for s in stocks
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO stock_universe
                (symbol, code, name, market, industry, list_date, status, source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def query_stocks(self, q: str | None = None, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        with self._lock:
            if q:
                like = f"%{q.strip()}%"
                cur = self._conn.execute(
                    """
                    SELECT symbol, code, name, market, industry, status, source, updated_at
                    FROM stock_universe
                    WHERE symbol ILIKE ? OR name ILIKE ? OR code ILIKE ?
                    ORDER BY symbol
                    LIMIT ? OFFSET ?
                    """,
                    [like, like, like, limit, offset],
                )
            else:
                cur = self._conn.execute(
                    """
                    SELECT symbol, code, name, market, industry, status, source, updated_at
                    FROM stock_universe
                    ORDER BY symbol
                    LIMIT ? OFFSET ?
                    """,
                    [limit, offset],
                )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def get_checkpoint(self, symbol: str, period: KlinePeriod, adjust: AdjustType) -> date | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT last_trade_date FROM sync_checkpoints
                WHERE symbol = ? AND period = ? AND adjust = ?
                """,
                [symbol, period.value, adjust.value],
            ).fetchone()
            return row[0] if row else None

    def update_checkpoint(self, symbol: str, period: KlinePeriod, adjust: AdjustType, last_date: date) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO sync_checkpoints (symbol, period, adjust, last_trade_date, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                [symbol, period.value, adjust.value, last_date, datetime.now()],
            )

    def upsert_realtime_quotes(self, quotes: list[RealtimeQuote]) -> int:
        if not quotes:
            return 0
        rows = [
            (
                q.symbol,
                q.name,
                q.price,
                q.prev_close,
                q.open,
                q.high,
                q.low,
                q.volume,
                q.amount,
                q.pct_change,
                q.turnover_rate,
                q.pe_ttm,
                q.pb,
                q.total_mv,
                q.quote_time,
                q.source,
            )
            for q in quotes
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO realtime_snapshots
                (symbol, name, price, prev_close, open, high, low, volume, amount,
                 pct_change, turnover_rate, pe_ttm, pb, total_mv, quote_time, source)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def query_realtime_quotes(self, symbols: list[str] | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            if symbols:
                placeholders = ",".join("?" for _ in symbols)
                cur = self._conn.execute(
                    f"""
                    SELECT * FROM realtime_snapshots
                    WHERE symbol IN ({placeholders})
                    ORDER BY symbol
                    """,
                    symbols,
                )
            else:
                cur = self._conn.execute(
                    "SELECT * FROM realtime_snapshots ORDER BY quote_time DESC LIMIT ?",
                    [limit],
                )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def upsert_boards(self, boards: list[ConceptBoard]) -> int:
        if not boards:
            return 0
        now = datetime.now()
        rows = [
            (b.board_code, b.board_name, b.pct_change, b.leading_stock, b.stock_count, b.source, now)
            for b in boards
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO concept_boards
                (board_code, board_name, pct_change, leading_stock, stock_count, source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def query_boards(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT board_code, board_name, pct_change, leading_stock, stock_count, source, updated_at
                FROM concept_boards
                ORDER BY pct_change DESC NULLS LAST
                LIMIT ?
                """,
                [limit],
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def replace_heat_ranks(self, ranks: list[HeatRank]) -> int:
        if not ranks:
            return 0
        now = datetime.now()
        sources = list({r.source for r in ranks})
        rows = [
            (r.source, r.rank, r.symbol, r.name, r.score, r.pct_change, now)
            for r in ranks
        ]
        with self._lock:
            for src in sources:
                self._conn.execute("DELETE FROM heat_ranks WHERE source = ?", [src])
            self._conn.executemany(
                """
                INSERT INTO heat_ranks (source, rank, symbol, name, score, pct_change, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def query_heat_ranks(self, limit: int = 30) -> list[dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT source, rank, symbol, name, score, pct_change, updated_at
                FROM heat_ranks
                ORDER BY rank ASC
                LIMIT ?
                """,
                [limit],
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def create_job(self, job_id: str, job_type: str, total_items: int) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sync_jobs
                (job_id, job_type, status, total_items, completed_items, failed_items, message, created_at)
                VALUES (?, ?, 'running', ?, 0, 0, '', ?)
                """,
                [job_id, job_type, total_items, datetime.now()],
            )

    def update_job(
        self,
        job_id: str,
        *,
        status: str | None = None,
        completed_items: int | None = None,
        failed_items: int | None = None,
        message: str | None = None,
        finished: bool = False,
    ) -> None:
        sets: list[str] = []
        params: list[Any] = []
        if status is not None:
            sets.append("status = ?")
            params.append(status)
        if completed_items is not None:
            sets.append("completed_items = ?")
            params.append(completed_items)
        if failed_items is not None:
            sets.append("failed_items = ?")
            params.append(failed_items)
        if message is not None:
            sets.append("message = ?")
            params.append(message)
        if finished:
            sets.append("finished_at = ?")
            params.append(datetime.now())
        if not sets:
            return
        params.append(job_id)
        with self._lock:
            self._conn.execute(f"UPDATE sync_jobs SET {', '.join(sets)} WHERE job_id = ?", params)

    def query_jobs(self, limit: int = 30) -> list[dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT job_id, job_type, status, total_items, completed_items,
                       failed_items, message, created_at, finished_at
                FROM sync_jobs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                [limit],
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def query_klines_with_ma(
        self,
        symbol: str,
        period: KlinePeriod = KlinePeriod.DAILY,
        adjust: AdjustType = AdjustType.QFQ,
        start_date: date | None = None,
        end_date: date | None = None,
        ma_periods: list[int] | None = None,
        limit: int = 500,
    ) -> list[KlineWithMA]:
        """Query daily/weekly/monthly K-lines from Parquet with dynamic DuckDB MA calculation."""
        if not self.parquet_store.has_klines():
            return []

        valid_mas = sorted({p for p in (ma_periods or [5, 10, 20, 60]) if p >= 2})
        ma_exprs = ", ".join(
            f"ROUND(AVG(close) OVER (ORDER BY trade_date ROWS BETWEEN {n - 1} PRECEDING AND CURRENT ROW), 4) AS ma_{n}"
            for n in valid_mas
        )
        ma_select = f", {ma_exprs}" if ma_exprs else ""

        glob_path = self.parquet_store.kline_glob().replace("'", "''")
        where_clauses = ["1=1"]
        filter_params: list[Any] = [symbol, period.value, adjust.value]

        if start_date is not None:
            where_clauses.append("trade_date >= ?")
            filter_params.append(start_date)
        if end_date is not None:
            where_clauses.append("trade_date <= ?")
            filter_params.append(end_date)

        sql = f"""
            WITH series AS (
                SELECT
                    symbol, period, adjust, trade_date,
                    open, high, low, close, volume, amount,
                    amplitude, pct_change, change_amount, turnover_rate, source
                    {ma_select}
                FROM read_parquet('{glob_path}')
                WHERE symbol = ? AND period = ? AND adjust = ?
            )
            SELECT *
            FROM series
            WHERE {' AND '.join(where_clauses)}
            ORDER BY trade_date DESC
            LIMIT ?
        """
        filter_params.append(limit)

        with self._lock:
            cur = self._conn.execute(sql, filter_params)
            cols = [d[0] for d in cur.description]
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]

        rows.reverse()  # Return ascending chronological order
        results: list[KlineWithMA] = []
        for row in rows:
            custom_mas: dict[str, float | None] = {}
            std_kwargs: dict[str, float | None] = {}
            for n in valid_mas:
                val = row.get(f"ma_{n}")
                if n in _STANDARD_MA:
                    std_kwargs[f"ma{n}"] = val
                else:
                    custom_mas[f"ma{n}"] = val

            results.append(
                KlineWithMA(
                    symbol=row["symbol"],
                    period=KlinePeriod(row["period"]),
                    adjust=AdjustType(row["adjust"]),
                    trade_date=row["trade_date"],
                    open=row["open"],
                    high=row["high"],
                    low=row["low"],
                    close=row["close"],
                    volume=row["volume"],
                    amount=row["amount"],
                    amplitude=row["amplitude"],
                    pct_change=row["pct_change"],
                    change_amount=row["change_amount"],
                    turnover_rate=row["turnover_rate"],
                    source=row["source"],
                    ma_custom=custom_mas,
                    **std_kwargs,
                )
            )
        return results

    def get_storage_stats(self) -> dict[str, Any]:
        """Return summary counts for UI dashboard."""
        with self._lock:
            stock_count = self._conn.execute("SELECT COUNT(*) FROM stock_universe").fetchone()[0]
            snap_count = self._conn.execute("SELECT COUNT(*) FROM realtime_snapshots").fetchone()[0]
            board_count = self._conn.execute("SELECT COUNT(*) FROM concept_boards").fetchone()[0]
            kline_count = 0
            if self.parquet_store.has_klines():
                glob_path = self.parquet_store.kline_glob().replace("'", "''")
                kline_count = self._conn.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{glob_path}')"
                ).fetchone()[0]
        return {
            "stock_count": stock_count,
            "kline_bar_count": kline_count,
            "realtime_snapshot_count": snap_count,
            "board_count": board_count,
            "duckdb_path": str(self.db_path),
            "parquet_dir": str(self.parquet_store.parquet_dir),
        }
