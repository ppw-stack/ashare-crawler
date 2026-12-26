"""DuckDB metadata store and analytical query engine over Parquet files."""

import json
import os
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb

from ashare_crawler.models.market import (
    AdjustType,
    AuctionTick,
    BoardMember,
    BoardType,
    ConceptBoard,
    CyqBin,
    CyqDataQuality,
    CyqRecord,
    CyqResult,
    CyqSummary,
    IntradayBar,
    KlineBar,
    KlinePeriod,
    KlineWithMA,
    RealtimeQuote,
    StockInfo,
)
from ashare_crawler.models.market_overview import (
    DEFAULT_MARKET_INDICES,
    IndexValuationDaily,
    MarketBreadthDaily,
    MarketCapitalFlowDaily,
    MarketIndexInfo,
    MarketMarginDaily,
)
from ashare_crawler.models.shortline import ShortlineSnapshot
from ashare_crawler.models.symbol import is_board_code, is_index_symbol
from ashare_crawler.storage.parquet_store import ParquetStore

_STANDARD_MA = (5, 10, 20, 60, 120, 250)


class DuckDBStore:
    """Thread-safe DuckDB store for metadata, snapshots, and Parquet MA queries."""

    def __init__(self, db_path: Path, parquet_store: ParquetStore) -> None:
        self.db_path = db_path
        self.parquet_store = parquet_store
        self._lock = threading.RLock()
        self._latest_kline_checked = False
        self._board_latest_kline_checked = False
        self._index_latest_kline_checked = False
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        temp_dir = self.db_path.parent / ".duckdb_tmp"
        temp_dir.mkdir(parents=True, exist_ok=True)
        mem_limit = os.getenv("ASHARE_DUCKDB_MEMORY_LIMIT", "2GB").strip() or "2GB"
        self._conn = duckdb.connect(
            str(self.db_path),
            config={
                "memory_limit": mem_limit,
                "temp_directory": str(temp_dir),
                "threads": 4,
            },
        )
        self._init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Execute multiple store operations atomically under a single lock."""
        with self._lock:
            self._conn.execute("BEGIN TRANSACTION")
            try:
                yield
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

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

                CREATE TABLE IF NOT EXISTS sync_failures (
                    job_type VARCHAR NOT NULL,
                    target_key VARCHAR NOT NULL,
                    period VARCHAR NOT NULL DEFAULT '',
                    adjust VARCHAR NOT NULL DEFAULT '',
                    last_error VARCHAR,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    last_failed_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (job_type, target_key, period, adjust)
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
                    board_type VARCHAR NOT NULL DEFAULT 'concept',
                    pct_change DOUBLE,
                    leading_stock VARCHAR,
                    leading_pct_change DOUBLE,
                    stock_count INTEGER,
                    up_count INTEGER,
                    down_count INTEGER,
                    source VARCHAR NOT NULL,
                    updated_at TIMESTAMP NOT NULL
                );

                ALTER TABLE concept_boards ADD COLUMN IF NOT EXISTS board_type VARCHAR DEFAULT 'concept';
                ALTER TABLE concept_boards ADD COLUMN IF NOT EXISTS leading_pct_change DOUBLE;
                ALTER TABLE concept_boards ADD COLUMN IF NOT EXISTS up_count INTEGER;
                ALTER TABLE concept_boards ADD COLUMN IF NOT EXISTS down_count INTEGER;
                UPDATE concept_boards SET board_type = 'concept' WHERE board_type IS NULL;

                CREATE TABLE IF NOT EXISTS board_members (
                    board_code VARCHAR NOT NULL,
                    board_type VARCHAR NOT NULL,
                    symbol VARCHAR NOT NULL,
                    stock_name VARCHAR NOT NULL,
                    source VARCHAR NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (board_code, symbol)
                );
                CREATE INDEX IF NOT EXISTS idx_board_members_symbol ON board_members(symbol);

                CREATE TABLE IF NOT EXISTS stock_latest_kline (
                    symbol VARCHAR PRIMARY KEY,
                    latest_trade_date DATE NOT NULL,
                    latest_close DOUBLE NOT NULL,
                    latest_pct_change DOUBLE,
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS portfolio_trades (
                    id BIGINT PRIMARY KEY,
                    trade_type VARCHAR NOT NULL,
                    symbol VARCHAR,
                    trade_date DATE NOT NULL,
                    price DOUBLE NOT NULL DEFAULT 0.0,
                    quantity DOUBLE NOT NULL DEFAULT 0.0,
                    fee DOUBLE NOT NULL DEFAULT 0.0,
                    sync_cash BOOLEAN NOT NULL DEFAULT TRUE,
                    strategy_tag VARCHAR,
                    note VARCHAR,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_portfolio_trades_date ON portfolio_trades(trade_date, id);

                CREATE TABLE IF NOT EXISTS market_indices (
                    symbol VARCHAR PRIMARY KEY,
                    code VARCHAR NOT NULL,
                    name VARCHAR NOT NULL,
                    market VARCHAR NOT NULL,
                    category VARCHAR NOT NULL DEFAULT 'core',
                    display_order INTEGER NOT NULL DEFAULT 0,
                    enabled BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS market_breadth_daily (
                    trade_date DATE PRIMARY KEY,
                    up_count INTEGER NOT NULL DEFAULT 0,
                    down_count INTEGER NOT NULL DEFAULT 0,
                    flat_count INTEGER NOT NULL DEFAULT 0,
                    total_count INTEGER NOT NULL DEFAULT 0,
                    advance_ratio DOUBLE,
                    limit_up_count INTEGER NOT NULL DEFAULT 0,
                    limit_down_count INTEGER NOT NULL DEFAULT 0,
                    up_over_5_count INTEGER NOT NULL DEFAULT 0,
                    down_over_5_count INTEGER NOT NULL DEFAULT 0,
                    median_pct_change DOUBLE,
                    total_amount DOUBLE NOT NULL DEFAULT 0.0,
                    sh_amount DOUBLE NOT NULL DEFAULT 0.0,
                    sz_amount DOUBLE NOT NULL DEFAULT 0.0,
                    bj_amount DOUBLE NOT NULL DEFAULT 0.0,
                    amount_delta DOUBLE,
                    amount_delta_pct DOUBLE,
                    above_ma20_ratio DOUBLE,
                    above_ma60_ratio DOUBLE,
                    distribution_json VARCHAR,
                    source VARCHAR NOT NULL DEFAULT 'local',
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS market_capital_flow_daily (
                    trade_date DATE PRIMARY KEY,
                    main_net DOUBLE NOT NULL DEFAULT 0.0,
                    super_large_net DOUBLE NOT NULL DEFAULT 0.0,
                    large_net DOUBLE NOT NULL DEFAULT 0.0,
                    medium_net DOUBLE NOT NULL DEFAULT 0.0,
                    small_net DOUBLE NOT NULL DEFAULT 0.0,
                    main_ratio DOUBLE,
                    sh_main_net DOUBLE,
                    sz_main_net DOUBLE,
                    source VARCHAR NOT NULL DEFAULT 'eastmoney',
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS market_margin_daily (
                    trade_date DATE PRIMARY KEY,
                    rz_balance DOUBLE NOT NULL DEFAULT 0.0,
                    rz_buy DOUBLE NOT NULL DEFAULT 0.0,
                    rz_repay DOUBLE NOT NULL DEFAULT 0.0,
                    rz_net_buy DOUBLE NOT NULL DEFAULT 0.0,
                    rq_balance DOUBLE NOT NULL DEFAULT 0.0,
                    total_balance DOUBLE NOT NULL DEFAULT 0.0,
                    balance_delta DOUBLE,
                    source VARCHAR NOT NULL DEFAULT 'eastmoney',
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS index_valuation_daily (
                    symbol VARCHAR NOT NULL,
                    trade_date DATE NOT NULL,
                    pe_ttm DOUBLE,
                    pb DOUBLE,
                    dividend_yield DOUBLE,
                    roe DOUBLE,
                    source VARCHAR NOT NULL DEFAULT 'market_valuation',
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (symbol, trade_date)
                );
                CREATE INDEX IF NOT EXISTS idx_index_valuation_date ON index_valuation_daily(trade_date);

                CREATE TABLE IF NOT EXISTS shortline_market_stats (
                    trade_date DATE PRIMARY KEY,
                    up_count INTEGER NOT NULL DEFAULT 0,
                    down_count INTEGER NOT NULL DEFAULT 0,
                    neutral_count INTEGER NOT NULL DEFAULT 0,
                    suspended_count INTEGER NOT NULL DEFAULT 0,
                    total_count INTEGER NOT NULL DEFAULT 0,
                    limit_up_count INTEGER NOT NULL DEFAULT 0,
                    limit_down_count INTEGER NOT NULL DEFAULT 0,
                    touched_count INTEGER NOT NULL DEFAULT 0,
                    lianban_count INTEGER NOT NULL DEFAULT 0,
                    highest_ladder INTEGER NOT NULL DEFAULT 0,
                    total_amount DOUBLE NOT NULL DEFAULT 0.0,
                    total_volume DOUBLE NOT NULL DEFAULT 0.0,
                    total_market_cap DOUBLE NOT NULL DEFAULT 0.0,
                    source VARCHAR NOT NULL DEFAULT 'eltdx',
                    updated_at TIMESTAMP NOT NULL
                );

                CREATE TABLE IF NOT EXISTS shortline_limit_ladder (
                    trade_date DATE NOT NULL,
                    symbol VARCHAR NOT NULL,
                    stock_name VARCHAR NOT NULL DEFAULT '',
                    ladder_level INTEGER NOT NULL DEFAULT 1,
                    limit_board_text VARCHAR NOT NULL DEFAULT '',
                    limit_status VARCHAR NOT NULL DEFAULT 'sealed',
                    limit_up_streak_days INTEGER NOT NULL DEFAULT 0,
                    year_limit_up_days INTEGER NOT NULL DEFAULT 0,
                    pre_close DOUBLE,
                    open_price DOUBLE,
                    open_change_pct DOUBLE,
                    open_amount DOUBLE,
                    opening_rush DOUBLE,
                    open_volume_ratio DOUBLE,
                    seal_amount DOUBLE,
                    seal_to_amount_ratio DOUBLE,
                    seal_to_float_ratio DOUBLE,
                    float_market_value DOUBLE,
                    pe_ttm DOUBLE,
                    source VARCHAR NOT NULL DEFAULT 'eltdx',
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (trade_date, symbol)
                );
                CREATE INDEX IF NOT EXISTS idx_shortline_ladder_date ON shortline_limit_ladder(trade_date);

                CREATE TABLE IF NOT EXISTS shortline_theme_strength (
                    trade_date DATE NOT NULL,
                    rank INTEGER NOT NULL,
                    topic_id VARCHAR NOT NULL,
                    topic_name VARCHAR NOT NULL,
                    limit_up_count INTEGER NOT NULL DEFAULT 0,
                    highest_ladder_level INTEGER NOT NULL DEFAULT 0,
                    lianban_count INTEGER NOT NULL DEFAULT 0,
                    total_seal_amount DOUBLE NOT NULL DEFAULT 0.0,
                    leader_symbol VARCHAR,
                    leader_name VARCHAR NOT NULL DEFAULT '',
                    leader_ladder_level INTEGER NOT NULL DEFAULT 0,
                    source VARCHAR NOT NULL DEFAULT 'eltdx',
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (trade_date, topic_id)
                );
                CREATE INDEX IF NOT EXISTS idx_shortline_theme_date ON shortline_theme_strength(trade_date);
                """
            )
            self._seed_default_market_indices()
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
                if self._scalar_int("SELECT COUNT(*) FROM stock_latest_kline") == 0:
                    self._latest_kline_checked = False
                self._board_latest_kline_checked = False
                self._index_latest_kline_checked = False
            if self.parquet_store.has_intraday():
                intraday_glob = self.parquet_store.intraday_glob().replace("'", "''")
                self._conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW v_intraday AS
                    SELECT * FROM read_parquet('{intraday_glob}')
                    """
                )
            if self.parquet_store.has_indicators():
                ind_glob = self.parquet_store.indicators_glob().replace("'", "''")
                self._conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW v_indicators AS
                    SELECT * FROM read_parquet('{ind_glob}')
                    """
                )
            if self.parquet_store.has_cyq():
                cyq_glob = self.parquet_store.cyq_glob().replace("'", "''")
                self._conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW v_cyq AS
                    SELECT * FROM read_parquet('{cyq_glob}')
                    """
                )
            if self.parquet_store.has_auction():
                auction_glob = self.parquet_store.auction_glob().replace("'", "''")
                self._conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW v_auction AS
                    SELECT * FROM read_parquet('{auction_glob}')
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
                INSERT INTO stock_universe
                (symbol, code, name, market, industry, list_date, status, source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol) DO UPDATE SET
                    code = excluded.code,
                    name = excluded.name,
                    market = excluded.market,
                    industry = COALESCE(excluded.industry, stock_universe.industry),
                    list_date = COALESCE(excluded.list_date, stock_universe.list_date),
                    status = excluded.status,
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def mark_missing_stocks_delisted(
        self,
        active_symbols: Sequence[str],
        markets: Sequence[str],
    ) -> int:
        """Mark previously listed stocks absent from a full market sync as delisted."""
        clean_symbols = list(dict.fromkeys(str(s).strip() for s in active_symbols if str(s).strip()))
        clean_markets = list(dict.fromkeys(str(m).strip().upper() for m in markets if str(m).strip()))
        if not clean_symbols or not clean_markets:
            return 0
        now = datetime.now()
        with self._lock:
            rows = self._conn.execute(
                """
                UPDATE stock_universe
                SET status = 'delisted', updated_at = ?
                WHERE UPPER(COALESCE(market, '')) IN (SELECT UNNEST(?))
                  AND LOWER(COALESCE(status, 'listed')) != 'delisted'
                  AND symbol NOT IN (SELECT UNNEST(?))
                RETURNING symbol
                """,
                [now, clean_markets, clean_symbols],
            ).fetchall()
        return len(rows)

    @staticmethod
    def _parquet_list_sql(files: list[Path]) -> str:
        quoted = ", ".join("'" + str(p).replace("'", "''") + "'" for p in files)
        return f"[{quoted}]"

    def upsert_stock_latest_klines(self, bars: list[KlineBar]) -> int:
        """Incrementally update materialized latest daily close/pct_change per stock, board, or index."""
        by_symbol: dict[str, list[KlineBar]] = {}
        has_board = False
        has_index = False
        for bar in bars:
            if bar.period != KlinePeriod.DAILY:
                continue
            if bar.adjust == AdjustType.QFQ and not is_index_symbol(bar.symbol):
                by_symbol.setdefault(bar.symbol, []).append(bar)
            elif bar.adjust == AdjustType.NONE and is_board_code(bar.symbol):
                by_symbol.setdefault(bar.symbol, []).append(bar)
                has_board = True
            elif bar.adjust == AdjustType.NONE and is_index_symbol(bar.symbol):
                by_symbol.setdefault(bar.symbol, []).append(bar)
                has_index = True
        if not by_symbol:
            return 0

        now = datetime.now()
        rows: list[tuple[str, date, float, float | None, datetime]] = []
        for sym, sym_bars in by_symbol.items():
            sym_bars.sort(key=lambda b: b.trade_date)
            latest = sym_bars[-1]
            pct = latest.pct_change
            if pct is None and len(sym_bars) >= 2:
                prev = sym_bars[-2]
                if prev.close > 0:
                    pct = round((latest.close - prev.close) / prev.close * 100.0, 2)
            rows.append((sym, latest.trade_date, latest.close, pct, now))

        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO stock_latest_kline
                (symbol, latest_trade_date, latest_close, latest_pct_change, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(symbol) DO UPDATE SET
                    latest_trade_date = excluded.latest_trade_date,
                    latest_close = excluded.latest_close,
                    latest_pct_change = COALESCE(
                        excluded.latest_pct_change,
                        CASE
                            WHEN excluded.latest_trade_date = stock_latest_kline.latest_trade_date
                            THEN stock_latest_kline.latest_pct_change
                            ELSE NULL
                        END
                    ),
                    updated_at = excluded.updated_at
                WHERE excluded.latest_trade_date >= stock_latest_kline.latest_trade_date
                """,
                rows,
            )
            self._latest_kline_checked = True
            if has_board:
                self._board_latest_kline_checked = True
            if has_index:
                self._index_latest_kline_checked = True
        return len(rows)

    def rebuild_board_latest_klines(self) -> int:
        """Backfill stock_latest_kline for board indices from daily NONE Parquet partitions."""
        files = self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.NONE)
        if not files:
            with self._lock:
                self._board_latest_kline_checked = True
            return 0

        files_sql = self._parquet_list_sql(files)
        now = datetime.now()
        with self._lock:
            self._conn.execute(
                f"""
                INSERT OR REPLACE INTO stock_latest_kline
                (symbol, latest_trade_date, latest_close, latest_pct_change, updated_at)
                WITH ranked AS (
                    SELECT
                        symbol,
                        trade_date,
                        close,
                        pct_change,
                        LAG(close) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_close,
                        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
                    FROM read_parquet({files_sql})
                    WHERE period = '1d'
                      AND adjust = 'none'
                      AND regexp_matches(symbol, '^(?:(?:90\\.)?BK[0-9]{{4,}}|(?:ths_|bk_)[0-9]{{6}})$')
                )
                SELECT
                    symbol,
                    trade_date,
                    close,
                    COALESCE(
                        pct_change,
                        CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                             THEN ROUND((close - prev_close) / prev_close * 100.0, 2)
                        END
                    ) AS latest_pct_change,
                    ?
                FROM ranked
                WHERE rn = 1
                """,
                [now],
            )
            self._board_latest_kline_checked = True
            return self._scalar_int(
                """
                SELECT COUNT(*) FROM stock_latest_kline l
                INNER JOIN concept_boards b ON b.board_code = l.symbol
                """
            )

    def _ensure_board_latest_kline_populated(self) -> None:
        if self._board_latest_kline_checked:
            return
        with self._lock:
            if self._board_latest_kline_checked:
                return
            if (
                self._scalar_int(
                    """
                    SELECT COUNT(*) FROM stock_latest_kline l
                    INNER JOIN concept_boards b ON b.board_code = l.symbol
                    """
                )
                > 0
            ):
                self._board_latest_kline_checked = True
                return
        if self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.NONE):
            self.rebuild_board_latest_klines()
        else:
            with self._lock:
                self._board_latest_kline_checked = True

    def rebuild_stock_latest_klines(self) -> int:
        """Backfill stock_latest_kline from existing daily QFQ Parquet partitions."""
        files = self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.QFQ)
        if not files:
            with self._lock:
                self._latest_kline_checked = True
            return 0

        files_sql = self._parquet_list_sql(files)
        now = datetime.now()
        with self._lock:
            self._conn.execute(
                f"""
                INSERT OR REPLACE INTO stock_latest_kline
                (symbol, latest_trade_date, latest_close, latest_pct_change, updated_at)
                WITH ranked AS (
                    SELECT
                        symbol,
                        trade_date,
                        close,
                        pct_change,
                        LAG(close) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_close,
                        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
                    FROM read_parquet({files_sql})
                    WHERE period = '1d' AND adjust = 'qfq'
                )
                SELECT
                    symbol,
                    trade_date,
                    close,
                    COALESCE(
                        pct_change,
                        CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                             THEN ROUND((close - prev_close) / prev_close * 100.0, 2)
                        END
                    ) AS latest_pct_change,
                    ?
                FROM ranked
                WHERE rn = 1
                """,
                [now],
            )
            self._latest_kline_checked = True
            return self._scalar_int("SELECT COUNT(*) FROM stock_latest_kline")

    def _ensure_latest_kline_populated(self) -> None:
        if self._latest_kline_checked:
            return
        with self._lock:
            if self._latest_kline_checked:
                return
            if self._scalar_int("SELECT COUNT(*) FROM stock_latest_kline") > 0:
                self._latest_kline_checked = True
                return
        # Populate once if daily QFQ parquet files already exist on disk
        if self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.QFQ):
            self.rebuild_stock_latest_klines()
        else:
            with self._lock:
                self._latest_kline_checked = True

    @staticmethod
    def _classify_stock_board(code: str | None, market: str | None) -> str:
        c = str(code or "").strip()
        m = str(market or "").strip().upper()
        if c.startswith(("688", "689")):
            return "star"
        if c.startswith(("60", "00")):
            return "main"
        if c.startswith("30"):
            return "chinext"
        if m == "BJ" or c.startswith(("8", "4", "920")):
            return "bse"
        return ""

    @staticmethod
    def _active_stock_clause(alias: str = "u") -> str:
        prefix = f"{alias}." if alias else ""
        return (
            f"LOWER(COALESCE({prefix}status, 'listed')) != 'delisted' "
            f"AND TRIM(COALESCE({prefix}name, '')) != '-'"
        )

    @staticmethod
    def _build_stock_where(
        q: str | None,
        board: str | None,
        *,
        alias: str = "u",
        include_delisted: bool = False,
    ) -> tuple[str, list[Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if not include_delisted:
            clauses.append(DuckDBStore._active_stock_clause(alias))
        if q and q.strip():
            like = f"%{q.strip()}%"
            clauses.append(f"({alias}.symbol ILIKE ? OR {alias}.name ILIKE ? OR {alias}.code ILIKE ?)")
            params.extend([like, like, like])
        if board and board.strip():
            b = board.strip().lower()
            if b == "star":
                clauses.append(f"({alias}.code LIKE '688%' OR {alias}.code LIKE '689%')")
            elif b == "main":
                clauses.append(f"({alias}.code LIKE '60%' OR {alias}.code LIKE '00%')")
            elif b == "chinext":
                clauses.append(f"({alias}.code LIKE '30%')")
            elif b == "bse":
                clauses.append(
                    f"(UPPER(COALESCE({alias}.market, '')) = 'BJ' "
                    f"OR {alias}.code LIKE '8%' OR {alias}.code LIKE '4%' OR {alias}.code LIKE '920%')"
                )
            else:
                raise ValueError(
                    f"Unsupported board filter: {board!r}; expected one of: main, star, chinext, bse"
                )
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return where_sql, params

    @staticmethod
    def _build_pct_filter_clause(
        pct_filter: str,
        *,
        alias: str = "u",
        pct_expr: str = "COALESCE(r.pct_change, l.latest_pct_change)",
    ) -> str:
        """Build a SQL WHERE predicate matching market-breadth groups and distribution buckets."""
        key = pct_filter.strip()
        thr_expr = (
            f"CASE "
            f"WHEN UPPER(COALESCE({alias}.name, '')) LIKE '%ST%' THEN 4.85 "
            f"WHEN UPPER(COALESCE({alias}.market, '')) = 'BJ' "
            f"  OR LEFT(COALESCE({alias}.code, ''), 2) IN ('43', '83', '87', '88', '92') THEN 29.5 "
            f"WHEN LEFT(COALESCE({alias}.code, ''), 3) IN ('688', '689') "
            f"  OR LEFT(COALESCE({alias}.code, ''), 2) = '30' THEN 19.8 "
            f"ELSE 9.85 END"
        )
        mapping: dict[str, str] = {
            "up": f"{pct_expr} > 0",
            "flat": f"{pct_expr} = 0",
            "down": f"{pct_expr} < 0",
            "limit_up": f"{pct_expr} >= ({thr_expr})",
            "limit_down": f"{pct_expr} <= -({thr_expr})",
            "up5": f"{pct_expr} >= 5.0",
            "down5": f"{pct_expr} <= -5.0",
            "<-9%": f"{pct_expr} < -9.0",
            "-9~-7%": f"{pct_expr} >= -9.0 AND {pct_expr} < -7.0",
            "-7~-5%": f"{pct_expr} >= -7.0 AND {pct_expr} < -5.0",
            "-5~-3%": f"{pct_expr} >= -5.0 AND {pct_expr} < -3.0",
            "-3~0%": f"{pct_expr} >= -3.0 AND {pct_expr} < 0.0",
            "0%": f"{pct_expr} = 0.0",
            "0~3%": f"{pct_expr} > 0.0 AND {pct_expr} <= 3.0",
            "3~5%": f"{pct_expr} > 3.0 AND {pct_expr} <= 5.0",
            "5~7%": f"{pct_expr} > 5.0 AND {pct_expr} <= 7.0",
            "7~9%": f"{pct_expr} > 7.0 AND {pct_expr} <= 9.0",
            ">9%": f"{pct_expr} > 9.0",
        }
        predicate = mapping.get(key)
        if predicate is None:
            valid = ", ".join(mapping.keys())
            raise ValueError(f"Unsupported pct_filter: {pct_filter!r}; expected one of: {valid}")
        return f"({pct_expr} IS NOT NULL AND {predicate})"

    def query_stocks(
        self,
        q: str | None = None,
        limit: int = 50,
        offset: int = 0,
        *,
        board: str | None = None,
        pct_filter: str | None = None,
        include_latest: bool = True,
        include_delisted: bool = False,
        sort_by: str | None = None,
        sort_dir: str = "asc",
    ) -> list[dict[str, Any]]:
        norm_sort_by = (sort_by or "symbol").strip().lower()
        norm_sort_dir = (sort_dir or "asc").strip().lower()
        if norm_sort_by not in {"symbol", "pct_change"}:
            raise ValueError(
                f"Unsupported sort_by: {sort_by!r}; expected one of: symbol, pct_change"
            )
        if norm_sort_dir not in {"asc", "desc"}:
            raise ValueError(
                f"Unsupported sort_dir: {sort_dir!r}; expected one of: asc, desc"
            )
        dir_sql = "DESC" if norm_sort_dir == "desc" else "ASC"
        norm_pct_filter = pct_filter.strip() if pct_filter and pct_filter.strip() else None

        if include_latest or norm_pct_filter:
            self._ensure_latest_kline_populated()

        where_sql, params = self._build_stock_where(
            q,
            board,
            alias="u",
            include_delisted=include_delisted,
        )
        if norm_pct_filter:
            pct_clause = self._build_pct_filter_clause(norm_pct_filter, alias="u")
            where_sql = f"{where_sql} AND {pct_clause}" if where_sql else f"WHERE {pct_clause}"

        with self._lock:
            if include_latest:
                if norm_sort_by == "pct_change" or norm_pct_filter:
                    select_sql = """
                        SELECT
                            u.symbol, u.code, u.name, u.market, u.industry, u.status, u.source, u.updated_at,
                            l.latest_trade_date, l.latest_close,
                            COALESCE(r.pct_change, l.latest_pct_change) AS latest_pct_change
                        FROM stock_universe u
                        LEFT JOIN stock_latest_kline l ON u.symbol = l.symbol
                        LEFT JOIN realtime_snapshots r ON u.symbol = r.symbol
                    """
                    order_sql = (
                        f"ORDER BY COALESCE(r.pct_change, l.latest_pct_change) {dir_sql} NULLS LAST, u.symbol ASC"
                        if norm_sort_by == "pct_change"
                        else f"ORDER BY u.symbol {dir_sql}"
                    )
                else:
                    select_sql = """
                        SELECT
                            u.symbol, u.code, u.name, u.market, u.industry, u.status, u.source, u.updated_at,
                            l.latest_trade_date, l.latest_close, l.latest_pct_change
                        FROM stock_universe u
                        LEFT JOIN stock_latest_kline l ON u.symbol = l.symbol
                    """
                    order_sql = f"ORDER BY u.symbol {dir_sql}"
            elif norm_pct_filter:
                select_sql = """
                    SELECT
                        u.symbol, u.code, u.name, u.market, u.industry, u.status, u.source, u.updated_at,
                        NULL AS latest_trade_date, NULL AS latest_close, NULL AS latest_pct_change
                    FROM stock_universe u
                    LEFT JOIN stock_latest_kline l ON u.symbol = l.symbol
                    LEFT JOIN realtime_snapshots r ON u.symbol = r.symbol
                """
                order_sql = f"ORDER BY u.symbol {dir_sql}"
            else:
                select_sql = """
                    SELECT
                        u.symbol, u.code, u.name, u.market, u.industry, u.status, u.source, u.updated_at,
                        NULL AS latest_trade_date, NULL AS latest_close, NULL AS latest_pct_change
                    FROM stock_universe u
                """
                order_sql = f"ORDER BY u.symbol {dir_sql}"

            cur = self._conn.execute(
                f"""
                {select_sql}
                {where_sql}
                {order_sql}
                LIMIT ? OFFSET ?
                """,
                [*params, limit, offset],
            )
            cols = [d[0] for d in cur.description]
            items = [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
            for item in items:
                item["board"] = self._classify_stock_board(item.get("code"), item.get("market"))
            return items

    def count_stocks(
        self,
        q: str | None = None,
        *,
        board: str | None = None,
        pct_filter: str | None = None,
        include_delisted: bool = False,
    ) -> int:
        norm_pct_filter = pct_filter.strip() if pct_filter and pct_filter.strip() else None
        if norm_pct_filter:
            self._ensure_latest_kline_populated()
        where_sql, params = self._build_stock_where(
            q,
            board,
            alias="u",
            include_delisted=include_delisted,
        )
        if norm_pct_filter:
            pct_clause = self._build_pct_filter_clause(norm_pct_filter, alias="u")
            where_sql = f"{where_sql} AND {pct_clause}" if where_sql else f"WHERE {pct_clause}"
            from_sql = (
                "FROM stock_universe u "
                "LEFT JOIN stock_latest_kline l ON u.symbol = l.symbol "
                "LEFT JOIN realtime_snapshots r ON u.symbol = r.symbol"
            )
        else:
            from_sql = "FROM stock_universe u"
        with self._lock:
            row = self._conn.execute(
                f"SELECT COUNT(*) {from_sql} {where_sql}",
                params,
            ).fetchone()
            return int(row[0]) if row is not None else 0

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

    def get_checkpoints_bulk(
        self,
        symbols: list[str],
        periods: list[KlinePeriod],
        adjusts: list[AdjustType],
    ) -> dict[tuple[str, str, str], date]:
        """Load checkpoints for the given symbols, periods, and adjusts in a single query."""
        if not symbols or not periods or not adjusts:
            return {}
        symbol_set = set(symbols)
        period_vals = [p.value for p in periods]
        adjust_vals = [a.value for a in adjusts]
        p_ph = ",".join("?" for _ in period_vals)
        a_ph = ",".join("?" for _ in adjust_vals)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT symbol, period, adjust, last_trade_date
                FROM sync_checkpoints
                WHERE period IN ({p_ph}) AND adjust IN ({a_ph})
                """,
                [*period_vals, *adjust_vals],
            ).fetchall()
        return {
            (str(r[0]), str(r[1]), str(r[2])): r[3]
            for r in rows
            if str(r[0]) in symbol_set and r[3] is not None
        }

    def update_checkpoints_bulk(
        self,
        items: list[tuple[str, KlinePeriod, AdjustType, date]],
    ) -> None:
        """Batch-upsert checkpoints inside a single DuckDB lock acquisition."""
        if not items:
            return
        now = datetime.now()
        rows = [
            (sym, period.value, adjust.value, last_date, now)
            for sym, period, adjust, last_date in items
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO sync_checkpoints (symbol, period, adjust, last_trade_date, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                rows,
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
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def upsert_boards(self, boards: list[ConceptBoard]) -> int:
        if not boards:
            return 0
        now = datetime.now()
        rows = [
            (
                b.board_code,
                b.board_name,
                b.board_type.value,
                b.pct_change,
                b.leading_stock,
                b.leading_pct_change,
                b.stock_count,
                b.up_count,
                b.down_count,
                b.source,
                now,
            )
            for b in boards
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO concept_boards
                (board_code, board_name, board_type, pct_change, leading_stock,
                 leading_pct_change, stock_count, up_count, down_count,
                 source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def query_boards(
        self,
        board_type: BoardType | None = None,
        q: str | None = None,
        limit: int = 200,
        offset: int = 0,
        *,
        sort_by: str | None = None,
        sort_dir: str = "desc",
    ) -> list[dict[str, Any]]:
        norm_sort_by = (sort_by or "pct_change").strip().lower()
        norm_sort_dir = (sort_dir or "desc").strip().lower()
        if norm_sort_by not in {"pct_change", "board_code"}:
            raise ValueError(
                f"Unsupported sort_by: {sort_by!r}; expected one of: pct_change, board_code"
            )
        if norm_sort_dir not in {"asc", "desc"}:
            raise ValueError(
                f"Unsupported sort_dir: {sort_dir!r}; expected one of: asc, desc"
            )
        dir_sql = "DESC" if norm_sort_dir == "desc" else "ASC"
        order_sql = (
            f"ORDER BY b.board_code {dir_sql}"
            if norm_sort_by == "board_code"
            else f"ORDER BY COALESCE(b.pct_change, bl.latest_pct_change) {dir_sql} NULLS LAST, b.board_code ASC"
        )

        self._ensure_latest_kline_populated()
        self._ensure_board_latest_kline_populated()
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if board_type is not None:
            where.append("b.board_type = ?")
            params.append(board_type.value)
        if q and q.strip():
            like = f"%{q.strip()}%"
            where.append("(b.board_name ILIKE ? OR b.board_code ILIKE ?)")
            params.extend([like, like])
        params.extend([limit, offset])
        with self._lock:
            cur = self._conn.execute(
                f"""
                WITH member_stats AS (
                    SELECT
                        m.board_code,
                        COUNT(*) AS m_stock_count,
                        SUM(CASE WHEN COALESCE(r.pct_change, sl.latest_pct_change) > 0 THEN 1 ELSE 0 END) AS m_up_count,
                        SUM(CASE WHEN COALESCE(r.pct_change, sl.latest_pct_change) < 0 THEN 1 ELSE 0 END) AS m_down_count,
                        ARG_MAX(m.stock_name, COALESCE(r.pct_change, sl.latest_pct_change))
                            FILTER (WHERE COALESCE(r.pct_change, sl.latest_pct_change) IS NOT NULL) AS m_leading_stock,
                        MAX(COALESCE(r.pct_change, sl.latest_pct_change)) AS m_leading_pct_change
                    FROM board_members m
                    LEFT JOIN realtime_snapshots r ON m.symbol = r.symbol
                    LEFT JOIN stock_latest_kline sl ON m.symbol = sl.symbol
                    GROUP BY m.board_code
                )
                SELECT
                    b.board_code,
                    b.board_name,
                    b.board_type,
                    COALESCE(b.pct_change, bl.latest_pct_change) AS pct_change,
                    bl.latest_close AS latest_close,
                    COALESCE(b.leading_stock, ms.m_leading_stock) AS leading_stock,
                    COALESCE(b.leading_pct_change, ms.m_leading_pct_change) AS leading_pct_change,
                    COALESCE(b.stock_count, CAST(ms.m_stock_count AS INTEGER)) AS stock_count,
                    COALESCE(
                        b.up_count,
                        CASE WHEN ms.m_up_count + ms.m_down_count > 0 THEN CAST(ms.m_up_count AS INTEGER) END
                    ) AS up_count,
                    COALESCE(
                        b.down_count,
                        CASE WHEN ms.m_up_count + ms.m_down_count > 0 THEN CAST(ms.m_down_count AS INTEGER) END
                    ) AS down_count,
                    b.source,
                    b.updated_at
                FROM concept_boards b
                LEFT JOIN stock_latest_kline bl ON b.board_code = bl.symbol
                LEFT JOIN member_stats ms ON b.board_code = ms.board_code
                WHERE {' AND '.join(where)}
                {order_sql}
                LIMIT ? OFFSET ?
                """,
                params,
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def count_boards(
        self,
        board_type: BoardType | None = None,
        q: str | None = None,
    ) -> int:
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if board_type is not None:
            where.append("board_type = ?")
            params.append(board_type.value)
        if q and q.strip():
            like = f"%{q.strip()}%"
            where.append("(board_name ILIKE ? OR board_code ILIKE ?)")
            params.extend([like, like])
        with self._lock:
            row = self._conn.execute(
                f"""
                SELECT COUNT(*)
                FROM concept_boards
                WHERE {' AND '.join(where)}
                """,
                params,
            ).fetchone()
            return int(row[0]) if row is not None else 0

    def replace_board_members(self, board_code: str, members: list[BoardMember]) -> int:
        now = datetime.now()
        rows = [
            (m.board_code, m.board_type.value, m.symbol, m.stock_name, m.source, now)
            for m in members
        ]
        with self._lock:
            self._conn.execute("DELETE FROM board_members WHERE board_code = ?", [board_code])
            if rows:
                self._conn.executemany(
                    """
                    INSERT OR REPLACE INTO board_members
                    (board_code, board_type, symbol, stock_name, source, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
        return len(rows)

    def query_board_members(self, board_code: str, limit: int = 500) -> list[dict[str, Any]]:
        self._ensure_latest_kline_populated()
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT m.board_code, m.board_type, m.symbol, m.stock_name,
                       COALESCE(r.price, l.latest_close) AS price,
                       COALESCE(r.pct_change, l.latest_pct_change) AS pct_change,
                       u.industry,
                       m.source, m.updated_at
                FROM board_members m
                LEFT JOIN realtime_snapshots r ON m.symbol = r.symbol
                LEFT JOIN stock_latest_kline l ON m.symbol = l.symbol
                LEFT JOIN stock_universe u ON m.symbol = u.symbol
                WHERE m.board_code = ?
                  AND (u.symbol IS NULL OR (LOWER(COALESCE(u.status, 'listed')) != 'delisted' AND TRIM(COALESCE(u.name, '')) != '-'))
                ORDER BY COALESCE(r.pct_change, l.latest_pct_change) DESC NULLS LAST, m.symbol ASC
                LIMIT ?
                """,
                [board_code, limit],
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def query_stock_boards(self, symbol: str) -> list[dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT m.board_code, COALESCE(b.board_name, m.board_code) AS board_name,
                       m.board_type, b.pct_change, b.leading_stock, m.source, m.updated_at
                FROM board_members m
                LEFT JOIN concept_boards b ON m.board_code = b.board_code
                WHERE m.symbol = ?
                ORDER BY m.board_type, b.pct_change DESC NULLS LAST
                """,
                [symbol],
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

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
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def record_sync_failure(
        self,
        job_type: str,
        target_key: str,
        error: str,
        period: str = "",
        adjust: str = "",
    ) -> None:
        """Record a failed sync target; increments retry_count if already present."""
        now = datetime.now()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO sync_failures (
                    job_type, target_key, period, adjust, last_error, retry_count, last_failed_at
                )
                VALUES (?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT (job_type, target_key, period, adjust) DO UPDATE SET
                    last_error = excluded.last_error,
                    retry_count = sync_failures.retry_count + 1,
                    last_failed_at = excluded.last_failed_at
                """,
                [job_type, target_key, period, adjust, error[:500], now],
            )

    def clear_sync_failure(
        self,
        job_type: str,
        target_key: str,
        period: str = "",
        adjust: str = "",
    ) -> None:
        """Remove a target from the failure queue once a sync succeeds."""
        with self._lock:
            self._conn.execute(
                """
                DELETE FROM sync_failures
                WHERE job_type = ? AND target_key = ? AND period = ? AND adjust = ?
                """,
                [job_type, target_key, period, adjust],
            )

    def query_sync_failures(
        self,
        max_retries: int | None = None,
        job_type: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        """Query pending failed sync items ordered by oldest failure first."""
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if max_retries is not None:
            where.append("retry_count < ?")
            params.append(max_retries)
        if job_type is not None:
            where.append("job_type = ?")
            params.append(job_type)
        params.append(limit)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT job_type, target_key, period, adjust, last_error, retry_count, last_failed_at
                FROM sync_failures
                WHERE {' AND '.join(where)}
                ORDER BY last_failed_at ASC, job_type ASC, target_key ASC
                LIMIT ?
                """,
                params,
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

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
        start_year = (start_date.year - 1) if start_date is not None else None
        end_year = end_date.year if end_date is not None else None
        all_files = self.parquet_store.kline_files(
            period=period,
            adjust=adjust,
            start_year=start_year,
            end_year=end_year,
        )
        if not all_files:
            return []

        valid_mas = sorted({p for p in (ma_periods or [5, 10, 20, 60]) if p >= 2})
        ma_exprs = ", ".join(
            f"ROUND(AVG(close) OVER (ORDER BY trade_date ROWS BETWEEN {n - 1} PRECEDING AND CURRENT ROW), 4) AS ma_{n}"
            for n in valid_mas
        )
        ma_select = f", {ma_exprs}" if ma_exprs else ""

        where_clauses = ["1=1"]
        filter_params: list[Any] = [symbol, period.value, adjust.value]

        if start_date is not None:
            where_clauses.append("trade_date >= ?")
            filter_params.append(start_date)
        if end_date is not None:
            where_clauses.append("trade_date <= ?")
            filter_params.append(end_date)
        filter_params.append(limit)

        def _run_query(target_files: list[Path]) -> list[dict[str, Any]]:
            files_sql = self._parquet_list_sql(target_files)
            sql = f"""
                WITH ordered AS (
                    SELECT
                        symbol, period, adjust, trade_date,
                        open, high, low, close, volume, amount,
                        amplitude, pct_change, change_amount, turnover_rate, source,
                        LAG(close) OVER (ORDER BY trade_date) AS prev_close
                    FROM read_parquet({files_sql})
                    WHERE symbol = ? AND period = ? AND adjust = ?
                ),
                series AS (
                    SELECT
                        symbol, period, adjust, trade_date,
                        open, high, low, close, volume, amount,
                        COALESCE(
                            amplitude,
                            CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                                 THEN ROUND((high - low) / prev_close * 100.0, 2)
                            END
                        ) AS amplitude,
                        COALESCE(
                            pct_change,
                            CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                                 THEN ROUND((close - prev_close) / prev_close * 100.0, 2)
                            END
                        ) AS pct_change,
                        COALESCE(
                            change_amount,
                            CASE WHEN prev_close IS NOT NULL
                                 THEN ROUND(close - prev_close, 4)
                            END
                        ) AS change_amount,
                        turnover_rate, source
                        {ma_select}
                    FROM ordered
                )
                SELECT *
                FROM series
                WHERE {' AND '.join(where_clauses)}
                ORDER BY trade_date DESC
                LIMIT ?
            """
            with self._lock:
                cur = self._conn.execute(sql, filter_params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

        # When querying recent daily bars without explicit start_date, read recent year partitions first
        # (6 years comfortably covers 1000 trading days + MA250 warmup) and fall back to all files if fewer.
        if start_date is None and period == KlinePeriod.DAILY and limit <= 1000 and len(all_files) > 6:
            rows = _run_query(all_files[-6:])
            if len(rows) < limit:
                rows = _run_query(all_files)
        else:
            rows = _run_query(all_files)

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

    def query_intraday(
        self,
        symbol: str,
        trade_date: date | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 2000,
    ) -> list[IntradayBar]:
        """Query stored 1-minute intraday bars for a stock or board symbol."""
        eff_start = trade_date if trade_date is not None else start_date
        eff_end = trade_date if trade_date is not None else end_date
        all_files = self.parquet_store.intraday_files(start_date=eff_start, end_date=eff_end)
        if not all_files:
            return []

        def _query_files(target_files: list[Path], row_limit: int) -> list[dict[str, Any]]:
            files_sql = self._parquet_list_sql(target_files)
            where_clauses = ["symbol = ?"]
            params: list[Any] = [symbol]
            if eff_start is not None:
                where_clauses.append("trade_date >= ?")
                params.append(eff_start)
            if eff_end is not None:
                where_clauses.append("trade_date <= ?")
                params.append(eff_end)
            params.append(row_limit)
            sql = f"""
                SELECT symbol, trade_date, trade_time, price, avg_price,
                       prev_close, volume, amount, pct_change, source
                FROM read_parquet({files_sql})
                WHERE {' AND '.join(where_clauses)}
                ORDER BY trade_date DESC, trade_time DESC
                LIMIT ?
            """
            with self._lock:
                cur = self._conn.execute(sql, params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

        if trade_date is None and start_date is None and end_date is None:
            # Default to the most recent trading day that has data for this symbol.
            rows: list[dict[str, Any]] = []
            for part_file in reversed(all_files):
                rows = _query_files([part_file], limit)
                if rows:
                    break
        else:
            rows = _query_files(all_files, limit)

        rows.reverse()
        return [
            IntradayBar(
                symbol=row["symbol"],
                trade_date=row["trade_date"],
                trade_time=row["trade_time"],
                price=row["price"],
                avg_price=row["avg_price"],
                prev_close=row["prev_close"],
                volume=row["volume"],
                amount=row["amount"],
                pct_change=row["pct_change"],
                source=row["source"],
            )
            for row in rows
        ]

    def upsert_stock_cyq_rows(self, rows: Sequence[tuple[Any, ...]]) -> int:
        """Persist precomputed daily CYQ row tuples into partitioned Parquet files."""
        return self.parquet_store.save_cyq_rows(rows)

    def upsert_stock_cyq(self, records: list[CyqRecord]) -> int:
        """Idempotently persist precomputed daily CYQ records into Parquet."""
        if not records:
            return 0
        rows = [
            (
                rec.symbol,
                rec.adjust.value,
                rec.summary.trade_date,
                rec.summary.close,
                rec.summary.benefit_part,
                rec.summary.avg_cost,
                rec.summary.cost_90_low,
                rec.summary.cost_90_high,
                rec.summary.concentration_90,
                rec.summary.cost_70_low,
                rec.summary.cost_70_high,
                rec.summary.concentration_70,
                json.dumps(
                    [[b.price, b.percent] for b in rec.distribution],
                    separators=(",", ":"),
                ),
                rec.data_quality.total_input_bars,
                rec.data_quality.valid_turnover_bars,
                rec.data_quality.missing_turnover_bars,
                rec.data_quality.turnover_coverage,
            )
            for rec in records
        ]
        return self.parquet_store.save_cyq_rows(rows)

    def delete_stock_cyq_dates(
        self,
        symbol: str,
        adjust: AdjustType,
        trade_dates: Sequence[date],
    ) -> int:
        """Delete stored CYQ rows for specific (symbol, adjust, trade_date) keys."""
        return self.parquet_store.delete_cyq_dates(symbol, adjust, trade_dates)

    def query_stock_cyq(
        self,
        symbol: str,
        adjust: AdjustType = AdjustType.QFQ,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 60,
        include_distribution: bool = True,
    ) -> CyqResult | None:
        """Query precomputed CYQ records from Parquet; returns None if no stored rows exist."""
        start_year = start_date.year if start_date is not None else None
        end_year = end_date.year if end_date is not None else None
        all_files = self.parquet_store.cyq_files(
            adjust=adjust,
            symbol=symbol,
            start_year=start_year,
            end_year=end_year,
        )
        if not all_files:
            return None

        where_clauses = ["symbol = ?", "adjust = ?"]
        params: list[Any] = [symbol, adjust.value]
        if start_date is not None:
            where_clauses.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where_clauses.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)

        def _run_query(target_files: list[Path]) -> list[dict[str, Any]]:
            files_sql = self._parquet_list_sql(target_files)
            sql = f"""
                SELECT
                    trade_date, close, benefit_part, avg_cost,
                    cost_90_low, cost_90_high, concentration_90,
                    cost_70_low, cost_70_high, concentration_70,
                    distribution_json, total_input_bars, valid_turnover_bars,
                    missing_turnover_bars, turnover_coverage
                FROM read_parquet({files_sql})
                WHERE {' AND '.join(where_clauses)}
                ORDER BY trade_date DESC
                LIMIT ?
            """
            with self._lock:
                cur = self._conn.execute(sql, params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

        if start_date is None and limit <= 500 and len(all_files) > 3:
            rows = _run_query(all_files[-3:])
            if len(rows) < limit:
                rows = _run_query(all_files)
        else:
            rows = _run_query(all_files)

        if not rows:
            return None

        rows.reverse()  # Ascending trade_date
        items = [
            CyqSummary(
                trade_date=r["trade_date"],
                close=r["close"],
                benefit_part=r["benefit_part"],
                avg_cost=r["avg_cost"],
                cost_90_low=r["cost_90_low"],
                cost_90_high=r["cost_90_high"],
                concentration_90=r["concentration_90"],
                cost_70_low=r["cost_70_low"],
                cost_70_high=r["cost_70_high"],
                concentration_70=r["concentration_70"],
            )
            for r in rows
        ]

        latest = rows[-1]
        distribution: list[CyqBin] = []
        distribution_date: date | None = None
        if include_distribution and latest.get("distribution_json"):
            raw_bins = json.loads(latest["distribution_json"])
            distribution = [CyqBin(price=float(p), percent=float(pct)) for p, pct in raw_bins]
            distribution_date = latest["trade_date"]

        return CyqResult(
            items=items,
            distribution_date=distribution_date,
            distribution=distribution,
            data_quality=CyqDataQuality(
                total_input_bars=int(latest["total_input_bars"]),
                valid_turnover_bars=int(latest["valid_turnover_bars"]),
                missing_turnover_bars=int(latest["missing_turnover_bars"]),
                turnover_coverage=float(latest["turnover_coverage"]),
            ),
        )

    def _scalar_int(self, sql: str) -> int:
        with self._lock:
            row = self._conn.execute(sql).fetchone()
        return int(row[0]) if row is not None else 0

    def query_indicators(
        self,
        symbol: str,
        period: KlinePeriod = KlinePeriod.DAILY,
        adjust: AdjustType = AdjustType.QFQ,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 500,
    ) -> dict[date, dict[str, float | None]]:
        """Query precomputed technical indicators from Parquet keyed by ``trade_date``."""
        start_year = start_date.year if start_date is not None else None
        end_year = end_date.year if end_date is not None else None
        all_files = self.parquet_store.indicator_files(
            period=period,
            adjust=adjust,
            start_year=start_year,
            end_year=end_year,
        )
        if not all_files:
            return {}

        where_clauses = ["symbol = ?", "period = ?", "adjust = ?"]
        params: list[Any] = [symbol, period.value, adjust.value]
        if start_date is not None:
            where_clauses.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where_clauses.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)

        def _run_query(target_files: list[Path]) -> list[dict[str, Any]]:
            files_sql = self._parquet_list_sql(target_files)
            sql = f"""
                SELECT
                    trade_date,
                    macd_dif, macd_dea, macd_hist,
                    kdj_k, kdj_d, kdj_j,
                    rsi6, rsi12, rsi24,
                    boll_upper, boll_mid, boll_lower
                FROM read_parquet({files_sql})
                WHERE {' AND '.join(where_clauses)}
                ORDER BY trade_date DESC
                LIMIT ?
            """
            with self._lock:
                cur = self._conn.execute(sql, params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

        if start_date is None and period == KlinePeriod.DAILY and limit <= 1000 and len(all_files) > 6:
            rows = _run_query(all_files[-6:])
            if len(rows) < limit:
                rows = _run_query(all_files)
        else:
            rows = _run_query(all_files)

        result: dict[date, dict[str, float | None]] = {}
        for row in rows:
            dt = row.pop("trade_date")
            result[dt] = row
        return result

    def query_auction(
        self,
        symbol: str,
        trade_date: date | None = None,
        limit: int = 200,
    ) -> list[AuctionTick]:
        """Query pre-market call-auction ticks for a stock (defaults to latest available day)."""
        all_files = self.parquet_store.auction_files(
            start_date=trade_date,
            end_date=trade_date,
        )
        if not all_files:
            return []

        def _query_files(target_files: list[Path]) -> list[dict[str, Any]]:
            files_sql = self._parquet_list_sql(target_files)
            where_clauses = ["symbol = ?"]
            params: list[Any] = [symbol]
            if trade_date is not None:
                where_clauses.append("trade_date = ?")
                params.append(trade_date)
            params.append(limit)
            sql = f"""
                SELECT symbol, trade_date, trade_time, price, prev_close,
                       volume, amount, deal_count, bs_flag, pct_change, source
                FROM read_parquet({files_sql})
                WHERE {' AND '.join(where_clauses)}
                ORDER BY trade_date DESC, trade_time DESC
                LIMIT ?
            """
            with self._lock:
                cur = self._conn.execute(sql, params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]

        if trade_date is None:
            rows: list[dict[str, Any]] = []
            for part_file in reversed(all_files):
                rows = _query_files([part_file])
                if rows:
                    break
        else:
            rows = _query_files(all_files)

        rows.reverse()
        return [
            AuctionTick(
                symbol=row["symbol"],
                trade_date=row["trade_date"],
                trade_time=row["trade_time"],
                price=row["price"],
                prev_close=row["prev_close"],
                volume=row["volume"],
                amount=row["amount"],
                deal_count=row["deal_count"],
                bs_flag=row["bs_flag"],
                pct_change=row["pct_change"],
                source=row["source"],
            )
            for row in rows
        ]

    # ---------- Personal Portfolio Ledger ----------

    @staticmethod
    def _fetchall_dicts(cur: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
        desc = cur.description or ()
        cols = [str(col[0]) for col in desc]
        return [dict(zip(cols, row, strict=False)) for row in cur.fetchall()]

    def list_portfolio_trades(self) -> list[dict[str, Any]]:
        """Return all portfolio trades ordered chronologically by ``trade_date, id``."""
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT
                    id, trade_type, symbol, trade_date, price, quantity,
                    fee, sync_cash, strategy_tag, note, created_at, updated_at
                FROM portfolio_trades
                ORDER BY trade_date ASC, id ASC
                """
            )
            return self._fetchall_dicts(cur)

    def insert_portfolio_trade(self, payload: Any) -> int:
        """Insert a new portfolio trade row and return its generated integer ID."""
        now = datetime.now()
        with self._lock:
            next_id = self._scalar_int("SELECT COALESCE(MAX(id), 0) + 1 FROM portfolio_trades")
            self._conn.execute(
                """
                INSERT INTO portfolio_trades (
                    id, trade_type, symbol, trade_date, price, quantity,
                    fee, sync_cash, strategy_tag, note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    next_id,
                    str(payload.trade_type.value),
                    payload.symbol,
                    payload.trade_date,
                    float(payload.price),
                    float(payload.quantity),
                    float(payload.fee),
                    bool(payload.sync_cash),
                    payload.strategy_tag,
                    payload.note,
                    now,
                    now,
                ],
            )
            return next_id

    def insert_portfolio_trades(self, payloads: list[Any]) -> list[int]:
        """Insert portfolio trade rows with sequential IDs in one batch and return the IDs."""
        if not payloads:
            return []
        now = datetime.now()
        with self._lock:
            next_id = self._scalar_int("SELECT COALESCE(MAX(id), 0) + 1 FROM portfolio_trades")
            ids = list(range(next_id, next_id + len(payloads)))
            self._conn.executemany(
                """
                INSERT INTO portfolio_trades (
                    id, trade_type, symbol, trade_date, price, quantity,
                    fee, sync_cash, strategy_tag, note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    [
                        row_id,
                        str(payload.trade_type.value),
                        payload.symbol,
                        payload.trade_date,
                        float(payload.price),
                        float(payload.quantity),
                        float(payload.fee),
                        bool(payload.sync_cash),
                        payload.strategy_tag,
                        payload.note,
                        now,
                        now,
                    ]
                    for row_id, payload in zip(ids, payloads, strict=True)
                ],
            )
            return ids

    def update_portfolio_trade(self, trade_id: int, payload: Any) -> bool:
        """Update an existing portfolio trade row by ID; return True if found."""
        now = datetime.now()
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM portfolio_trades WHERE id = ?", [trade_id]
            ).fetchone()
            if not row or not int(row[0]):
                return False
            self._conn.execute(
                """
                UPDATE portfolio_trades
                SET trade_type = ?, symbol = ?, trade_date = ?, price = ?, quantity = ?,
                    fee = ?, sync_cash = ?, strategy_tag = ?, note = ?, updated_at = ?
                WHERE id = ?
                """,
                [
                    str(payload.trade_type.value),
                    payload.symbol,
                    payload.trade_date,
                    float(payload.price),
                    float(payload.quantity),
                    float(payload.fee),
                    bool(payload.sync_cash),
                    payload.strategy_tag,
                    payload.note,
                    now,
                    trade_id,
                ],
            )
            return True

    def delete_portfolio_trade(self, trade_id: int) -> bool:
        """Delete a portfolio trade row by ID; return True if found and deleted."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM portfolio_trades WHERE id = ?", [trade_id]
            ).fetchone()
            if not row or not int(row[0]):
                return False
            self._conn.execute("DELETE FROM portfolio_trades WHERE id = ?", [trade_id])
            return True

    def get_stock_metadata_bulk(self, symbols: list[str]) -> dict[str, dict[str, Any]]:
        """Look up stock name, market, and industry for a list of standard symbols."""
        if not symbols:
            return {}
        placeholders = ", ".join("?" for _ in symbols)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT symbol, code, name, market, industry
                FROM stock_universe
                WHERE symbol IN ({placeholders})
                """,
                list(symbols),
            )
            rows = self._fetchall_dicts(cur)
        return {str(r["symbol"]): r for r in rows}

    def get_latest_prices_bulk(self, symbols: list[str]) -> dict[str, dict[str, Any]]:
        """Return latest unadjusted price, prev_close, pct_change, and date for symbols.

        Prefers the latest unadjusted (``none``) daily K-line bar (or ``qfq`` fallback),
        falling back to ``stock_latest_kline`` and ``realtime_snapshots`` when present.
        """
        if not symbols:
            return {}
        result: dict[str, dict[str, Any]] = {}
        placeholders = ", ".join("?" for _ in symbols)
        with self._lock:
            # 1. Cached stock_latest_kline (fast path)
            cur = self._conn.execute(
                f"""
                SELECT symbol, latest_trade_date, latest_close, latest_pct_change
                FROM stock_latest_kline
                WHERE symbol IN ({placeholders})
                """,
                list(symbols),
            )
            for r in self._fetchall_dicts(cur):
                result[str(r["symbol"])] = {
                    "price": float(r["latest_close"]),
                    "pct_change": (
                        float(r["latest_pct_change"])
                        if r.get("latest_pct_change") is not None
                        else None
                    ),
                    "prev_close": None,
                    "trade_date": r["latest_trade_date"],
                }

            # 2. Override with latest realtime_snapshots if fresher or missing
            cur = self._conn.execute(
                f"""
                SELECT symbol, price, prev_close, pct_change, quote_time
                FROM (
                    SELECT
                        symbol, price, prev_close, pct_change, quote_time,
                        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY quote_time DESC) AS rn
                    FROM realtime_snapshots
                    WHERE symbol IN ({placeholders}) AND price > 0
                )
                WHERE rn = 1
                """,
                list(symbols),
            )
            for r in self._fetchall_dicts(cur):
                sym = str(r["symbol"])
                snap_dt = r["quote_time"].date() if hasattr(r["quote_time"], "date") else None
                existing = result.get(sym)
                existing_dt = existing.get("trade_date") if existing else None
                if existing is None or (snap_dt is not None and (existing_dt is None or snap_dt >= existing_dt)):
                    result[sym] = {
                        "price": float(r["price"]),
                        "pct_change": (
                            float(r["pct_change"]) if r.get("pct_change") is not None else None
                        ),
                        "prev_close": (
                            float(r["prev_close"]) if r.get("prev_close") is not None else None
                        ),
                        "trade_date": snap_dt or existing_dt,
                    }

        # 3. For any symbol still missing (e.g., fresh DB without stock_latest_kline), query Parquet directly
        missing = [s for s in symbols if s not in result]
        for sym in missing:
            bars = self.query_klines_with_ma(
                symbol=sym, period=KlinePeriod.DAILY, adjust=AdjustType.NONE, ma_periods=[], limit=2
            )
            if not bars:
                bars = self.query_klines_with_ma(
                    symbol=sym, period=KlinePeriod.DAILY, adjust=AdjustType.QFQ, ma_periods=[], limit=2
                )
            if bars:
                last = bars[-1]
                prev_c = bars[-2].close if len(bars) >= 2 else None
                result[sym] = {
                    "price": float(last.close),
                    "pct_change": last.pct_change,
                    "prev_close": float(prev_c) if prev_c is not None else None,
                    "trade_date": last.trade_date,
                }
        return result

    def get_storage_stats(self) -> dict[str, Any]:
        """Return summary counts for UI dashboard."""
        kline_count = self.parquet_store.count_kline_rows()
        intraday_count = self.parquet_store.count_intraday_rows()
        indicator_count = self.parquet_store.count_indicator_rows()
        cyq_row_count = self.parquet_store.count_cyq_rows()
        auction_row_count = self.parquet_store.count_auction_rows()
        with self._lock:
            stock_count = self._scalar_int(
                f"SELECT COUNT(*) FROM stock_universe WHERE {self._active_stock_clause('')}"
            )
            snap_count = self._scalar_int("SELECT COUNT(*) FROM realtime_snapshots")
            board_count = self._scalar_int("SELECT COUNT(*) FROM concept_boards")
            industry_board_count = self._scalar_int(
                "SELECT COUNT(*) FROM concept_boards WHERE board_type = 'industry'"
            )
            concept_board_count = self._scalar_int(
                "SELECT COUNT(*) FROM concept_boards WHERE board_type = 'concept'"
            )
            board_member_count = self._scalar_int("SELECT COUNT(*) FROM board_members")
            market_index_count = self._scalar_int(
                "SELECT COUNT(*) FROM market_indices WHERE enabled = TRUE"
            )
            market_breadth_days = self._scalar_int("SELECT COUNT(*) FROM market_breadth_daily")
            market_capital_flow_days = self._scalar_int("SELECT COUNT(*) FROM market_capital_flow_daily")
            market_margin_days = self._scalar_int("SELECT COUNT(*) FROM market_margin_daily")
            index_valuation_rows = self._scalar_int("SELECT COUNT(*) FROM index_valuation_daily")
        return {
            "stock_count": stock_count,
            "kline_bar_count": kline_count,
            "intraday_bar_count": intraday_count,
            "indicator_row_count": indicator_count,
            "auction_row_count": auction_row_count,
            "realtime_snapshot_count": snap_count,
            "board_count": board_count,
            "industry_board_count": industry_board_count,
            "concept_board_count": concept_board_count,
            "board_member_count": board_member_count,
            "cyq_row_count": cyq_row_count,
            "market_index_count": market_index_count,
            "market_breadth_days": market_breadth_days,
            "market_capital_flow_days": market_capital_flow_days,
            "market_margin_days": market_margin_days,
            "index_valuation_rows": index_valuation_rows,
            "duckdb_path": str(self.db_path),
            "parquet_dir": str(self.parquet_store.parquet_dir),
        }

    # -------------------- Market Overview & Indices Storage --------------------

    def _seed_default_market_indices(self) -> None:
        now = datetime.now()
        rows = [
            (
                idx.symbol,
                idx.code,
                idx.name,
                idx.market,
                idx.category,
                idx.display_order,
                idx.enabled,
                now,
            )
            for idx in DEFAULT_MARKET_INDICES
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO market_indices
                (symbol, code, name, market, category, display_order, enabled, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol) DO NOTHING
                """,
                rows,
            )

    def upsert_market_indices(self, indices: Sequence[MarketIndexInfo]) -> int:
        if not indices:
            return 0
        now = datetime.now()
        rows = [
            (
                idx.symbol,
                idx.code,
                idx.name,
                idx.market,
                idx.category,
                idx.display_order,
                idx.enabled,
                now,
            )
            for idx in indices
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO market_indices
                (symbol, code, name, market, category, display_order, enabled, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol) DO UPDATE SET
                    code = excluded.code,
                    name = excluded.name,
                    market = excluded.market,
                    category = excluded.category,
                    display_order = excluded.display_order,
                    enabled = excluded.enabled,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def rebuild_index_latest_klines(self) -> int:
        """Backfill stock_latest_kline for market indices from daily NONE Parquet partitions."""
        files = self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.NONE)
        if not files:
            with self._lock:
                self._index_latest_kline_checked = True
            return 0
        files_sql = self._parquet_list_sql(files)
        now = datetime.now()
        with self._lock:
            self._conn.execute(
                f"""
                INSERT OR REPLACE INTO stock_latest_kline
                (symbol, latest_trade_date, latest_close, latest_pct_change, updated_at)
                WITH ranked AS (
                    SELECT
                        symbol,
                        trade_date,
                        close,
                        pct_change,
                        LAG(close) OVER (PARTITION BY symbol ORDER BY trade_date) AS prev_close,
                        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date DESC) AS rn
                    FROM read_parquet({files_sql})
                    WHERE period = '1d'
                      AND adjust = 'none'
                      AND regexp_matches(symbol, '^(?:000[0-9]{{3}}\\.SH|399[0-9]{{3}}\\.SZ|899[0-9]{{3}}\\.BJ)$')
                )
                SELECT
                    symbol,
                    trade_date,
                    close,
                    COALESCE(
                        pct_change,
                        CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                             THEN ROUND((close - prev_close) / prev_close * 100.0, 2)
                        END
                    ) AS latest_pct_change,
                    ?
                FROM ranked
                WHERE rn = 1
                """,
                [now],
            )
            self._index_latest_kline_checked = True
            return self._scalar_int(
                """
                SELECT COUNT(*) FROM stock_latest_kline l
                INNER JOIN market_indices m ON m.symbol = l.symbol
                """
            )

    def _ensure_index_latest_kline_populated(self) -> None:
        if self._index_latest_kline_checked:
            return
        with self._lock:
            if self._index_latest_kline_checked:
                return
            if (
                self._scalar_int(
                    """
                    SELECT COUNT(*) FROM stock_latest_kline l
                    INNER JOIN market_indices m ON m.symbol = l.symbol
                    """
                )
                > 0
            ):
                self._index_latest_kline_checked = True
                return
        if self.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.NONE):
            self.rebuild_index_latest_klines()
        else:
            with self._lock:
                self._index_latest_kline_checked = True

    def query_market_indices(
        self,
        *,
        q: str | None = None,
        category: str | None = None,
        enabled_only: bool = True,
    ) -> list[dict[str, Any]]:
        """Query tracked market indices enriched with latest realtime or daily K-line snapshots."""
        self._ensure_index_latest_kline_populated()
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if enabled_only:
            where.append("m.enabled = TRUE")
        if category and category.strip():
            where.append("m.category = ?")
            params.append(category.strip())
        if q and q.strip():
            like = f"%{q.strip()}%"
            where.append("(m.symbol ILIKE ? OR m.code ILIKE ? OR m.name ILIKE ?)")
            params.extend([like, like, like])

        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT
                    m.symbol,
                    m.code,
                    m.name,
                    m.market,
                    m.category,
                    m.display_order,
                    m.enabled,
                    CASE
                        WHEN r.price IS NOT NULL
                             AND (l.latest_trade_date IS NULL OR CAST(r.quote_time AS DATE) >= l.latest_trade_date)
                        THEN r.price
                        ELSE l.latest_close
                    END AS price,
                    CASE
                        WHEN r.price IS NOT NULL
                             AND (l.latest_trade_date IS NULL OR CAST(r.quote_time AS DATE) >= l.latest_trade_date)
                        THEN r.pct_change
                        ELSE l.latest_pct_change
                    END AS pct_change,
                    r.prev_close,
                    r.open,
                    r.high,
                    r.low,
                    r.volume,
                    r.amount,
                    r.quote_time,
                    l.latest_trade_date,
                    l.latest_close,
                    l.latest_pct_change,
                    COALESCE(r.source, 'kline') AS source
                FROM market_indices m
                LEFT JOIN realtime_snapshots r ON m.symbol = r.symbol
                LEFT JOIN stock_latest_kline l ON m.symbol = l.symbol
                WHERE {' AND '.join(where)}
                ORDER BY m.display_order ASC, m.symbol ASC
                """,
                params,
            )
            rows = self._fetchall_dicts(cur)

        for row in rows:
            price = row.get("price")
            prev_close = row.get("prev_close")
            pct = row.get("pct_change")
            if price is not None and prev_close is not None and prev_close > 0:
                row["change_amount"] = round(float(price) - float(prev_close), 2)
            elif price is not None and pct is not None and (100.0 + float(pct)) > 0:
                inferred_prev = float(price) / (1.0 + float(pct) / 100.0)
                row["change_amount"] = round(float(price) - inferred_prev, 2)
            else:
                row["change_amount"] = None
            quote_time = row.get("quote_time")
            latest_dt = row.get("latest_trade_date")
            if quote_time is not None and (
                latest_dt is None or quote_time.date() >= latest_dt
            ):
                row["trade_date"] = quote_time.date()
            else:
                row["trade_date"] = latest_dt
        return rows

    def upsert_market_breadth(self, items: Sequence[MarketBreadthDaily]) -> int:
        if not items:
            return 0
        now = datetime.now()
        rows = [
            (
                item.trade_date,
                int(item.up_count),
                int(item.down_count),
                int(item.flat_count),
                int(item.total_count),
                item.advance_ratio,
                int(item.limit_up_count),
                int(item.limit_down_count),
                int(item.up_over_5_count),
                int(item.down_over_5_count),
                item.median_pct_change,
                float(item.total_amount),
                float(item.sh_amount),
                float(item.sz_amount),
                float(item.bj_amount),
                item.amount_delta,
                item.amount_delta_pct,
                item.above_ma20_ratio,
                item.above_ma60_ratio,
                json.dumps(item.distribution, ensure_ascii=False),
                item.source,
                now,
            )
            for item in items
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO market_breadth_daily (
                    trade_date, up_count, down_count, flat_count, total_count,
                    advance_ratio, limit_up_count, limit_down_count,
                    up_over_5_count, down_over_5_count, median_pct_change,
                    total_amount, sh_amount, sz_amount, bj_amount,
                    amount_delta, amount_delta_pct,
                    above_ma20_ratio, above_ma60_ratio,
                    distribution_json, source, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (trade_date) DO UPDATE SET
                    up_count = excluded.up_count,
                    down_count = excluded.down_count,
                    flat_count = excluded.flat_count,
                    total_count = excluded.total_count,
                    advance_ratio = excluded.advance_ratio,
                    limit_up_count = excluded.limit_up_count,
                    limit_down_count = excluded.limit_down_count,
                    up_over_5_count = excluded.up_over_5_count,
                    down_over_5_count = excluded.down_over_5_count,
                    median_pct_change = excluded.median_pct_change,
                    total_amount = excluded.total_amount,
                    sh_amount = excluded.sh_amount,
                    sz_amount = excluded.sz_amount,
                    bj_amount = excluded.bj_amount,
                    amount_delta = excluded.amount_delta,
                    amount_delta_pct = excluded.amount_delta_pct,
                    above_ma20_ratio = COALESCE(excluded.above_ma20_ratio, market_breadth_daily.above_ma20_ratio),
                    above_ma60_ratio = COALESCE(excluded.above_ma60_ratio, market_breadth_daily.above_ma60_ratio),
                    distribution_json = excluded.distribution_json,
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def query_market_breadth(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 120,
    ) -> list[MarketBreadthDaily]:
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if start_date is not None:
            where.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT * FROM (
                    SELECT
                        trade_date, up_count, down_count, flat_count, total_count,
                        advance_ratio, limit_up_count, limit_down_count,
                        up_over_5_count, down_over_5_count, median_pct_change,
                        total_amount, sh_amount, sz_amount, bj_amount,
                        amount_delta, amount_delta_pct,
                        above_ma20_ratio, above_ma60_ratio,
                        distribution_json, source, updated_at
                    FROM market_breadth_daily
                    WHERE {' AND '.join(where)}
                    ORDER BY trade_date DESC
                    LIMIT ?
                ) sub
                ORDER BY trade_date ASC
                """,
                params,
            )
            rows = self._fetchall_dicts(cur)
        result: list[MarketBreadthDaily] = []
        for r in rows:
            dist_raw = r.pop("distribution_json", None)
            try:
                dist = json.loads(dist_raw) if dist_raw else {}
            except (TypeError, ValueError):
                dist = {}
            r["distribution"] = dist if isinstance(dist, dict) else {}
            result.append(MarketBreadthDaily(**r))
        return result

    def upsert_market_capital_flow(self, items: Sequence[MarketCapitalFlowDaily]) -> int:
        if not items:
            return 0
        now = datetime.now()
        rows = [
            (
                item.trade_date,
                float(item.main_net),
                float(item.super_large_net),
                float(item.large_net),
                float(item.medium_net),
                float(item.small_net),
                item.main_ratio,
                item.sh_main_net,
                item.sz_main_net,
                item.source,
                now,
            )
            for item in items
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO market_capital_flow_daily (
                    trade_date, main_net, super_large_net, large_net,
                    medium_net, small_net, main_ratio, sh_main_net, sz_main_net,
                    source, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (trade_date) DO UPDATE SET
                    main_net = excluded.main_net,
                    super_large_net = excluded.super_large_net,
                    large_net = excluded.large_net,
                    medium_net = excluded.medium_net,
                    small_net = excluded.small_net,
                    main_ratio = excluded.main_ratio,
                    sh_main_net = excluded.sh_main_net,
                    sz_main_net = excluded.sz_main_net,
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def query_market_capital_flow(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 120,
    ) -> list[MarketCapitalFlowDaily]:
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if start_date is not None:
            where.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT * FROM (
                    SELECT
                        trade_date, main_net, super_large_net, large_net,
                        medium_net, small_net, main_ratio, sh_main_net, sz_main_net,
                        source, updated_at
                    FROM market_capital_flow_daily
                    WHERE {' AND '.join(where)}
                    ORDER BY trade_date DESC
                    LIMIT ?
                ) sub
                ORDER BY trade_date ASC
                """,
                params,
            )
            rows = self._fetchall_dicts(cur)
        return [MarketCapitalFlowDaily(**r) for r in rows]

    def upsert_market_margin(self, items: Sequence[MarketMarginDaily]) -> int:
        if not items:
            return 0
        now = datetime.now()
        rows = [
            (
                item.trade_date,
                float(item.rz_balance),
                float(item.rz_buy),
                float(item.rz_repay),
                float(item.rz_net_buy),
                float(item.rq_balance),
                float(item.total_balance),
                item.balance_delta,
                item.source,
                now,
            )
            for item in items
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO market_margin_daily (
                    trade_date, rz_balance, rz_buy, rz_repay, rz_net_buy,
                    rq_balance, total_balance, balance_delta, source, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (trade_date) DO UPDATE SET
                    rz_balance = excluded.rz_balance,
                    rz_buy = excluded.rz_buy,
                    rz_repay = excluded.rz_repay,
                    rz_net_buy = excluded.rz_net_buy,
                    rq_balance = excluded.rq_balance,
                    total_balance = excluded.total_balance,
                    balance_delta = COALESCE(excluded.balance_delta, market_margin_daily.balance_delta),
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def query_market_margin(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 250,
    ) -> list[MarketMarginDaily]:
        where: list[str] = ["1=1"]
        params: list[Any] = []
        if start_date is not None:
            where.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT * FROM (
                    SELECT
                        trade_date, rz_balance, rz_buy, rz_repay, rz_net_buy,
                        rq_balance, total_balance, balance_delta, source, updated_at
                    FROM market_margin_daily
                    WHERE {' AND '.join(where)}
                    ORDER BY trade_date DESC
                    LIMIT ?
                ) sub
                ORDER BY trade_date ASC
                """,
                params,
            )
            rows = self._fetchall_dicts(cur)
        return [MarketMarginDaily(**r) for r in rows]

    def upsert_index_valuation(self, items: Sequence[IndexValuationDaily]) -> int:
        if not items:
            return 0
        now = datetime.now()
        rows = [
            (
                item.symbol,
                item.trade_date,
                item.pe_ttm,
                item.pb,
                item.dividend_yield,
                item.roe,
                item.source,
                now,
            )
            for item in items
        ]
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO index_valuation_daily (
                    symbol, trade_date, pe_ttm, pb, dividend_yield, roe, source, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol, trade_date) DO UPDATE SET
                    pe_ttm = COALESCE(excluded.pe_ttm, index_valuation_daily.pe_ttm),
                    pb = COALESCE(excluded.pb, index_valuation_daily.pb),
                    dividend_yield = COALESCE(excluded.dividend_yield, index_valuation_daily.dividend_yield),
                    roe = COALESCE(excluded.roe, index_valuation_daily.roe),
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
        return len(rows)

    def query_index_valuation(
        self,
        symbol: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 3000,
    ) -> list[IndexValuationDaily]:
        where: list[str] = ["symbol = ?"]
        params: list[Any] = [symbol]
        if start_date is not None:
            where.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            where.append("trade_date <= ?")
            params.append(end_date)
        params.append(limit)
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT * FROM (
                    SELECT symbol, trade_date, pe_ttm, pb, dividend_yield, roe, source, updated_at
                    FROM index_valuation_daily
                    WHERE {' AND '.join(where)}
                    ORDER BY trade_date DESC
                    LIMIT ?
                ) sub
                ORDER BY trade_date ASC
                """,
                params,
            )
            rows = self._fetchall_dicts(cur)
        return [IndexValuationDaily(**r) for r in rows]

    def query_realtime_stock_quotes_for_breadth(self) -> list[dict[str, Any]]:
        """Return active individual-stock realtime snapshots for live market breadth calculation."""
        with self._lock:
            cur = self._conn.execute(
                f"""
                SELECT
                    u.symbol,
                    u.code,
                    u.name,
                    u.market,
                    r.price,
                    r.prev_close,
                    r.pct_change,
                    r.volume,
                    r.amount,
                    r.pe_ttm,
                    r.pb,
                    r.total_mv,
                    r.quote_time
                FROM stock_universe u
                INNER JOIN realtime_snapshots r ON u.symbol = r.symbol
                WHERE {self._active_stock_clause('u')}
                  AND r.price > 0
                """
            )
            return self._fetchall_dicts(cur)

    def query_historical_breadth_from_klines(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[dict[str, Any]]:
        """Aggregate daily market breadth and MA20/MA60 above-ratios directly from daily NONE Parquets."""
        start_year = (start_date.year - 1) if start_date is not None else None
        end_year = end_date.year if end_date is not None else None
        files = self.parquet_store.kline_files(
            period=KlinePeriod.DAILY,
            adjust=AdjustType.NONE,
            start_year=start_year,
            end_year=end_year,
        )
        if not files:
            return []

        files_sql = self._parquet_list_sql(files)
        date_filters: list[str] = ["1=1"]
        params: list[Any] = []
        if start_date is not None:
            date_filters.append("trade_date >= ?")
            params.append(start_date)
        if end_date is not None:
            date_filters.append("trade_date <= ?")
            params.append(end_date)

        with self._lock:
            cur = self._conn.execute(
                f"""
                WITH base AS (
                    SELECT
                        k.symbol,
                        u.code,
                        u.name,
                        u.market,
                        k.trade_date,
                        k.close,
                        k.volume,
                        k.amount,
                        k.pct_change,
                        LAG(k.close) OVER (PARTITION BY k.symbol ORDER BY k.trade_date) AS prev_close,
                        AVG(k.close) OVER (
                            PARTITION BY k.symbol ORDER BY k.trade_date
                            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
                        ) AS ma20,
                        COUNT(k.close) OVER (
                            PARTITION BY k.symbol ORDER BY k.trade_date
                            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
                        ) AS cnt20,
                        AVG(k.close) OVER (
                            PARTITION BY k.symbol ORDER BY k.trade_date
                            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
                        ) AS ma60,
                        COUNT(k.close) OVER (
                            PARTITION BY k.symbol ORDER BY k.trade_date
                            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
                        ) AS cnt60
                    FROM read_parquet({files_sql}) k
                    INNER JOIN stock_universe u ON k.symbol = u.symbol
                    WHERE k.period = '1d'
                      AND k.adjust = 'none'
                      AND k.close > 0
                      AND {self._active_stock_clause('u')}
                ),
                enriched AS (
                    SELECT
                        trade_date,
                        market,
                        code,
                        name,
                        close,
                        amount,
                        COALESCE(
                            pct_change,
                            CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                                 THEN (close - prev_close) / prev_close * 100.0
                            END
                        ) AS eff_pct,
                        CASE
                            WHEN UPPER(name) LIKE '%ST%' THEN 4.85
                            WHEN market = 'BJ' OR LEFT(code, 2) IN ('43','83','87','88','92') THEN 29.5
                            WHEN LEFT(code, 3) IN ('688','689') OR LEFT(code, 2) = '30' THEN 19.8
                            ELSE 9.85
                        END AS limit_thr,
                        CASE WHEN cnt20 >= 20 THEN (CASE WHEN close > ma20 THEN 1 ELSE 0 END) END AS above_ma20,
                        CASE WHEN cnt60 >= 60 THEN (CASE WHEN close > ma60 THEN 1 ELSE 0 END) END AS above_ma60
                    FROM base
                    WHERE {' AND '.join(date_filters)}
                      AND (volume > 0 OR amount > 0)
                )
                SELECT
                    trade_date,
                    COUNT(*) AS total_count,
                    SUM(CASE WHEN eff_pct > 0 THEN 1 ELSE 0 END) AS up_count,
                    SUM(CASE WHEN eff_pct < 0 THEN 1 ELSE 0 END) AS down_count,
                    SUM(CASE WHEN eff_pct = 0 OR eff_pct IS NULL THEN 1 ELSE 0 END) AS flat_count,
                    SUM(CASE WHEN eff_pct >= limit_thr THEN 1 ELSE 0 END) AS limit_up_count,
                    SUM(CASE WHEN eff_pct <= -limit_thr THEN 1 ELSE 0 END) AS limit_down_count,
                    SUM(CASE WHEN eff_pct >= 5.0 THEN 1 ELSE 0 END) AS up_over_5_count,
                    SUM(CASE WHEN eff_pct <= -5.0 THEN 1 ELSE 0 END) AS down_over_5_count,
                    MEDIAN(eff_pct) AS median_pct_change,
                    SUM(COALESCE(amount, 0.0)) AS total_amount,
                    SUM(CASE WHEN market = 'SH' THEN COALESCE(amount, 0.0) ELSE 0.0 END) AS sh_amount,
                    SUM(CASE WHEN market = 'SZ' THEN COALESCE(amount, 0.0) ELSE 0.0 END) AS sz_amount,
                    SUM(CASE WHEN market = 'BJ' THEN COALESCE(amount, 0.0) ELSE 0.0 END) AS bj_amount,
                    AVG(above_ma20) AS above_ma20_ratio,
                    AVG(above_ma60) AS above_ma60_ratio,
                    SUM(CASE WHEN eff_pct < -9.0 THEN 1 ELSE 0 END) AS b_lt_n9,
                    SUM(CASE WHEN eff_pct >= -9.0 AND eff_pct < -7.0 THEN 1 ELSE 0 END) AS b_n9_n7,
                    SUM(CASE WHEN eff_pct >= -7.0 AND eff_pct < -5.0 THEN 1 ELSE 0 END) AS b_n7_n5,
                    SUM(CASE WHEN eff_pct >= -5.0 AND eff_pct < -3.0 THEN 1 ELSE 0 END) AS b_n5_n3,
                    SUM(CASE WHEN eff_pct >= -3.0 AND eff_pct < 0.0 THEN 1 ELSE 0 END) AS b_n3_0,
                    SUM(CASE WHEN eff_pct = 0.0 THEN 1 ELSE 0 END) AS b_0,
                    SUM(CASE WHEN eff_pct > 0.0 AND eff_pct <= 3.0 THEN 1 ELSE 0 END) AS b_0_3,
                    SUM(CASE WHEN eff_pct > 3.0 AND eff_pct <= 5.0 THEN 1 ELSE 0 END) AS b_3_5,
                    SUM(CASE WHEN eff_pct > 5.0 AND eff_pct <= 7.0 THEN 1 ELSE 0 END) AS b_5_7,
                    SUM(CASE WHEN eff_pct > 7.0 AND eff_pct <= 9.0 THEN 1 ELSE 0 END) AS b_7_9,
                    SUM(CASE WHEN eff_pct > 9.0 THEN 1 ELSE 0 END) AS b_gt_9
                FROM enriched
                GROUP BY trade_date
                ORDER BY trade_date ASC
                """,
                params,
            )
            return self._fetchall_dicts(cur)

    def upsert_shortline_snapshot(self, snapshot: ShortlineSnapshot) -> dict[str, int]:
        """Persist a full daily shortline snapshot (market stats, limit ladder, theme strength)."""
        now = datetime.now()
        td = snapshot.trade_date
        ms = snapshot.market_stat
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO shortline_market_stats (
                    trade_date, up_count, down_count, neutral_count, suspended_count,
                    total_count, limit_up_count, limit_down_count, touched_count,
                    lianban_count, highest_ladder, total_amount, total_volume,
                    total_market_cap, source, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (trade_date) DO UPDATE SET
                    up_count = EXCLUDED.up_count,
                    down_count = EXCLUDED.down_count,
                    neutral_count = EXCLUDED.neutral_count,
                    suspended_count = EXCLUDED.suspended_count,
                    total_count = EXCLUDED.total_count,
                    limit_up_count = EXCLUDED.limit_up_count,
                    limit_down_count = EXCLUDED.limit_down_count,
                    touched_count = EXCLUDED.touched_count,
                    lianban_count = EXCLUDED.lianban_count,
                    highest_ladder = EXCLUDED.highest_ladder,
                    total_amount = EXCLUDED.total_amount,
                    total_volume = EXCLUDED.total_volume,
                    total_market_cap = EXCLUDED.total_market_cap,
                    source = EXCLUDED.source,
                    updated_at = EXCLUDED.updated_at
                """,
                [
                    td,
                    ms.up_count,
                    ms.down_count,
                    ms.neutral_count,
                    ms.suspended_count,
                    ms.total_count,
                    ms.limit_up_count,
                    ms.limit_down_count,
                    ms.touched_count,
                    ms.lianban_count,
                    ms.highest_ladder,
                    ms.total_amount,
                    ms.total_volume,
                    ms.total_market_cap,
                    ms.source,
                    now,
                ],
            )
            self._conn.execute("DELETE FROM shortline_limit_ladder WHERE trade_date = ?", [td])
            if snapshot.limit_ladder:
                self._conn.executemany(
                    """
                    INSERT INTO shortline_limit_ladder (
                        trade_date, symbol, stock_name, ladder_level, limit_board_text,
                        limit_status, limit_up_streak_days, year_limit_up_days,
                        pre_close, open_price, open_change_pct, open_amount,
                        opening_rush, open_volume_ratio, seal_amount,
                        seal_to_amount_ratio, seal_to_float_ratio, float_market_value,
                        pe_ttm, source, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        [
                            td,
                            r.symbol,
                            r.stock_name,
                            r.ladder_level,
                            r.limit_board_text,
                            r.limit_status,
                            r.limit_up_streak_days,
                            r.year_limit_up_days,
                            r.pre_close,
                            r.open_price,
                            r.open_change_pct,
                            r.open_amount,
                            r.opening_rush,
                            r.open_volume_ratio,
                            r.seal_amount,
                            r.seal_to_amount_ratio,
                            r.seal_to_float_ratio,
                            r.float_market_value,
                            r.pe_ttm,
                            r.source,
                            now,
                        ]
                        for r in snapshot.limit_ladder
                    ],
                )
            self._conn.execute("DELETE FROM shortline_theme_strength WHERE trade_date = ?", [td])
            if snapshot.theme_strength:
                self._conn.executemany(
                    """
                    INSERT INTO shortline_theme_strength (
                        trade_date, rank, topic_id, topic_name, limit_up_count,
                        highest_ladder_level, lianban_count, total_seal_amount,
                        leader_symbol, leader_name, leader_ladder_level, source, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        [
                            td,
                            t.rank,
                            t.topic_id,
                            t.topic_name,
                            t.limit_up_count,
                            t.highest_ladder_level,
                            t.lianban_count,
                            t.total_seal_amount,
                            t.leader_symbol,
                            t.leader_name,
                            t.leader_ladder_level,
                            t.source,
                            now,
                        ]
                        for t in snapshot.theme_strength
                    ],
                )
        return {
            "ladder_rows": len(snapshot.limit_ladder),
            "theme_rows": len(snapshot.theme_strength),
        }

    def query_shortline_dates(self, limit: int = 30) -> list[str]:
        """Return available shortline snapshot dates in descending order."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT trade_date
                FROM shortline_market_stats
                ORDER BY trade_date DESC
                LIMIT ?
                """,
                [max(1, limit)],
            ).fetchall()
        return [str(r[0]) for r in rows]

    def query_shortline_overview(self, trade_date: date | None = None) -> dict[str, Any]:
        """Return shortline market stats, limit ladder, and theme strength for a trading day."""
        available = self.query_shortline_dates(limit=30)
        if not available:
            return {
                "trade_date": None,
                "available_dates": [],
                "market_stat": None,
                "limit_ladder": [],
                "theme_strength": [],
            }
        target_str = str(trade_date) if trade_date is not None else available[0]
        with self._lock:
            stat_rows = self._fetchall_dicts(
                self._conn.execute(
                    "SELECT * FROM shortline_market_stats WHERE trade_date = ?",
                    [target_str],
                )
            )
            ladder_rows = self._fetchall_dicts(
                self._conn.execute(
                    """
                    SELECT
                        l.trade_date,
                        l.symbol,
                        COALESCE(NULLIF(l.stock_name, ''), u.name, '') AS stock_name,
                        l.ladder_level,
                        l.limit_board_text,
                        l.limit_status,
                        l.limit_up_streak_days,
                        l.year_limit_up_days,
                        l.pre_close,
                        l.open_price,
                        l.open_change_pct,
                        l.open_amount,
                        l.opening_rush,
                        l.open_volume_ratio,
                        l.seal_amount,
                        l.seal_to_amount_ratio,
                        l.seal_to_float_ratio,
                        l.float_market_value,
                        l.pe_ttm,
                        l.source
                    FROM shortline_limit_ladder l
                    LEFT JOIN stock_universe u ON l.symbol = u.symbol
                    WHERE l.trade_date = ?
                    ORDER BY
                        CASE WHEN l.limit_status = 'sealed' THEN 0 ELSE 1 END ASC,
                        l.ladder_level DESC,
                        COALESCE(l.seal_amount, 0) DESC,
                        l.symbol ASC
                    """,
                    [target_str],
                )
            )
            theme_rows = self._fetchall_dicts(
                self._conn.execute(
                    """
                    SELECT
                        t.trade_date,
                        t.rank,
                        t.topic_id,
                        t.topic_name,
                        t.limit_up_count,
                        t.highest_ladder_level,
                        t.lianban_count,
                        t.total_seal_amount,
                        t.leader_symbol,
                        COALESCE(NULLIF(t.leader_name, ''), u.name, '') AS leader_name,
                        t.leader_ladder_level,
                        t.source
                    FROM shortline_theme_strength t
                    LEFT JOIN stock_universe u ON t.leader_symbol = u.symbol
                    WHERE t.trade_date = ?
                    ORDER BY t.rank ASC
                    """,
                    [target_str],
                )
            )
        return {
            "trade_date": target_str if stat_rows else None,
            "available_dates": available,
            "market_stat": stat_rows[0] if stat_rows else None,
            "limit_ladder": ladder_rows,
            "theme_strength": theme_rows,
        }
