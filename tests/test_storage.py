from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import pytest

from ashare_crawler.models.market import (
    AdjustType,
    BoardMember,
    BoardType,
    ConceptBoard,
    KlineBar,
    KlinePeriod,
    StockInfo,
)
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore


def test_parquet_upsert_and_duckdb_ma_calculation(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        base = date(2026, 12, 1)
        bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=base + timedelta(days=i),
                open=10.0 + i,
                high=11.0 + i,
                low=9.0 + i,
                close=10.0 + i,
                volume=1000.0,
                amount=10000.0,
                source="eastmoney",
            )
            for i in range(10)
        ]

        # Write twice to verify idempotent deduplication
        pq_store.save_klines(bars)
        pq_store.save_klines(bars)
        db_store.refresh_views()

        result = db_store.query_klines_with_ma(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            ma_periods=[5, 10],
        )
        assert len(result) == 10
        # Day 5 (index 4): closes = 10, 11, 12, 13, 14 -> MA5 = 12.0
        assert result[4].ma5 == 12.0
        # Day 10 (index 9): closes = 10..19 -> MA10 = 14.5, MA5 (15..19) = 17.0
        assert result[9].ma5 == 17.0
        assert result[9].ma10 == 14.5

        # Verify derived fields (change_amount, pct_change, amplitude) auto-filled
        # Day 2 (index 1): prev_close=10.0, close=11.0, high=12.0, low=10.0
        assert result[1].change_amount == 1.0
        assert result[1].pct_change == 10.0
        assert result[1].amplitude == 20.0

        # Verify cross-year LAG derivation in DuckDB query
        pq_store.save_klines(
            [
                KlineBar(
                    symbol="600519.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2027, 1, 4),
                    open=20.0,
                    high=22.0,
                    low=19.0,
                    close=20.9,
                    volume=1000.0,
                    amount=0.0,
                    source="sina",
                )
            ]
        )
        db_store.refresh_views()
        cross = db_store.query_klines_with_ma(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            start_date=date(2027, 1, 1),
        )
        assert len(cross) == 1
        # prev_close is 19.0 (2026-12-10), close=20.9 -> change=1.9, pct=10.0%, amp=(22-19)/19=15.79%
        assert cross[0].change_amount == 1.9
        assert cross[0].pct_change == 10.0
        assert cross[0].amplitude == 15.79

        # Verify industry/concept boards & bidirectional member queries
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="BK0477",
                    board_name="酿酒行业",
                    board_type=BoardType.INDUSTRY,
                    pct_change=2.5,
                    leading_stock="贵州茅台",
                    up_count=30,
                    down_count=5,
                    stock_count=35,
                    source="eastmoney",
                ),
                ConceptBoard(
                    board_code="BK0800",
                    board_name="人工智能",
                    board_type=BoardType.CONCEPT,
                    pct_change=4.1,
                    leading_stock="科大讯飞",
                    up_count=80,
                    down_count=10,
                    stock_count=90,
                    source="eastmoney",
                ),
            ]
        )
        assert len(db_store.query_boards(board_type=BoardType.INDUSTRY)) == 1
        assert len(db_store.query_boards(board_type=BoardType.CONCEPT)) == 1

        db_store.replace_board_members(
            "BK0477",
            [
                BoardMember(board_code="BK0477", board_type=BoardType.INDUSTRY, symbol="600519.SH", stock_name="贵州茅台", source="eastmoney"),
                BoardMember(board_code="BK0477", board_type=BoardType.INDUSTRY, symbol="000858.SZ", stock_name="五粮液", source="eastmoney"),
            ],
        )
        assert len(db_store.query_board_members("BK0477")) == 2
        stock_boards = db_store.query_stock_boards("600519.SH")
        assert len(stock_boards) == 1
        assert stock_boards[0]["board_name"] == "酿酒行业"
    finally:
        db_store.close()


def test_duckdb_bulk_checkpoints(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        db_store.update_checkpoints_bulk(
            [
                ("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, date(2026, 12, 16)),
                ("600519.SH", KlinePeriod.DAILY, AdjustType.HFQ, date(2026, 12, 15)),
                ("000001.SZ", KlinePeriod.DAILY, AdjustType.QFQ, date(2026, 12, 17)),
            ]
        )

        loaded = db_store.get_checkpoints_bulk(
            symbols=["600519.SH", "000001.SZ", "300750.SZ"],
            periods=[KlinePeriod.DAILY],
            adjusts=[AdjustType.QFQ, AdjustType.HFQ],
        )
        assert loaded == {
            ("600519.SH", "1d", "qfq"): date(2026, 12, 16),
            ("600519.SH", "1d", "hfq"): date(2026, 12, 15),
            ("000001.SZ", "1d", "qfq"): date(2026, 12, 17),
        }

        # Upsert updates existing checkpoint in bulk
        db_store.update_checkpoints_bulk(
            [("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, date(2026, 12, 17))]
        )
        assert db_store.get_checkpoint("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ) == date(2026, 12, 17)
    finally:
        db_store.close()


def test_duckdb_transaction_commits_and_rolls_back(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    bar = KlineBar(
        symbol="600519.SH",
        period=KlinePeriod.DAILY,
        adjust=AdjustType.QFQ,
        trade_date=date(2026, 12, 17),
        open=100.0,
        high=105.0,
        low=99.0,
        close=104.0,
        pct_change=4.0,
        source="eastmoney",
    )

    try:
        with pytest.raises(RuntimeError, match="boom"):
            with db_store.transaction():
                db_store.upsert_stock_latest_klines([bar])
                db_store.update_checkpoint(
                    "600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, bar.trade_date
                )
                raise RuntimeError("boom")

        assert db_store.get_checkpoint("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ) is None
        assert db_store._conn.execute("SELECT COUNT(*) FROM stock_latest_kline").fetchone() == (0,)

        with db_store.transaction():
            db_store.upsert_stock_latest_klines([bar])
            db_store.update_checkpoint("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, bar.trade_date)

        assert (
            db_store.get_checkpoint("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ)
            == bar.trade_date
        )
        assert db_store._conn.execute("SELECT COUNT(*) FROM stock_latest_kline").fetchone() == (1,)
    finally:
        db_store.close()


def test_duckdb_stocks_and_boards_pagination_and_counts(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        stocks = [
            StockInfo(
                symbol=f"{600000 + i:06d}.SH",
                code=f"{600000 + i:06d}",
                name=f"测试股{i}",
                market="SH",
                source="eastmoney",
            )
            for i in range(5)
        ]
        db_store.upsert_stocks(stocks)

        assert db_store.count_stocks() == 5
        assert db_store.count_stocks(q="测试股2") == 1
        assert db_store.count_stocks(q="   ") == 5

        p1 = db_store.query_stocks(limit=2, offset=0)
        p2 = db_store.query_stocks(limit=2, offset=2)
        p3 = db_store.query_stocks(limit=2, offset=4)
        assert [s["symbol"] for s in p1 + p2 + p3] == [s.symbol for s in stocks]

        boards = [
            ConceptBoard(
                board_code=f"BK010{i}",
                board_name=f"行业板块{i}",
                board_type=BoardType.INDUSTRY,
                pct_change=1.5,  # identical pct_change to verify deterministic tie-break
                source="eastmoney",
            )
            for i in range(4)
        ] + [
            ConceptBoard(
                board_code=f"BK020{i}",
                board_name=f"概念板块{i}",
                board_type=BoardType.CONCEPT,
                pct_change=2.0 - i * 0.5,
                source="eastmoney",
            )
            for i in range(3)
        ]
        db_store.upsert_boards(boards)

        assert db_store.count_boards() == 7
        assert db_store.count_boards(board_type=BoardType.INDUSTRY) == 4
        assert db_store.count_boards(board_type=BoardType.CONCEPT) == 3
        assert db_store.count_boards(board_type=BoardType.CONCEPT, q="概念板块1") == 1

        ind_p1 = db_store.query_boards(board_type=BoardType.INDUSTRY, limit=2, offset=0)
        ind_p2 = db_store.query_boards(board_type=BoardType.INDUSTRY, limit=2, offset=2)
        assert [b["board_code"] for b in ind_p1 + ind_p2] == ["BK0100", "BK0101", "BK0102", "BK0103"]
    finally:
        db_store.close()


def test_parquet_partition_pruning_row_count_cache_and_latest_kline(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="600519.SH",
                    code="600519",
                    name="贵州茅台",
                    market="SH",
                    source="eastmoney",
                )
            ]
        )

        # Write 8 years of daily QFQ bars + 1 weekly + 1 HFQ bar
        daily_bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=date(2019 + i, 12, 15),
                open=100.0 + i * 10,
                high=105.0 + i * 10,
                low=95.0 + i * 10,
                close=100.0 + i * 10,
                source="eastmoney",
            )
            for i in range(8)  # 2019..2026
        ]
        extra_bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.WEEKLY,
                adjust=AdjustType.QFQ,
                trade_date=date(2026, 12, 11),
                open=160.0,
                high=170.0,
                low=155.0,
                close=165.0,
                source="eastmoney",
            ),
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.HFQ,
                trade_date=date(2026, 12, 15),
                open=1000.0,
                high=1050.0,
                low=990.0,
                close=1020.0,
                source="eastmoney",
            ),
        ]
        pq_store.save_klines(daily_bars + extra_bars)

        # Verify partition file pruning
        qfq_daily_files = pq_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.QFQ)
        assert len(qfq_daily_files) == 8
        recent_files = pq_store.kline_files(
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            start_year=2024,
            end_year=2026,
        )
        assert len(recent_files) == 3
        assert len(pq_store.kline_files(period=KlinePeriod.WEEKLY, adjust=AdjustType.QFQ)) == 1
        assert len(pq_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.HFQ)) == 1

        # Verify footer row count cache and update on new write
        assert pq_store.count_kline_rows() == 10
        assert db_store.get_storage_stats()["kline_bar_count"] == 10

        # Cold-start automatic backfill into stock_latest_kline
        stocks = db_store.query_stocks(limit=10)
        assert stocks[0]["latest_trade_date"] == date(2026, 12, 15)
        assert stocks[0]["latest_close"] == 170.0
        # prev close is 160.0 (2025-12-15) -> (170 - 160) / 160 * 100 = 6.25%
        assert stocks[0]["latest_pct_change"] == 6.25

        # Older backfill bars must NOT overwrite newer materialized latest_close
        db_store.upsert_stock_latest_klines(
            [
                KlineBar(
                    symbol="600519.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2020, 6, 1),
                    open=50.0,
                    high=55.0,
                    low=48.0,
                    close=52.0,
                    pct_change=1.0,
                    source="eastmoney",
                )
            ]
        )
        stocks_after_old = db_store.query_stocks(limit=10)
        assert stocks_after_old[0]["latest_trade_date"] == date(2026, 12, 15)
        assert stocks_after_old[0]["latest_close"] == 170.0

        # Newer bar DOES update materialized latest_close
        newer_bar = KlineBar(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            trade_date=date(2026, 12, 16),
            open=171.0,
            high=176.0,
            low=170.0,
            close=175.0,
            pct_change=2.94,
            source="eastmoney",
        )
        pq_store.save_klines([newer_bar])
        db_store.upsert_stock_latest_klines([newer_bar])
        assert pq_store.count_kline_rows() == 11
        stocks_after_new = db_store.query_stocks(limit=10)
        assert stocks_after_new[0]["latest_trade_date"] == date(2026, 12, 16)
        assert stocks_after_new[0]["latest_close"] == 175.0
        assert stocks_after_new[0]["latest_pct_change"] == 2.94

        # include_latest=False skips latest columns
        plain = db_store.query_stocks(limit=10, include_latest=False)
        assert plain[0]["latest_close"] is None

        # Multi-year query with limit fallback across >6 partitions returns exact count
        bars_all = db_store.query_klines_with_ma(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            ma_periods=[2],
            limit=9,
        )
        assert len(bars_all) == 9
        assert bars_all[0].trade_date == date(2019, 12, 15)
        assert bars_all[-1].trade_date == date(2026, 12, 16)
    finally:
        db_store.close()


def test_upsert_stocks_preserves_existing_fields_when_missing(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="600519.SH",
                    code="600519",
                    name="贵州茅台",
                    market="SH",
                    industry="制造业",
                    list_date=date(2001, 8, 27),
                    status="listed",
                    source="eastmoney",
                )
            ]
        )
        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="600519.SH",
                    code="600519",
                    name="贵州茅台",
                    market="SH",
                    status="listed",
                    source="sina",
                )
            ]
        )

        row = db_store._conn.execute(
            "SELECT industry, list_date, source FROM stock_universe WHERE symbol = ?",
            ["600519.SH"],
        ).fetchone()
        assert row == ("制造业", date(2001, 8, 27), "sina")

        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="600519.SH",
                    code="600519",
                    name="贵州茅台",
                    market="SH",
                    industry="酒饮料",
                    list_date=date(2001, 8, 28),
                    status="listed",
                    source="exchange",
                )
            ]
        )
        row = db_store._conn.execute(
            "SELECT industry, list_date, source FROM stock_universe WHERE symbol = ?",
            ["600519.SH"],
        ).fetchone()
        assert row == ("酒饮料", date(2001, 8, 28), "exchange")
    finally:
        db_store.close()


def test_duckdb_concurrent_queries_and_transactions_are_serialized(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    stocks = [
        StockInfo(
            symbol=f"{600000 + i:06d}.SH",
            code=f"{600000 + i:06d}",
            name=f"并发股{i}",
            market="SH",
            source="eastmoney",
        )
        for i in range(10)
    ]
    bar = KlineBar(
        symbol="600000.SH",
        period=KlinePeriod.DAILY,
        adjust=AdjustType.QFQ,
        trade_date=date(2026, 12, 17),
        open=10.0,
        high=10.5,
        low=9.8,
        close=10.2,
        pct_change=2.0,
        source="eastmoney",
    )
    db_store.upsert_stocks(stocks)

    errors: list[Exception] = []

    def writer() -> None:
        try:
            for _ in range(10):
                with db_store.transaction():
                    db_store.upsert_stock_latest_klines([bar])
                    db_store.update_checkpoint(
                        "600000.SH", KlinePeriod.DAILY, AdjustType.QFQ, bar.trade_date
                    )
        except Exception as exc:
            errors.append(exc)

    def reader() -> None:
        try:
            for _ in range(10):
                rows = db_store.query_stocks(limit=50, include_latest=False)
                assert len(rows) == len(stocks)
                assert db_store.count_stocks() == len(stocks)
        except Exception as exc:
            errors.append(exc)

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(writer) for _ in range(4)]
            futures += [pool.submit(reader) for _ in range(4)]
            for future in futures:
                future.result()
        assert errors == []
        assert (
            db_store.get_checkpoint("600000.SH", KlinePeriod.DAILY, AdjustType.QFQ)
            == bar.trade_date
        )
        assert db_store._conn.execute("SELECT COUNT(*) FROM stock_latest_kline").fetchone() == (1,)
    finally:
        db_store.close()


def test_parquet_and_duckdb_intraday_upsert_and_query(tmp_path):
    from ashare_crawler.models.market import IntradayBar

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        day1 = date(2026, 12, 18)
        day2 = date(2026, 12, 21)
        bars = [
            IntradayBar(
                symbol="600519.SH",
                trade_date=day1,
                trade_time="09:30",
                price=1500.0,
                avg_price=1500.0,
                prev_close=1490.0,
                volume=1000.0,
                amount=1500000.0,
                pct_change=0.67,
                source="ths",
            ),
            IntradayBar(
                symbol="600519.SH",
                trade_date=day2,
                trade_time="09:30",
                price=1515.0,
                avg_price=1515.0,
                prev_close=1500.0,
                volume=2000.0,
                amount=3030000.0,
                pct_change=1.0,
                source="ths",
            ),
            IntradayBar(
                symbol="600519.SH",
                trade_date=day2,
                trade_time="09:31",
                price=1520.0,
                avg_price=1517.5,
                prev_close=1500.0,
                volume=3000.0,
                amount=4560000.0,
                pct_change=1.33,
                source="ths",
            ),
            IntradayBar(
                symbol="ths_881155",
                trade_date=day2,
                trade_time="09:30",
                price=1414.0,
                prev_close=1400.0,
                volume=10000.0,
                amount=90000000.0,
                pct_change=1.0,
                source="ths",
            ),
        ]
        pq_store.save_intraday(bars)
        # Re-saving updated 09:31 bar should deduplicate idempotently
        pq_store.save_intraday(
            [
                IntradayBar(
                    symbol="600519.SH",
                    trade_date=day2,
                    trade_time="09:31",
                    price=1525.0,
                    avg_price=1520.0,
                    prev_close=1500.0,
                    volume=3500.0,
                    amount=5337500.0,
                    pct_change=1.67,
                    source="ths",
                )
            ]
        )
        db_store.refresh_views()

        assert pq_store.count_intraday_rows() == 4
        assert db_store.get_storage_stats()["intraday_bar_count"] == 4

        # Default query returns latest trading day for that symbol
        latest = db_store.query_intraday("600519.SH")
        assert len(latest) == 2
        assert [b.trade_time for b in latest] == ["09:30", "09:31"]
        assert latest[1].price == 1525.0

        # Query specific historical date
        hist = db_store.query_intraday("600519.SH", trade_date=day1)
        assert len(hist) == 1
        assert hist[0].trade_date == day1

        # Query across date range
        multi = db_store.query_intraday("600519.SH", start_date=day1, end_date=day2)
        assert len(multi) == 3

        # Board intraday query
        board = db_store.query_intraday("ths_881155")
        assert len(board) == 1
        assert board[0].symbol == "ths_881155"
    finally:
        db_store.close()


def test_boards_and_members_enriched_from_latest_klines(tmp_path):
    """THS boards with NULL stats fall back to latest board K-line and member stats."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    try:
        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="000009.SZ",
                    code="000009",
                    name="中国宝安",
                    market="SZ",
                    industry="新能源",
                    source="eastmoney",
                ),
                StockInfo(
                    symbol="000021.SZ",
                    code="000021",
                    name="深科技",
                    market="SZ",
                    industry="半导体",
                    source="eastmoney",
                ),
            ]
        )
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="ths_300008",
                    board_name="新能源汽车",
                    board_type=BoardType.CONCEPT,
                    source="ths",
                )
            ]
        )
        db_store.replace_board_members(
            "ths_300008",
            [
                BoardMember(
                    board_code="ths_300008",
                    board_type=BoardType.CONCEPT,
                    symbol="000009.SZ",
                    stock_name="中国宝安",
                    source="ths",
                ),
                BoardMember(
                    board_code="ths_300008",
                    board_type=BoardType.CONCEPT,
                    symbol="000021.SZ",
                    stock_name="深科技",
                    source="ths",
                ),
            ],
        )

        # Save stock daily QFQ bars and board daily NONE bars
        pq_store.save_klines(
            [
                KlineBar(
                    symbol="000009.SZ",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2026, 12, 20),
                    open=10.0,
                    high=10.2,
                    low=9.8,
                    close=10.0,
                    source="eastmoney",
                ),
                KlineBar(
                    symbol="000009.SZ",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2026, 12, 21),
                    open=10.1,
                    high=10.6,
                    low=10.0,
                    close=10.5,
                    pct_change=5.0,
                    source="eastmoney",
                ),
                KlineBar(
                    symbol="000021.SZ",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2026, 12, 21),
                    open=20.0,
                    high=20.1,
                    low=19.5,
                    close=19.6,
                    pct_change=-2.0,
                    source="eastmoney",
                ),
                KlineBar(
                    symbol="ths_300008",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 12, 20),
                    open=3800.0,
                    high=3850.0,
                    low=3790.0,
                    close=3831.85,
                    source="ths",
                ),
                KlineBar(
                    symbol="ths_300008",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 12, 21),
                    open=3839.05,
                    high=3931.82,
                    low=3839.05,
                    close=3920.86,
                    source="ths",
                ),
            ]
        )
        db_store.refresh_views()

        boards = db_store.query_boards(board_type=BoardType.CONCEPT)
        assert len(boards) == 1
        b = boards[0]
        assert b["board_code"] == "ths_300008"
        assert b["latest_close"] == 3920.86
        assert b["pct_change"] == 2.32
        assert b["leading_stock"] == "中国宝安"
        assert b["leading_pct_change"] == 5.0
        assert b["stock_count"] == 2
        assert b["up_count"] == 1
        assert b["down_count"] == 1

        members = db_store.query_board_members("ths_300008")
        assert len(members) == 2
        assert members[0]["symbol"] == "000009.SZ"
        assert members[0]["price"] == 10.5
        assert members[0]["pct_change"] == 5.0
        assert members[0]["industry"] == "新能源"
        assert members[1]["symbol"] == "000021.SZ"
        assert members[1]["price"] == 19.6
        assert members[1]["pct_change"] == -2.0
    finally:
        db_store.close()


def test_parquet_fills_derived_fields_across_year_boundary(tmp_path):
    """First trading day of a new year uses the prior year's final close for derived fields."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        pq_store.save_klines(
            [
                KlineBar(
                    symbol="ths_881155",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2025, 12, 31),
                    open=100.0,
                    high=102.0,
                    low=99.0,
                    close=100.0,
                    volume=1000.0,
                    amount=100000.0,
                    source="ths",
                ),
                KlineBar(
                    symbol="ths_881155",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 1, 2),
                    open=101.0,
                    high=105.0,
                    low=100.0,
                    close=103.0,
                    volume=1200.0,
                    amount=123600.0,
                    source="ths",
                ),
            ]
        )
        db_store.refresh_views()
        bars = db_store.query_klines_with_ma(
            "ths_881155",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.NONE,
        )
        assert len(bars) == 2
        jan_bar = bars[1]
        assert jan_bar.trade_date == date(2026, 1, 2)
        assert jan_bar.change_amount == 3.0
        assert jan_bar.pct_change == 3.0
        assert jan_bar.amplitude == 5.0
    finally:
        db_store.close()


def test_delisted_stocks_excluded_by_default_and_reconciled_by_market(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_stocks(
            [
                StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", status="listed", source="exchange"),
                StockInfo(symbol="000033.SZ", code="000033", name="新都退", market="SZ", status="listed", source="eastmoney"),
                StockInfo(symbol="600001.SH", code="600001", name="-", market="SH", status="listed", source="exchange"),
                StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", status="listed", source="exchange"),
                StockInfo(symbol="920992.BJ", code="920992", name="中科美菱", market="BJ", status="listed", source="eastmoney"),
                StockInfo(symbol="000038.SZ", code="000038", name="大通退", market="SZ", status="delisted", source="eastmoney"),
            ]
        )

        # Placeholder '-' name and explicit 'delisted' status are hidden by default
        active = db_store.query_stocks(limit=50)
        assert [s["symbol"] for s in active] == ["000001.SZ", "000033.SZ", "600519.SH", "920992.BJ"]
        assert db_store.count_stocks() == 4
        assert db_store.get_storage_stats()["stock_count"] == 4

        # include_delisted=True exposes every stored row
        all_rows = db_store.query_stocks(limit=50, include_delisted=True)
        assert len(all_rows) == 6
        assert db_store.count_stocks(include_delisted=True) == 6

        # Reconciling SH + SZ marks missing SH/SZ rows delisted without touching BJ
        marked = db_store.mark_missing_stocks_delisted(
            active_symbols=["000001.SZ", "600519.SH"],
            markets=["SH", "SZ"],
        )
        assert marked == 2  # 000033.SZ and 600001.SH
        active_after = db_store.query_stocks(limit=50)
        assert [s["symbol"] for s in active_after] == ["000001.SZ", "600519.SH", "920992.BJ"]
        assert db_store.count_stocks() == 3
        assert db_store.get_storage_stats()["stock_count"] == 3

        # Board members also exclude known delisted stocks while keeping unknown/listed symbols
        db_store.replace_board_members(
            "BK0477",
            [
                BoardMember(board_code="BK0477", board_type=BoardType.INDUSTRY, symbol="600519.SH", stock_name="贵州茅台", source="eastmoney"),
                BoardMember(board_code="BK0477", board_type=BoardType.INDUSTRY, symbol="000033.SZ", stock_name="新都退", source="eastmoney"),
                BoardMember(board_code="BK0477", board_type=BoardType.INDUSTRY, symbol="000858.SZ", stock_name="五粮液", source="eastmoney"),
            ],
        )
        members = db_store.query_board_members("BK0477")
        assert {m["symbol"] for m in members} == {"600519.SH", "000858.SZ"}
    finally:
        db_store.close()


def test_query_stocks_and_boards_sort_by_pct_change(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_stocks(
            [
                StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", source="exchange"),
                StockInfo(symbol="000002.SZ", code="000002", name="万科A", market="SZ", source="exchange"),
                StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="exchange"),
                StockInfo(symbol="300750.SZ", code="300750", name="宁德时代", market="SZ", source="exchange"),
            ]
        )
        db_store.upsert_stock_latest_klines(
            [
                KlineBar(symbol="000001.SZ", period=KlinePeriod.DAILY, adjust=AdjustType.QFQ, trade_date=date(2026, 12, 24), open=12.0, high=12.2, low=11.9, close=12.1, pct_change=1.2, source="eastmoney"),
                KlineBar(symbol="000002.SZ", period=KlinePeriod.DAILY, adjust=AdjustType.QFQ, trade_date=date(2026, 12, 24), open=8.0, high=8.1, low=7.6, close=7.7, pct_change=-3.5, source="eastmoney"),
                KlineBar(symbol="600519.SH", period=KlinePeriod.DAILY, adjust=AdjustType.QFQ, trade_date=date(2026, 12, 24), open=1500.0, high=1560.0, low=1495.0, close=1550.0, pct_change=4.8, source="eastmoney"),
            ]
        )
        desc_rows = db_store.query_stocks(limit=10, sort_by="pct_change", sort_dir="desc")
        assert [r["symbol"] for r in desc_rows] == ["600519.SH", "000001.SZ", "000002.SZ", "300750.SZ"]

        asc_rows = db_store.query_stocks(limit=10, sort_by="pct_change", sort_dir="asc")
        assert [r["symbol"] for r in asc_rows] == ["000002.SZ", "000001.SZ", "600519.SH", "300750.SZ"]

        db_store.upsert_boards(
            [
                ConceptBoard(board_code="BK0101", board_name="银行", board_type=BoardType.INDUSTRY, pct_change=1.5, source="eastmoney"),
                ConceptBoard(board_code="BK0102", board_name="地产", board_type=BoardType.INDUSTRY, pct_change=-2.1, source="eastmoney"),
                ConceptBoard(board_code="BK0103", board_name="白酒", board_type=BoardType.INDUSTRY, pct_change=3.4, source="eastmoney"),
            ]
        )
        boards_asc = db_store.query_boards(board_type=BoardType.INDUSTRY, sort_by="pct_change", sort_dir="asc")
        assert [b["board_code"] for b in boards_asc] == ["BK0102", "BK0101", "BK0103"]
    finally:
        db_store.close()
