from datetime import date, timedelta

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
