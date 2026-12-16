from datetime import date, timedelta

from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod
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
    finally:
        db_store.close()
