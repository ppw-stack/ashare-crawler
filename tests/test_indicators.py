"""Unit and integration tests for technical indicators and Parquet persistence."""

from datetime import date, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from ashare_crawler.api.app import build_container, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.services.indicators import (
    build_indicator_rows_from_series,
    compute_indicators,
    parse_indicators_param,
)
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore


def _make_bars(
    closes: list[float],
    *,
    symbol: str = "600519.SH",
    period: KlinePeriod = KlinePeriod.DAILY,
    adjust: AdjustType = AdjustType.QFQ,
    start: date = date(2026, 1, 1),
) -> list[KlineBar]:
    return [
        KlineBar(
            symbol=symbol,
            period=period,
            adjust=adjust,
            trade_date=start + timedelta(days=i),
            open=c,
            high=c + 1.0,
            low=c - 1.0,
            close=c,
            volume=1000.0,
            amount=1000.0 * c,
            source="tencent",
        )
        for i, c in enumerate(closes)
    ]


def test_parse_indicators_param_dedup_and_validation():
    """Empty input yields no indicators; names are lowercased and deduplicated; unknown names raise."""
    assert parse_indicators_param(None) == []
    assert parse_indicators_param("  ") == []
    assert parse_indicators_param("MACD, kdj , macd, BOLL, rsi") == ["macd", "kdj", "boll", "rsi"]
    with pytest.raises(ValueError, match="Unsupported indicator"):
        parse_indicators_param("macd,unknown")


def test_compute_indicators_macd_kdj_rsi_boll_values():
    """MACD, KDJ, RSI and BOLL on a steadily rising series, including BOLL's 20-bar minimum."""
    # 30 steadily rising bars so directional properties are deterministic
    bars = _make_bars([10.0 + i * 0.5 for i in range(30)])
    rows = compute_indicators(bars, ["macd", "kdj", "rsi", "boll"])
    assert len(rows) == 30

    # First bar: MACD starts at 0; RSI is None; BOLL needs 20 bars
    assert rows[0]["macd_dif"] == 0.0
    assert rows[0]["macd_dea"] == 0.0
    assert rows[0]["macd_hist"] == 0.0
    assert rows[0]["rsi6"] is None
    assert rows[0]["boll_mid"] is None
    assert rows[18]["boll_mid"] is None

    # 20th bar (index 19) is the first BOLL bar: upper > mid > lower
    assert rows[19]["boll_mid"] is not None
    assert rows[19]["boll_upper"] > rows[19]["boll_mid"] > rows[19]["boll_lower"]  # type: ignore[operator]

    # Last bar of a monotonic uptrend: DIF > 0, RSI == 100, KDJ high (> 70)
    last = rows[-1]
    assert last["macd_dif"] is not None and last["macd_dif"] > 0
    assert last["macd_dea"] is not None and last["macd_dea"] > 0
    assert last["rsi6"] == 100.0
    assert last["rsi12"] == 100.0
    assert last["rsi24"] == 100.0
    assert last["kdj_k"] is not None and last["kdj_k"] > 70.0
    assert last["kdj_d"] is not None and last["kdj_d"] > 70.0


def test_compute_indicators_flat_series_avoids_zero_division():
    """A flat series (high == low) does not divide by zero and yields neutral indicator values."""
    bars = _make_bars([10.0] * 25)
    for b in bars:
        b.high = 10.0
        b.low = 10.0
    rows = compute_indicators(bars, ["macd", "kdj", "rsi", "boll"])
    last = rows[-1]
    assert last["macd_dif"] == 0.0
    assert last["kdj_k"] == 50.0
    assert last["kdj_d"] == 50.0
    assert last["kdj_j"] == 50.0
    assert last["rsi6"] == 50.0
    assert last["boll_upper"] == 10.0
    assert last["boll_mid"] == 10.0
    assert last["boll_lower"] == 10.0


def test_parquet_store_save_and_query_indicators_all_adjusts(tmp_path: Path):
    """ParquetStore persists indicators partitioned by (period, year, adjust) and DuckDB reads them."""
    parquet_store = ParquetStore(tmp_path / "parquet")
    duckdb_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    try:
        for adj, base in ((AdjustType.QFQ, 10.0), (AdjustType.HFQ, 50.0), (AdjustType.NONE, 20.0)):
            bars = _make_bars([base + i * 0.5 for i in range(25)], adjust=adj)
            rows = build_indicator_rows_from_series(
                symbol="600519.SH",
                period=KlinePeriod.DAILY.value,
                adjust=adj.value,
                trade_dates=[b.trade_date for b in bars],
                highs=[b.high for b in bars],
                lows=[b.low for b in bars],
                closes=[b.close for b in bars],
            )
            assert parquet_store.save_indicators(rows) == 25

        assert parquet_store.has_indicators()
        assert parquet_store.count_indicator_rows() == 75
        assert len(parquet_store.indicator_files(period=KlinePeriod.DAILY)) == 3
        assert len(parquet_store.indicator_files(period=KlinePeriod.DAILY, adjust=AdjustType.HFQ)) == 1

        duckdb_store.refresh_views()
        stats = duckdb_store.get_storage_stats()
        assert stats["indicator_row_count"] == 75

        qfq_map = duckdb_store.query_indicators("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ)
        hfq_map = duckdb_store.query_indicators("600519.SH", KlinePeriod.DAILY, AdjustType.HFQ)
        assert len(qfq_map) == 25
        assert len(hfq_map) == 25
        last_dt = date(2026, 1, 25)
        assert qfq_map[last_dt]["boll_mid"] != hfq_map[last_dt]["boll_mid"]
        assert qfq_map[last_dt]["macd_dif"] is not None
    finally:
        duckdb_store.close()


@pytest.mark.asyncio
async def test_sync_indicators_all_adjusts_and_api_read_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """sync_indicators computes all adjusts to Parquet and GET /api/kline reads them without recompute."""
    settings = Settings(
        data_dir=tmp_path,
        duckdb_path=tmp_path / "test.duckdb",
        parquet_dir=tmp_path / "parquet",
        enable_scheduler=False,
        _env_file=None,
    )
    parquet_store = ParquetStore(settings.parquet_dir)
    duckdb_store = DuckDBStore(settings.duckdb_path, parquet_store)
    try:
        for adj, base in ((AdjustType.QFQ, 10.0), (AdjustType.HFQ, 40.0), (AdjustType.NONE, 15.0)):
            bars = _make_bars([base + i * 0.5 for i in range(30)], adjust=adj)
            parquet_store.save_klines(bars)
        duckdb_store.refresh_views()

        svc = SyncService(
            router=FailoverRouter({}),
            parquet_store=parquet_store,
            duckdb_store=duckdb_store,
        )
        res = await svc.sync_indicators()
        assert res["status"] == "completed"
        assert res["indicator_rows"] == 90
        assert parquet_store.count_indicator_rows() == 90
    finally:
        duckdb_store.close()

    # Verify API reads precomputed indicators from Parquet without invoking compute_indicators
    import importlib

    api_app_mod = importlib.import_module("ashare_crawler.api.app")

    def _fail_recompute(*_args, **_kwargs):
        raise AssertionError("compute_indicators should not be called when Parquet cache hits")

    monkeypatch.setattr(api_app_mod, "compute_indicators", _fail_recompute)

    container = build_container(settings)
    app = create_app(container)
    with TestClient(app) as client:
        for adj in ("qfq", "hfq", "none"):
            resp = client.get(
                "/api/kline",
                params={
                    "symbol": "600519.SH",
                    "period": "1d",
                    "adjust": adj,
                    "indicators": "macd,kdj,rsi,boll",
                    "limit": 10,
                },
            )
            assert resp.status_code == 200
            payload = resp.json()
            assert payload["count"] == 10
            last_item = payload["items"][-1]
            assert last_item["macd_dif"] is not None
            assert last_item["kdj_k"] is not None
            assert last_item["rsi6"] is not None
            assert last_item["boll_mid"] is not None

        # Trigger via POST /api/sync/trigger
        trig = client.post("/api/sync/trigger", json={"action": "indicators"})
        assert trig.status_code == 200
        assert trig.json()["indicator_rows"] == 90
