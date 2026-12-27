import re
import uuid
from datetime import date
from importlib import import_module
from unittest.mock import AsyncMock, Mock, patch

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from ashare_crawler.api.app import AppContainer, build_container, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import (
    AdjustType,
    BoardMember,
    BoardType,
    ConceptBoard,
    KlineBar,
    KlinePeriod,
    StockInfo,
)


def test_lifespan_continues_cleanup_after_baostock_logout_failure(monkeypatch, tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    baostock_provider = container.router.providers["baostock"]
    baostock_provider.close = Mock(side_effect=OSError("socket closed"))
    container.client.aclose = AsyncMock()
    container.duckdb_store.close = Mock()
    app_module = import_module("ashare_crawler.api.app")
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "build_container", lambda _: container)

    with TestClient(create_app()) as client:
        assert client.get("/api/health").status_code == 200

    baostock_provider.close.assert_called_once_with()
    container.client.aclose.assert_awaited_once_with()
    container.duckdb_store.close.assert_called_once_with()


def test_lifespan_eltdx_close_catches_only_expected_errors(monkeypatch, tmp_path):
    """Expected close errors are logged as warnings and cleanup continues; unknown errors surface."""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )

    def _build(eltdx_close_error: Exception) -> tuple[AppContainer, object]:
        container = build_container(settings)
        eltdx_provider = container.router.providers["eltdx"]
        eltdx_provider.close = Mock(side_effect=eltdx_close_error)
        container.client.aclose = AsyncMock()
        container.duckdb_store.close = Mock()
        return container, eltdx_provider

    app_module = import_module("ashare_crawler.api.app")

    # Expected failure: warning only, remaining cleanup still runs.
    container, eltdx_provider = _build(OSError("socket closed"))
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "build_container", lambda _: container)
    with TestClient(create_app()) as client:
        assert client.get("/api/health").status_code == 200

    eltdx_provider.close.assert_called_once_with()
    container.client.aclose.assert_awaited_once_with()
    container.duckdb_store.close.assert_called_once_with()

    # Unknown failure: logged with traceback and re-raised instead of being swallowed.
    container, eltdx_provider = _build(TypeError("programming error"))
    monkeypatch.setattr(app_module, "build_container", lambda _: container)
    with pytest.raises(TypeError, match="programming error"), TestClient(create_app()) as client:
        assert client.get("/api/health").status_code == 200

    eltdx_provider.close.assert_called_once_with()
    container.client.aclose.assert_awaited_once_with()
    container.duckdb_store.close.assert_called_once_with()


def test_api_endpoints_and_kline_ma(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    try:
        container.parquet_store.save_klines(
            [
                KlineBar(
                    symbol="000001.SZ",
                    period=KlinePeriod.WEEKLY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2026, 12, 4),
                    open=11.0,
                    high=11.5,
                    low=10.8,
                    close=11.2,
                    source="eastmoney",
                ),
                KlineBar(
                    symbol="000001.SZ",
                    period=KlinePeriod.WEEKLY,
                    adjust=AdjustType.QFQ,
                    trade_date=date(2026, 12, 11),
                    open=11.2,
                    high=12.0,
                    low=11.1,
                    close=11.8,
                    source="eastmoney",
                ),
            ]
        )
        container.duckdb_store.refresh_views()
        container.duckdb_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="BK0477",
                    board_name="酿酒行业",
                    board_type=BoardType.INDUSTRY,
                    pct_change=2.1,
                    source="eastmoney",
                ),
                ConceptBoard(
                    board_code="BK0800",
                    board_name="人工智能",
                    board_type=BoardType.CONCEPT,
                    pct_change=3.5,
                    source="eastmoney",
                ),
            ]
        )
        container.duckdb_store.replace_board_members(
            "BK0477",
            [
                BoardMember(
                    board_code="BK0477",
                    board_type=BoardType.INDUSTRY,
                    symbol="600519.SH",
                    stock_name="贵州茅台",
                    source="eastmoney",
                )
            ],
        )

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            r_health = client.get("/api/health")
            assert r_health.status_code == 200
            assert r_health.json()["storage"]["kline_bar_count"] == 2

            r_prov = client.get("/api/providers/status")
            assert r_prov.status_code == 200
            names = {p["name"] for p in r_prov.json()["providers"]}
            assert names == {
                "eastmoney",
                "tencent",
                "xueqiu",
                "ths",
                "baostock",
                "exchange",
                "market_valuation",
                "eltdx",
            }

            r_kline = client.get("/api/kline?symbol=000001.SZ&period=1w&adjust=qfq&ma=2,5")
            assert r_kline.status_code == 200
            data = r_kline.json()
            assert data["count"] == 2
            assert data["items"][1]["ma_custom"]["ma2"] == 11.5

            r_home = client.get("/")
            assert r_home.status_code == 200
            assert "股票多平台数据爬取与管理平台" in r_home.text

            r_ind = client.get("/api/boards?board_type=industry")
            assert r_ind.status_code == 200
            assert r_ind.json()["count"] == 1
            assert r_ind.json()["boards"][0]["board_code"] == "BK0477"

            r_mem = client.get("/api/boards/BK0477/members")
            assert r_mem.status_code == 200
            assert r_mem.json()["items"][0]["symbol"] == "600519.SH"

            r_sb = client.get("/api/stocks/600519.SH/boards")
            assert r_sb.status_code == 200
            assert r_sb.json()["items"][0]["board_name"] == "酿酒行业"

    finally:
        container.duckdb_store.close()


def test_sync_kline_all_three_adjusts_and_board_kline(tmp_path):
    """Verify default three-adjust K-line sync and board K-line sync/query."""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    try:
        container.duckdb_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="BK0477",
                    board_name="酿酒行业",
                    board_type=BoardType.INDUSTRY,
                    pct_change=2.1,
                    source="eastmoney",
                ),
            ]
        )

        with respx.mock(assert_all_called=True) as mock:
            # Stock K-line: must be called for all 3 adjust types (fqt=1, 2, 0)
            for fqt, close_px in (("1", "1510.0"), ("2", "9800.0"), ("0", "1515.0")):
                mock.get(
                    "https://push2his.eastmoney.com/api/qt/stock/kline/get",
                    params__contains={"secid": "1.600519", "fqt": fqt, "klt": "101"},
                ).mock(
                    return_value=httpx.Response(
                        200,
                        json={
                            "data": {
                                "klines": [
                                    f"2026-12-15,1500.0,{close_px},{close_px},1495.0,10000,15000000.0,1.5,0.7,10.0,0.5"
                                ]
                            }
                        },
                    )
                )

            # Board K-line: called with secid=90.BK0477 and fqt=0
            mock.get(
                "https://push2his.eastmoney.com/api/qt/stock/kline/get",
                params__contains={"secid": "90.BK0477", "fqt": "0", "klt": "101"},
            ).mock(
                return_value=httpx.Response(
                    200,
                    json={
                        "data": {
                            "klines": [
                                "2026-12-14,1200.0,1220.0,1230.0,1195.0,500000,800000000.0,2.92,1.67,20.0,1.2",
                                "2026-12-15,1222.0,1245.0,1250.0,1218.0,560000,910000000.0,2.62,2.05,25.0,1.4",
                            ]
                        }
                    },
                )
            )

            app = create_app(custom_container=container)
            with TestClient(app) as client:
                r_sync = client.post(
                    "/api/sync/trigger",
                    json={
                        "action": "kline",
                        "symbols": ["600519.SH"],
                        "periods": ["1d"],
                        "provider": "eastmoney",
                    },
                )
                assert r_sync.status_code == 200
                body = r_sync.json()
                assert body["completed"] == 3
                assert body["bars_written"] == 3

                # All 3 adjust types should be queryable immediately
                for adj, expected_close in (("qfq", 1510.0), ("hfq", 9800.0), ("none", 1515.0)):
                    r_q = client.get(f"/api/kline?symbol=600519.SH&period=1d&adjust={adj}")
                    assert r_q.status_code == 200
                    assert r_q.json()["count"] == 1
                    assert r_q.json()["items"][0]["close"] == expected_close

                # Sync board K-line
                r_bsync = client.post(
                    "/api/sync/trigger",
                    json={
                        "action": "board_kline",
                        "board_type": "industry",
                        "periods": ["1d"],
                        "provider": "eastmoney",
                    },
                )
                assert r_bsync.status_code == 200
                assert r_bsync.json()["bars_written"] == 2

                # Query board K-line (even if adjust=qfq is passed, resolves to none)
                r_bk = client.get("/api/kline?symbol=BK0477&period=1d&adjust=qfq&ma=2")
                assert r_bk.status_code == 200
                bk_data = r_bk.json()
                assert bk_data["symbol"] == "BK0477"
                assert bk_data["adjust"] == "none"
                assert bk_data["count"] == 2
                assert bk_data["items"][1]["close"] == 1245.0
                assert bk_data["items"][1]["ma_custom"]["ma2"] == 1232.5

    finally:
        container.duckdb_store.close()


def test_static_assets_are_served_locally(tmp_path):
    """验证首页引用的本地 /static 静态资源（含 CSS 内嵌套 url）均返回 200 且非空。"""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            r_home = client.get("/")
            assert r_home.status_code == 200

            pending = re.findall(r"""(?:src|href)=["'](/static/[^"']+)["']""", r_home.text)
            assert pending
            checked: set[str] = set()
            while pending:
                url = pending.pop()
                if url in checked:
                    continue
                checked.add(url)
                resp = client.get(url)
                assert resp.status_code == 200, url
                assert resp.content
                if url.endswith(".css"):
                    pending.extend(re.findall(r"""url\(['"]?(/static/[^'")]+)['"]?\)""", resp.text))

            assert "/static/fonts.css" in checked
            assert "/static/material-symbols.css" in checked
            assert "/static/tailwindcss.js" in checked
            assert "/static/lightweight-charts.standalone.production.js" in checked
            assert "/static/fonts/material-symbols-outlined.woff2" in checked
            assert "/static/fonts/inter-latin.woff2" in checked
            assert "/static/fonts/jetbrains-mono-latin.woff2" in checked
    finally:
        container.duckdb_store.close()


def test_stocks_and_boards_pagination_api(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    container.duckdb_store.upsert_stocks(
        [
            StockInfo(
                symbol=f"{600000 + i:06d}.SH",
                code=f"{600000 + i:06d}",
                name=f"样本股{i}",
                market="SH",
                source="eastmoney",
            )
            for i in range(5)
        ]
    )
    container.duckdb_store.upsert_boards(
        [
            ConceptBoard(
                board_code=f"BK030{i}",
                board_name=f"行业{i}",
                board_type=BoardType.INDUSTRY,
                pct_change=float(5 - i),
                source="eastmoney",
            )
            for i in range(3)
        ]
        + [
            ConceptBoard(
                board_code=f"BK040{i}",
                board_name=f"概念{i}",
                board_type=BoardType.CONCEPT,
                pct_change=float(4 - i),
                source="eastmoney",
            )
            for i in range(4)
        ]
    )

    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            r1 = client.get("/api/stocks?limit=2&offset=0").json()
            assert r1["total"] == 5
            assert r1["count"] == 2
            assert r1["offset"] == 0
            assert r1["has_more"] is True

            r2 = client.get("/api/stocks?limit=2&offset=2").json()
            assert r2["total"] == 5
            assert r2["count"] == 2
            assert r2["has_more"] is True

            r3 = client.get("/api/stocks?limit=2&offset=4").json()
            assert r3["total"] == 5
            assert r3["count"] == 1
            assert r3["has_more"] is False
            all_syms = [x["symbol"] for x in r1["items"] + r2["items"] + r3["items"]]
            assert len(all_syms) == 5
            assert len(set(all_syms)) == 5

            b1 = client.get("/api/boards?board_type=concept&limit=2&offset=0").json()
            assert b1["total"] == 4
            assert b1["count"] == 2
            assert b1["has_more"] is True

            b2 = client.get("/api/boards?board_type=concept&limit=2&offset=2").json()
            assert b2["total"] == 4
            assert b2["count"] == 2
            assert b2["has_more"] is False
            all_boards = [b["board_code"] for b in b1["boards"] + b2["boards"]]
            assert all_boards == ["BK0400", "BK0401", "BK0402", "BK0403"]

            ind = client.get("/api/boards?board_type=industry&limit=200&offset=0").json()
            assert ind["total"] == 3
            assert ind["count"] == 3
            assert ind["has_more"] is False
    finally:
        container.duckdb_store.close()


def test_intraday_api_query_and_trigger(tmp_path):
    from ashare_crawler.models.market import IntradayBar

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    container.parquet_store.save_intraday(
        [
            IntradayBar(
                symbol="600519.SH",
                trade_date=date(2026, 12, 21),
                trade_time="09:30",
                price=1515.0,
                avg_price=1515.0,
                prev_close=1500.0,
                volume=20000.0,
                amount=30300000.0,
                pct_change=1.0,
                source="ths",
            )
        ]
    )
    container.duckdb_store.refresh_views()

    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            resp = client.get("/api/intraday?symbol=600519.SH")
            assert resp.status_code == 200
            body = resp.json()
            assert body["symbol"] == "600519.SH"
            assert body["trade_date"] == "2026-12-21"
            assert body["count"] == 1
            assert body["items"][0]["trade_time"] == "09:30"
            assert body["items"][0]["price"] == 1515.0

            bad = client.get("/api/intraday?symbol=INVALID")
            assert bad.status_code == 400

            health = client.get("/api/health").json()
            assert health["storage"]["intraday_bar_count"] == 1

            providers = client.get("/api/providers/status").json()["providers"]
            ths_entry = next(p for p in providers if p["name"] == "ths")
            assert ths_entry["capabilities"]["intraday"] is True

            # An upstream failure during refresh must surface as 502, not as a 200 with stale data.
            sync = AsyncMock(
                return_value={
                    "job_id": "intraday-x",
                    "status": "failed",
                    "targets_processed": 1,
                    "bars_written": 0,
                    "completed": 0,
                    "failed": 1,
                }
            )
            container.sync_service.sync_intraday = sync
            failed = client.get("/api/intraday?symbol=600519.SH&refresh=true")
            assert failed.status_code == 502
            assert failed.json()["detail"] == {"job_id": "intraday-x", "status": "failed"}

            # An error raised by the sync (e.g. a failed Parquet write) is also a 502, not a 500.
            sync.reset_mock()
            sync.side_effect = OSError("disk full")
            with patch("ashare_crawler.api.app.logger") as api_logger:
                raised = client.get("/api/intraday?symbol=600519.SH&refresh=true&provider=ths")
            assert raised.status_code == 502
            assert raised.json()["detail"] == "disk full"
            # The failed write is logged with its context and traceback before the 502.
            api_logger.exception.assert_called_once()
            log_args, log_kwargs = api_logger.exception.call_args
            assert log_args[0] == (
                "sync_intraday_failed symbol={} provider={} operation=sync_intraday error={}"
            )
            assert log_kwargs == {}
            assert log_args[1:] == ("600519.SH", "ths", sync.side_effect)
            sync.side_effect = None

            # `symbols` has a default for other actions; unset, include_stocks must be honoured.
            sync.reset_mock()
            sync.return_value = {**sync.return_value, "status": "completed", "completed": 1, "failed": 0}
            accepted = client.post("/api/sync/trigger", json={"action": "intraday", "include_stocks": False})
            assert accepted.status_code == 200
            sync.assert_awaited_once_with(
                symbols=None,
                board_codes=None,
                include_stocks=False,
                include_boards=True,
                board_type=None,
                preferred_provider=None,
            )

            container.duckdb_store.record_sync_failure("intraday", "000001.SZ", "502")
            fail_resp = client.get("/api/sync/failures")
            assert fail_resp.status_code == 200
            fail_body = fail_resp.json()
            assert fail_body.get("count") == 1
            assert fail_body.get("items", [{}])[0].get("target_key") == "000001.SZ"

            retry_mock = AsyncMock(
                return_value={"job_id": "retry-1", "status": "completed", "total_items": 1, "completed": 1, "failed": 0}
            )
            container.sync_service.retry_failed_items = retry_mock
            retry_resp = client.post("/api/sync/trigger", json={"action": "retry_failed"})
            assert retry_resp.status_code == 200
            retry_mock.assert_awaited_once_with(
                max_attempts=container.settings.retry_max_attempts,
                preferred_provider=None,
            )
    finally:
        container.duckdb_store.close()


def test_cyq_api_endpoint_and_validation(tmp_path):
    from datetime import timedelta

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    try:
        bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=date(2026, 6, 1) + timedelta(days=i),
                open=100.0 + i * 0.5,
                high=101.0 + i * 0.5,
                low=99.0 + i * 0.5,
                close=100.5 + i * 0.5,
                volume=50000.0,
                amount=5000000.0,
                turnover_rate=3.5 if i % 10 != 0 else None,
                source="tencent",
            )
            for i in range(45)
        ]
        container.parquet_store.save_klines(bars)
        container.duckdb_store.refresh_views()

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            resp = client.get("/api/cyq?symbol=600519&limit=10&window=30")
            assert resp.status_code == 200
            body = resp.json()
            assert body["symbol"] == "600519.SH"
            assert body["adjust"] == "qfq"
            assert body["count"] == 10
            assert len(body["items"]) == 10
            assert body["distribution_date"] == body["items"][-1]["trade_date"]
            assert len(body["distribution"]) > 0
            assert body["data_quality"]["total_input_bars"] == 39
            assert body["data_quality"]["missing_turnover_bars"] > 0
            assert 0.0 < body["data_quality"]["turnover_coverage"] < 1.0

            # Date range filter with warmup
            start_d = (date(2026, 6, 1) + timedelta(days=35)).isoformat()
            end_d = (date(2026, 6, 1) + timedelta(days=40)).isoformat()
            range_resp = client.get(
                f"/api/cyq?symbol=600519.SH&start={start_d}&end={end_d}&include_distribution=false"
            )
            assert range_resp.status_code == 200
            range_body = range_resp.json()
            assert range_body["count"] == 6
            assert range_body["distribution"] == []
            assert range_body["distribution_date"] is None

            # Unknown stock returns empty result cleanly
            empty_resp = client.get("/api/cyq?symbol=000001.SZ")
            assert empty_resp.status_code == 200
            assert empty_resp.json()["count"] == 0

            # Validation errors
            assert client.get("/api/cyq?symbol=BK0477").status_code == 400
            assert client.get("/api/cyq?symbol=ths_881155").status_code == 400
            assert client.get("/api/cyq?symbol=invalid").status_code == 400
            assert (
                client.get("/api/cyq?symbol=600519.SH&start=2026-07-10&end=2026-07-01").status_code
                == 400
            )

            # Trigger batch CYQ persistence from existing local daily K-lines
            trig = client.post(
                "/api/sync/trigger",
                json={"action": "cyq", "symbols": ["600519.SH"], "adjust": "qfq", "background": False},
            )
            assert trig.status_code == 200
            trig_body = trig.json()
            assert trig_body["status"] == "completed"
            assert trig_body["cyq_rows"] > 0

            # Default GET /api/cyq now reads from DuckDB; recompute=true forces on-the-fly calculation
            stored_resp = client.get("/api/cyq?symbol=600519.SH&limit=10")
            assert stored_resp.status_code == 200
            stored_body = stored_resp.json()
            assert stored_body["source"] == "database"
            assert stored_body["count"] == 10
            assert len(stored_body["distribution"]) > 0

            recomp_resp = client.get("/api/cyq?symbol=600519.SH&limit=10&recompute=true")
            assert recomp_resp.status_code == 200
            assert recomp_resp.json()["source"] == "computed"

            # Health endpoint reports persisted CYQ row count
            health = client.get("/api/health").json()
            assert health["storage"]["cyq_row_count"] == trig_body["cyq_rows"]
    finally:
        container.duckdb_store.close()


async def test_sync_klines_automatically_computes_and_stores_cyq(tmp_path):
    from datetime import timedelta

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    sample_bars = [
        KlineBar(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            trade_date=date(2026, 8, 1) + timedelta(days=i),
            open=120.0 + i,
            high=121.0 + i,
            low=119.0 + i,
            close=120.5 + i,
            volume=10000.0,
            amount=1200000.0,
            turnover_rate=3.0,
            source="tencent",
        )
        for i in range(10)
    ]

    container.router.execute = AsyncMock(return_value=sample_bars)
    try:
        res = await container.sync_service.sync_klines(
            symbols=["600519.SH"],
            periods=[KlinePeriod.DAILY],
            adjusts=[AdjustType.QFQ],
            incremental=False,
        )
        assert res["status"] == "completed"
        assert res["bars_written"] == 10
        assert res["cyq_rows"] == 10

        stored = container.duckdb_store.query_stock_cyq("600519.SH", AdjustType.QFQ, limit=20)
        assert stored is not None
        assert len(stored.items) == 10
        assert stored.distribution_date == sample_bars[-1].trade_date
        assert len(stored.distribution) > 0
    finally:
        container.duckdb_store.close()


async def test_cyq_stale_close_fallback_and_skipped_day_cleanup(tmp_path):
    from datetime import timedelta

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    try:
        bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=date(2026, 6, 1) + timedelta(days=i),
                open=100.0 + i,
                high=101.0 + i,
                low=99.0 + i,
                close=100.5 + i,
                volume=50000.0,
                amount=5000000.0,
                turnover_rate=3.0,
                source="tencent",
            )
            for i in range(10)
        ]
        container.parquet_store.save_klines(bars)
        container.duckdb_store.refresh_views()
        await container.sync_service.sync_cyq(symbols=["600519.SH"], adjusts=[AdjustType.QFQ])

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            # Initially served from DuckDB
            res1 = client.get("/api/cyq?symbol=600519.SH&limit=10").json()
            assert res1["source"] == "database"
            assert res1["items"][-1]["close"] == 109.5

            # Rewrite K-lines with adjusted prices without updating stock_cyq
            rewritten = [
                bar.model_copy(
                    update={
                        "open": bar.open * 0.5,
                        "high": bar.high * 0.5,
                        "low": bar.low * 0.5,
                        "close": bar.close * 0.5,
                    }
                )
                for bar in bars
            ]
            container.parquet_store.save_klines(rewritten)
            container.duckdb_store.refresh_views()

            # Endpoint detects close mismatch and recomputes on-the-fly
            res2 = client.get("/api/cyq?symbol=600519.SH&limit=10").json()
            assert res2["source"] == "computed"
            assert res2["items"][-1]["close"] == 54.75

            # Overwrite bars with missing turnover_rate and recompute CYQ -> stale DB rows are deleted
            no_tr_bars = [bar.model_copy(update={"turnover_rate": None}) for bar in rewritten]
            container.parquet_store.save_klines(no_tr_bars)
            container.duckdb_store.refresh_views()
            await container.sync_service.sync_cyq(symbols=["600519.SH"], adjusts=[AdjustType.QFQ])

            assert container.duckdb_store.query_stock_cyq("600519.SH", AdjustType.QFQ, limit=20) is None
    finally:
        container.duckdb_store.close()


async def test_sync_cyq_paginates_full_range_and_logs_failures(tmp_path):
    from datetime import timedelta

    import pytest
    from loguru import logger

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    try:
        # Simulate >5000 bars across two pages to verify _load_bars_for_cyq does not truncate
        total_bars = 5005
        start_d = date(2005, 1, 1)
        all_bars = [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=start_d + timedelta(days=i),
                open=10.0,
                high=11.0,
                low=9.5,
                close=10.5,
                volume=1000.0,
                amount=10000.0,
                turnover_rate=2.0,
                source="tencent",
            )
            for i in range(total_bars)
        ]

        def fake_query(
            symbol,
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            start_date=None,
            end_date=None,
            ma_periods=None,
            limit=500,
        ):
            filtered = [
                b
                for b in all_bars
                if (start_date is None or b.trade_date >= start_date)
                and (end_date is None or b.trade_date <= end_date)
            ]
            return filtered[-limit:]

        container.duckdb_store.query_klines_with_ma = fake_query  # type: ignore[method-assign]
        loaded = container.sync_service._load_bars_for_cyq(
            symbol="600519.SH",
            adjust=AdjustType.QFQ,
            min_dt=None,
            max_dt=None,
            window=210,
        )
        assert len(loaded) == total_bars
        assert loaded[0].trade_date == all_bars[0].trade_date
        assert loaded[-1].trade_date == all_bars[-1].trade_date

        # Verify sync_cyq logs structured context + exception and marks job failed on error
        captured_logs: list[str] = []
        sink_id = logger.add(captured_logs.append, level="ERROR")
        try:
            with pytest.raises(ValueError, match="window"):
                await container.sync_service.sync_cyq(
                    symbols=["600519.SH"],
                    adjusts=[AdjustType.QFQ],
                    window=0,
                )
        finally:
            logger.remove(sink_id)

        assert any("cyq sync failed | job_id=" in msg and "targets=1" in msg for msg in captured_logs)
        jobs = container.duckdb_store.query_jobs(limit=5)
        assert jobs[0]["job_type"] == "cyq"
        assert jobs[0]["status"] == "failed"
    finally:
        container.duckdb_store.close()


def test_kline_api_indicators_warmup_and_validation(tmp_path):
    from datetime import timedelta

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    start = date(2026, 1, 1)
    container.parquet_store.save_klines(
        [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=start + timedelta(days=i),
                open=100.0 + i,
                high=101.0 + i,
                low=99.0 + i,
                close=100.0 + i,
                volume=1000.0,
                amount=100000.0,
                source="eastmoney",
            )
            for i in range(40)
        ]
    )
    container.duckdb_store.refresh_views()
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            # Request only the last 5 bars with BOLL + MACD; warmup ensures BOLL is populated on bar 0.
            resp = client.get("/api/kline?symbol=600519.SH&limit=5&indicators=macd,kdj,rsi,boll")
            assert resp.status_code == 200
            body = resp.json()
            assert body["count"] == 5
            assert body["indicators"] == ["macd", "kdj", "rsi", "boll"]
            first_item = body["items"][0]
            assert first_item["boll_mid"] is not None
            assert first_item["macd_dif"] is not None
            assert first_item["kdj_k"] is not None
            assert first_item["rsi6"] is not None

            bad = client.get("/api/kline?symbol=600519.SH&indicators=invalid_ind")
            assert bad.status_code == 400
    finally:
        container.duckdb_store.close()


def test_kline_api_indicators_respects_start_and_limit(tmp_path):
    """传入 start 时，带指标与不带指标的分支返回同一批 K 线，且返回窗口首根 K 线的指标已完成预热。"""
    from datetime import timedelta

    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    start = date(2026, 1, 1)
    container.parquet_store.save_klines(
        [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.QFQ,
                trade_date=start + timedelta(days=i),
                open=100.0 + i,
                high=101.0 + i,
                low=99.0 + i,
                close=100.0 + i,
                volume=1000.0,
                amount=100000.0,
                source="eastmoney",
            )
            for i in range(40)
        ]
    )
    container.duckdb_store.refresh_views()
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            # 20 bars on/after start (more than limit) and 3 bars on/after start (fewer than limit)
            for start_offset, expected_count in ((20, 5), (37, 3)):
                start_param = (start + timedelta(days=start_offset)).isoformat()
                plain = client.get(f"/api/kline?symbol=600519.SH&limit=5&start={start_param}")
                with_indicators = client.get(
                    f"/api/kline?symbol=600519.SH&limit=5&start={start_param}&indicators=macd,boll"
                )
                assert plain.status_code == 200 and with_indicators.status_code == 200
                plain_items = plain.json()["items"]
                indicator_items = with_indicators.json()["items"]
                assert len(plain_items) == expected_count
                assert [b["trade_date"] for b in indicator_items] == [b["trade_date"] for b in plain_items]
                assert all(b["trade_date"] >= start_param for b in indicator_items)

            # Warmup bars come from before `start`, so the first returned bar still has populated indicators.
            first = client.get(
                "/api/kline?symbol=600519.SH&limit=5&start="
                f"{(start + timedelta(days=37)).isoformat()}&indicators=macd,boll"
            ).json()["items"][0]
            assert first["macd_dea"] is not None
            assert first["boll_mid"] is not None
    finally:
        container.duckdb_store.close()


def test_api_stocks_board_filter(tmp_path):
    """GET /api/stocks supports board filtering (main/star/chinext/bse) and tags each row."""
    settings = Settings(
        data_dir=tmp_path,
        duckdb_path=tmp_path / "test.duckdb",
        parquet_dir=tmp_path / "parquet",
        enable_scheduler=False,
        _env_file=None,
    )
    container = build_container(settings)
    container.duckdb_store.upsert_stocks(
        [
            StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="exchange"),
            StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", source="exchange"),
            StockInfo(symbol="688981.SH", code="688981", name="中芯国际", market="SH", source="exchange"),
            StockInfo(symbol="300750.SZ", code="300750", name="宁德时代", market="SZ", source="exchange"),
            StockInfo(symbol="830799.BJ", code="830799", name="艾融软件", market="BJ", source="exchange"),
        ]
    )
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            main_resp = client.get("/api/stocks", params={"board": "main"})
            assert main_resp.status_code == 200
            assert main_resp.json()["total"] == 2
            assert {x["symbol"] for x in main_resp.json()["items"]} == {"600519.SH", "000001.SZ"}
            assert all(x["board"] == "main" for x in main_resp.json()["items"])

            star_resp = client.get("/api/stocks", params={"board": "star"})
            assert star_resp.status_code == 200
            assert star_resp.json()["total"] == 1
            assert star_resp.json()["items"][0]["symbol"] == "688981.SH"
            assert star_resp.json()["items"][0]["board"] == "star"

            chi_resp = client.get("/api/stocks", params={"board": "chinext"})
            assert chi_resp.status_code == 200
            assert chi_resp.json()["items"][0]["symbol"] == "300750.SZ"
            assert chi_resp.json()["items"][0]["board"] == "chinext"

            bse_resp = client.get("/api/stocks", params={"board": "bse"})
            assert bse_resp.status_code == 200
            assert bse_resp.json()["items"][0]["symbol"] == "830799.BJ"
            assert bse_resp.json()["items"][0]["board"] == "bse"

            bad_resp = client.get("/api/stocks", params={"board": "unknown"})
            assert bad_resp.status_code == 400
    finally:
        container.duckdb_store.close()


def test_api_stocks_pct_filter(tmp_path):
    """GET /api/stocks supports pct_filter for breadth groups and 11 distribution buckets."""
    from datetime import datetime

    from ashare_crawler.models.market import RealtimeQuote

    settings = Settings(
        data_dir=tmp_path,
        duckdb_path=tmp_path / "test.duckdb",
        parquet_dir=tmp_path / "parquet",
        enable_scheduler=False,
        _env_file=None,
    )
    container = build_container(settings)
    container.duckdb_store.upsert_stocks(
        [
            StockInfo(symbol="600001.SH", code="600001", name="主板涨停", market="SH", source="exchange"),
            StockInfo(symbol="600002.SH", code="600002", name="ST涨停", market="SH", source="exchange"),
            StockInfo(symbol="600003.SH", code="600003", name="小涨股", market="SH", source="exchange"),
            StockInfo(symbol="600004.SH", code="600004", name="平盘股", market="SH", source="exchange"),
            StockInfo(symbol="600005.SH", code="600005", name="大跌股", market="SH", source="exchange"),
            StockInfo(symbol="300001.SZ", code="300001", name="创业涨停", market="SZ", source="exchange"),
        ]
    )
    now = datetime(2026, 12, 25, 15, 0, 0)
    container.duckdb_store.upsert_realtime_quotes(
        [
            RealtimeQuote(symbol="600001.SH", name="主板涨停", price=11.0, volume=100, amount=1000, pct_change=10.0, quote_time=now, source="test"),
            RealtimeQuote(symbol="600002.SH", name="ST涨停", price=5.25, volume=100, amount=1000, pct_change=5.0, quote_time=now, source="test"),
            RealtimeQuote(symbol="600003.SH", name="小涨股", price=10.2, volume=100, amount=1000, pct_change=2.0, quote_time=now, source="test"),
            RealtimeQuote(symbol="600004.SH", name="平盘股", price=10.0, volume=100, amount=1000, pct_change=0.0, quote_time=now, source="test"),
            RealtimeQuote(symbol="600005.SH", name="大跌股", price=9.0, volume=100, amount=1000, pct_change=-10.0, quote_time=now, source="test"),
            RealtimeQuote(symbol="300001.SZ", name="创业涨停", price=24.0, volume=100, amount=1000, pct_change=20.0, quote_time=now, source="test"),
        ]
    )
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            r_up = client.get("/api/stocks", params={"pct_filter": "up"})
            assert r_up.status_code == 200
            assert r_up.json()["total"] == 4
            assert {x["symbol"] for x in r_up.json()["items"]} == {"600001.SH", "600002.SH", "600003.SH", "300001.SZ"}

            r_lu = client.get("/api/stocks", params={"pct_filter": "limit_up"})
            assert r_lu.status_code == 200
            assert {x["symbol"] for x in r_lu.json()["items"]} == {"600001.SH", "600002.SH", "300001.SZ"}

            r_ld = client.get("/api/stocks", params={"pct_filter": "limit_down"})
            assert r_ld.status_code == 200
            assert [x["symbol"] for x in r_ld.json()["items"]] == ["600005.SH"]

            r_flat = client.get("/api/stocks", params={"pct_filter": "flat"})
            assert r_flat.status_code == 200
            assert [x["symbol"] for x in r_flat.json()["items"]] == ["600004.SH"]

            r_b = client.get("/api/stocks", params={"pct_filter": "0~3%"})
            assert r_b.status_code == 200
            assert [x["symbol"] for x in r_b.json()["items"]] == ["600003.SH"]

            r_b_neg = client.get("/api/stocks", params={"pct_filter": "<-9%"})
            assert r_b_neg.status_code == 200
            assert [x["symbol"] for x in r_b_neg.json()["items"]] == ["600005.SH"]

            r_bad = client.get("/api/stocks", params={"pct_filter": "invalid"})
            assert r_bad.status_code == 400
    finally:
        container.duckdb_store.close()


def test_api_proxy_status_routing_and_refresh(tmp_path):
    proxy_password = f"pw-{uuid.uuid4().hex}"
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
        proxy_urls=f"http://user:{proxy_password}@127.0.0.1:10000,socks5://127.0.0.1:10001",
        proxy_providers="eastmoney,ths",
        _env_file=None,
    )
    container = build_container(settings)
    try:
        # Placeholder credentials generated at runtime; only the masked form may appear.
        assert proxy_password not in str(container.proxy_pool.get_status())
        # eastmoney & ths get proxy_pool; tencent & exchange keep direct client
        assert container.router.providers["eastmoney"].client is container.proxy_pool
        assert container.router.providers["ths"].client is container.proxy_pool
        assert container.router.providers["tencent"].client is container.client
        assert container.router.providers["exchange"].client is container.client
        assert container.clash_manager is None

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            resp = client.get("/api/proxy/status")
            assert resp.status_code == 200
            data = resp.json()
            assert data["mode"] == "pool"
            assert data["active_slots"] == 2
            assert data["proxy_providers"] == ["eastmoney", "ths"]
            assert data["clash"] is None
            assert data["slots"][0]["proxy"] == "http://***@127.0.0.1:10000"
            assert proxy_password not in str(data)
            assert "user:" not in str(data)

            # POST /api/proxy/refresh returns 400 when Clash mode is disabled
            refresh_resp = client.post("/api/proxy/refresh")
            assert refresh_resp.status_code == 400
    finally:
        container.duckdb_store.close()


def test_api_proxy_auction_only_scope_routes_only_eastmoney_auction(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
        proxy_url="http://127.0.0.1:10000",
        proxy_providers="auction",
        _env_file=None,
    )
    container = build_container(settings)
    try:
        em = container.router.providers["eastmoney"]
        assert em.client is container.client
        assert em._auction_client is container.proxy_pool
        assert container.router.providers["tencent"].client is container.client
        assert container.router.providers["ths"].client is container.client
        assert container.router.providers["xueqiu"].client is container.client
        assert container.router.providers["exchange"].client is container.client

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            resp = client.get("/api/proxy/status")
            assert resp.status_code == 200
            assert resp.json()["proxy_providers"] == ["auction"]
    finally:
        container.duckdb_store.close()


def test_api_proxy_intraday_scope_routes_only_intraday_clients(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
        proxy_url="http://127.0.0.1:10000",
        proxy_providers="auction,intraday",
        _env_file=None,
    )
    container = build_container(settings)
    try:
        em = container.router.providers["eastmoney"]
        tx = container.router.providers["tencent"]
        ths = container.router.providers["ths"]
        assert em.client is container.client
        assert em._auction_client is container.proxy_pool
        assert tx.client is container.client
        assert tx._intraday_client is container.proxy_pool
        assert ths.client is container.client
        assert ths._intraday_client is container.proxy_pool
        assert container.router.providers["xueqiu"].client is container.client
        assert container.router.providers["exchange"].client is container.client

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            resp = client.get("/api/proxy/status")
            assert resp.status_code == 200
            assert resp.json()["proxy_providers"] == ["auction", "intraday"]
    finally:
        container.duckdb_store.close()


def test_api_clash_mode_refresh_and_lifespan(monkeypatch, tmp_path):
    sub_token = f"tok-{uuid.uuid4().hex}"
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
        clash_sub_url=f"https://sub.example.com/api?token={sub_token}",
        clash_slot_count=0,
        clash_max_slots=64,
        _env_file=None,
    )
    container = build_container(settings)
    assert container.clash_manager is not None
    assert container.proxy_pool.mode == "clash"
    container.clash_manager.start = AsyncMock()
    container.clash_manager.stop = AsyncMock()
    container.clash_manager.refresh = AsyncMock(return_value=container.clash_manager.get_status())
    container.proxy_pool.aclose = AsyncMock()
    container.client.aclose = AsyncMock()
    container.duckdb_store.close = Mock()

    app_module = import_module("ashare_crawler.api.app")
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "build_container", lambda _: container)

    with TestClient(create_app()) as client:
        status_resp = client.get("/api/proxy/status")
        assert status_resp.status_code == 200
        payload = status_resp.json()
        assert payload["mode"] == "clash"
        assert payload["clash"]["configured"] is True
        assert payload["clash"]["auto_scale"] is True
        assert sub_token not in str(payload)
        assert "token=" not in str(payload)

        refresh_resp = client.post("/api/proxy/refresh?force_reload=true")
        assert refresh_resp.status_code == 200
        container.clash_manager.refresh.assert_awaited_once_with(force_reload=True)

    container.clash_manager.start.assert_awaited_once_with()
    container.clash_manager.stop.assert_awaited_once_with()
    container.proxy_pool.aclose.assert_awaited_once_with()
    container.client.aclose.assert_awaited_once_with()
    container.duckdb_store.close.assert_called_once_with()


def test_stocks_api_hides_delisted_and_sync_reconciles(tmp_path):
    """验证 /api/stocks 默认隐藏退市标的，且 stock_list 同步会按市场对账标记退市。"""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    container.duckdb_store.upsert_stocks(
        [
            StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", status="listed", source="exchange"),
            StockInfo(symbol="000033.SZ", code="000033", name="新都退", market="SZ", status="listed", source="eastmoney"),
            StockInfo(symbol="000038.SZ", code="000038", name="大通退", market="SZ", status="delisted", source="eastmoney"),
            StockInfo(symbol="920992.BJ", code="920992", name="中科美菱", market="BJ", status="listed", source="eastmoney"),
        ]
    )
    container.router.execute = AsyncMock(
        return_value=[
            StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", status="listed", source="exchange"),
        ]
    )

    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            before = client.get("/api/stocks?limit=50").json()
            assert [x["symbol"] for x in before["items"]] == ["000001.SZ", "000033.SZ", "920992.BJ"]
            assert before["total"] == 3

            with_delisted = client.get("/api/stocks?limit=50&include_delisted=true").json()
            assert with_delisted["total"] == 4

            sync_resp = client.post("/api/sync/trigger", json={"action": "stock_list"})
            assert sync_resp.status_code == 200
            assert sync_resp.json()["marked_delisted"] == 1

            after = client.get("/api/stocks?limit=50").json()
            assert [x["symbol"] for x in after["items"]] == ["000001.SZ", "920992.BJ"]
            assert after["total"] == 2

            health = client.get("/api/health").json()
            assert health["storage"]["stock_count"] == 2

            # Invalid sort params return 400
            assert client.get("/api/stocks?sort_by=invalid").status_code == 400
            assert client.get("/api/stocks?sort_by=pct_change&sort_dir=sideways").status_code == 400
            assert client.get("/api/boards?sort_by=invalid").status_code == 400
    finally:
        container.duckdb_store.close()


def test_provider_cookie_hot_reload_endpoints_and_persistence(tmp_path):
    """验证 /api/providers/{provider}/cookie 热更新、熔断重置、脱敏输出、磁盘持久化与文件热加载。"""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        ths_cookie="v=env_secret_000",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            # 1. GET returns masked metadata only (never raw secret)
            r_get = client.get("/api/providers/ths/cookie")
            assert r_get.status_code == 200
            body = r_get.json()
            assert body["cookie"]["configured"] is True
            assert body["cookie"]["source"] == "env"
            assert body["cookie"]["keys"] == ["v"]
            assert "env_secret_000" not in str(body)

            # Unsupported provider returns 404
            assert client.get("/api/providers/eastmoney/cookie").status_code == 404
            assert (
                client.post("/api/providers/eastmoney/cookie", json={"cookie": "a=1"}).status_code
                == 404
            )

            # Invalid cookie (header injection / whitespace) returns 400
            assert (
                client.post(
                    "/api/providers/ths/cookie",
                    json={"cookie": "v=abc\r\nX-Evil: 1"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/providers/ths/cookie",
                    json={"cookie": "   "},
                ).status_code
                == 400
            )

            # 2. Simulate THS auth block cooldown, then hot-update cookie via API
            ths_health = container.router.health["ths"]
            ths_health.auth_blocked = True
            ths_health.cooldown_until = 1e18
            ths_health.consecutive_failures = 3
            ths_health.last_error = "THS blocked request (403)"

            r_post = client.post(
                "/api/providers/ths/cookie",
                json={"cookie": "Cookie: v=fresh_secret_999; ta_random_userid=u42", "persist": True},
            )
            assert r_post.status_code == 200
            post_body = r_post.json()
            assert post_body["status"] == "updated"
            assert post_body["cookie"]["source"] == "file"
            assert post_body["cookie"]["keys"] == ["v", "ta_random_userid"]
            assert "fresh_secret_999" not in str(post_body)
            assert "u42" not in str(post_body)
            # Circuit breaker was cleared
            assert post_body["provider_health"]["state"] == "healthy"
            assert post_body["provider_health"]["auth_blocked"] is False
            assert container.router.providers["ths"].cookie == "v=fresh_secret_999; ta_random_userid=u42"

            # /api/providers/status also exposes safe cookie metadata without secret leak
            prov_status = client.get("/api/providers/status").json()["providers"]
            ths_entry = next(p for p in prov_status if p["name"] == "ths")
            assert ths_entry["cookie"]["configured"] is True
            assert ths_entry["cookie"]["source"] == "file"
            assert "fresh_secret_999" not in str(ths_entry)

            # 3. reset_breaker=False preserves cooldown state when requested
            ths_health.auth_blocked = True
            ths_health.cooldown_until = 1e18
            r_no_reset = client.post(
                "/api/providers/ths/cookie",
                json={"cookie": "v=keep_cooldown_secret", "persist": True, "reset_breaker": False},
            )
            assert r_no_reset.status_code == 200
            assert r_no_reset.json()["provider_health"]["state"] == "open_cooldown"
            assert r_no_reset.json()["provider_health"]["auth_blocked"] is True

            # 4. Restarting container picks up persisted cookie file over env
            restarted = build_container(settings)
            try:
                assert restarted.router.providers["ths"].cookie == "v=keep_cooldown_secret"
                assert restarted.cookie_stores["ths"].get_status()["source"] == "file"
            finally:
                restarted.duckdb_store.close()

            # 5. DELETE clears active cookie and removes persisted file
            r_del = client.delete("/api/providers/ths/cookie")
            assert r_del.status_code == 200
            assert r_del.json()["status"] == "cleared"
            assert r_del.json()["cookie"]["configured"] is False
            assert container.router.providers["ths"].cookie is None
            assert not (tmp_path / "data" / "ths_cookie.txt").exists()
    finally:
        container.duckdb_store.close()




def test_provider_cookie_clear_reports_file_deletion_failure(tmp_path):
    """DELETE /api/providers/{provider}/cookie 删除持久化文件失败时返回带明确信息的 500，而不是未处理异常。"""
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        ths_cookie="v=env_secret_000",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    app = create_app(custom_container=container)
    try:
        with patch.object(
            container.cookie_stores["ths"],
            "clear_cookie",
            side_effect=OSError("Read-only file system"),
        ):
            with TestClient(app, raise_server_exceptions=False) as client:
                r_del = client.delete("/api/providers/ths/cookie")
        assert r_del.status_code == 500
        assert "Read-only file system" in r_del.json()["detail"]
        assert r_del.json()["detail"].startswith("Failed to clear cookie file")
    finally:
        container.duckdb_store.close()
