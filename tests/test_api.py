import re
from datetime import date
from importlib import import_module
from unittest.mock import AsyncMock, Mock, patch

import httpx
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


def test_api_endpoints_and_kline_ma(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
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
        assert names == {"eastmoney", "tencent", "xueqiu", "ths", "baostock", "exchange"}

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
