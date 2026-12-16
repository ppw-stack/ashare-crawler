from datetime import date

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
)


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
        assert names == {"eastmoney", "sina", "tencent", "xueqiu", "ths", "baostock", "exchange"}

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
