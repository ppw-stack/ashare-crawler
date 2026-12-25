"""Tests for personal portfolio accounting, DuckDB persistence, and REST API endpoints."""

from datetime import date

from fastapi.testclient import TestClient

from ashare_crawler.api.app import build_container, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod, StockInfo


def _make_portfolio_container(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
        _env_file=None,
    )
    container = build_container(settings)
    container.duckdb_store.upsert_stocks(
        [
            StockInfo(
                symbol="600519.SH",
                code="600519",
                name="贵州茅台",
                market="SH",
                industry="白酒",
                source="test",
            ),
            StockInfo(
                symbol="688981.SH",
                code="688981",
                name="中芯国际",
                market="SH",
                industry="半导体",
                source="test",
            ),
        ]
    )
    container.parquet_store.save_klines(
        [
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.NONE,
                trade_date=date(2026, 12, 23),
                open=1500.0,
                high=1520.0,
                low=1495.0,
                close=1510.0,
                volume=10000,
                amount=15100000,
                pct_change=0.67,
                source="test",
            ),
            KlineBar(
                symbol="600519.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.NONE,
                trade_date=date(2026, 12, 24),
                open=1515.0,
                high=1560.0,
                low=1510.0,
                close=1550.0,
                volume=12000,
                amount=18600000,
                pct_change=2.65,
                source="test",
            ),
            KlineBar(
                symbol="688981.SH",
                period=KlinePeriod.DAILY,
                adjust=AdjustType.NONE,
                trade_date=date(2026, 12, 24),
                open=82.0,
                high=86.0,
                low=81.5,
                close=85.0,
                volume=50000,
                amount=4250000,
                pct_change=3.66,
                source="test",
            ),
        ]
    )
    container.duckdb_store.refresh_views()
    return container


def test_portfolio_end_to_end_accounting_and_api(tmp_path):
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            # 1. Deposit initial cash: 500,000
            r0 = client.post(
                "/api/portfolio/trades",
                json={
                    "trade_type": "cash_in",
                    "trade_date": "2026-12-20",
                    "price": 500000.0,
                    "note": "初始资金",
                },
            )
            assert r0.status_code == 200

            # 2. Buy 200 shares of 600519.SH @ 1400, fee 70
            r1 = client.post(
                "/api/portfolio/trades",
                json={
                    "trade_type": "buy",
                    "symbol": "600519",
                    "trade_date": "2026-12-22",
                    "price": 1400.0,
                    "quantity": 200,
                    "fee": 70.0,
                    "strategy_tag": "筹码低位",
                    "note": "首次建仓",
                },
            )
            assert r1.status_code == 200
            buy_id = r1.json()["id"]

            # 3. Sell 100 shares of 600519.SH @ 1500, fee 112.5
            r2 = client.post(
                "/api/portfolio/trades",
                json={
                    "trade_type": "sell",
                    "symbol": "600519.SH",
                    "trade_date": "2026-12-23",
                    "price": 1500.0,
                    "quantity": 100,
                    "fee": 112.5,
                    "strategy_tag": "止盈减仓",
                },
            )
            assert r2.status_code == 200

            # 4. Buy 1000 shares of 688981.SH @ 80, fee 20
            r3 = client.post(
                "/api/portfolio/trades",
                json={
                    "trade_type": "buy",
                    "symbol": "688981.SH",
                    "trade_date": "2026-12-24",
                    "price": 80.0,
                    "quantity": 1000,
                    "fee": 20.0,
                    "strategy_tag": "KDJ金叉",
                },
            )
            assert r3.status_code == 200

            # 5. Dividend on 600519.SH: cash 2500
            r4 = client.post(
                "/api/portfolio/trades",
                json={
                    "trade_type": "dividend",
                    "symbol": "600519.SH",
                    "trade_date": "2026-12-24",
                    "price": 2500.0,
                    "quantity": 0,
                    "fee": 0.0,
                },
            )
            assert r4.status_code == 200

            # Overview verification
            ov = client.get("/api/portfolio/overview?curve_range=ytd")
            assert ov.status_code == 200
            data = ov.json()
            summary = data["summary"]
            # Holdings: 100 * 1550 (155,000) + 1000 * 85 (85,000) = 240,000
            assert summary["market_value"] == 240000.0
            assert summary["holding_count"] == 2
            assert summary["win_count"] == 1
            assert summary["loss_count"] == 0
            assert summary["win_rate_pct"] == 100.0
            # Realized: (1500 - 1400.35)*100 - 112.5 + 2500 = 9965 - 112.5 + 2500 = 12352.5
            assert summary["realized_pnl"] == 12352.5

            # Allocation sums cleanly to 100%
            ind_sum = round(sum(x["pct"] for x in data["allocation"]["industry"]), 1)
            brd_sum = round(sum(x["pct"] for x in data["allocation"]["board"]), 1)
            assert ind_sum == 100.0
            assert brd_sum == 100.0
            assert len(data["equity_curve"]["points"]) >= 1

            # Filtered trades drawer endpoint
            tr = client.get("/api/portfolio/trades?trade_type=sell&search=茅台")
            assert tr.status_code == 200
            tr_data = tr.json()
            assert tr_data["total"] == 1
            assert tr_data["items"][0]["symbol"] == "600519.SH"

            # Edit trade
            upd = client.put(
                f"/api/portfolio/trades/{buy_id}",
                json={
                    "trade_type": "buy",
                    "symbol": "600519.SH",
                    "trade_date": "2026-12-22",
                    "price": 1410.0,
                    "quantity": 200,
                    "fee": 70.0,
                    "strategy_tag": "筹码低位",
                    "note": "更新建仓价",
                },
            )
            assert upd.status_code == 200

            # Export CSV & re-import into clean check
            exp = client.get("/api/portfolio/trades/export")
            assert exp.status_code == 200
            assert "600519.SH" in exp.text
            assert "688981.SH" in exp.text

            # Delete trade & 404 check
            d_ok = client.delete(f"/api/portfolio/trades/{r4.json()['id']}")
            assert d_ok.status_code == 200
            d_404 = client.delete("/api/portfolio/trades/999999")
            assert d_404.status_code == 404

            # Import CSV
            imp = client.post(
                "/api/portfolio/trades/import",
                json={
                    "csv_text": (
                        "trade_date,trade_type,symbol,price,quantity,fee,sync_cash,strategy_tag,note\n"
                        "2026-12-24,cash_out,,10000,0,0,true,,提取现金\n"
                    )
                },
            )
            assert imp.status_code == 200
            assert imp.json()["imported"] == 1
            assert imp.json()["failed"] == 0
    finally:
        container.duckdb_store.close()
