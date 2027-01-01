"""Tests for personal portfolio accounting, DuckDB persistence, and REST API endpoints."""

from datetime import date, datetime

import pytest
from fastapi.testclient import TestClient

from ashare_crawler.api.app import build_container, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod, StockInfo
from ashare_crawler.services import portfolio_service
from ashare_crawler.services.portfolio_service import PortfolioImportError


class _FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 25, 15, 0, tzinfo=tz)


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


def test_portfolio_end_to_end_accounting_and_api(tmp_path, monkeypatch):
    # Freeze clock to match the 2026-12 fixture dates so curve_range=ytd stays in-window.
    monkeypatch.setattr(portfolio_service, "datetime", _FrozenDateTime)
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


def _post_trades(client: TestClient, rows: list[dict]) -> None:
    for row in rows:
        resp = client.post("/api/portfolio/trades", json=row)
        assert resp.status_code == 200, resp.text


def test_sell_over_held_quantity_books_pnl_for_held_shares_only(tmp_path):
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            _post_trades(
                client,
                [
                    {"trade_type": "cash_in", "trade_date": "2026-12-20", "price": 100000.0},
                    {"trade_type": "buy", "symbol": "600519", "trade_date": "2026-12-22", "price": 100.0, "quantity": 100},
                    # Selling 300 against 100 held: only 100 shares carry a cost basis.
                    {"trade_type": "sell", "symbol": "600519", "trade_date": "2026-12-23", "price": 110.0, "quantity": 300, "fee": 30.0},
                ],
            )
            summary = client.get("/api/portfolio/overview").json()["summary"]
            # (110 - 100) * 100 = 1000, minus the fee share of the held shares (30 * 100 / 300).
            assert summary["realized_pnl"] == 990.0
            assert summary["win_count"] == 1
            assert summary["loss_count"] == 0
            assert summary["holding_count"] == 0
    finally:
        container.duckdb_store.close()


def test_equity_curve_return_uses_capital_still_deployed(tmp_path, monkeypatch):
    # Freeze clock to match the 2026-12 fixture dates so default curve_range=ytd stays in-window.
    monkeypatch.setattr(portfolio_service, "datetime", _FrozenDateTime)
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            # Fixture closes: 1510 on 12-23 and 1550 on 12-24. With sync_cash=False the sale
            # proceeds leave the tracked account, so the cost basis they replace (755000) must
            # leave the denominator as well; otherwise the sale reads as a ~49% loss.
            _post_trades(
                client,
                [
                    {"trade_type": "buy", "symbol": "600519", "trade_date": "2026-12-23", "price": 1510.0, "quantity": 1000, "sync_cash": False},
                    {"trade_type": "sell", "symbol": "600519", "trade_date": "2026-12-24", "price": 1550.0, "quantity": 500, "sync_cash": False},
                ],
            )
            curve = client.get("/api/portfolio/overview").json()["equity_curve"]
            by_date = {point["date"]: point for point in curve["points"]}
            assert by_date["2026-12-23"]["return_pct"] == 0.0
            assert by_date["2026-12-24"]["return_pct"] == pytest.approx(20000.0 / 755000.0 * 100.0, abs=0.01)
            assert curve["max_drawdown_pct"] == 0.0
    finally:
        container.duckdb_store.close()


def test_trades_endpoint_rejects_unknown_trade_type(tmp_path):
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        with TestClient(app) as client:
            bad = client.get("/api/portfolio/trades", params={"trade_type": "nonsense"})
            assert bad.status_code == 422
            assert client.get("/api/portfolio/trades", params={"trade_type": "other"}).status_code == 200
    finally:
        container.duckdb_store.close()


def test_csv_import_reports_row_errors_and_logs_them(tmp_path):
    from io import StringIO

    from loguru import logger

    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    sink = StringIO()
    # The row-level warning is emitted through loguru, which caplog does not capture.
    handler_id = logger.add(sink, format="{message}")
    try:
        with TestClient(app) as client:
            resp = client.post(
                "/api/portfolio/trades/import",
                json={"csv_text": "trade_date,trade_type,symbol,price,quantity\n2026-12-22,buy,600519,10,100\n2026-12-22,nope,,1,0\n"},
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["imported"] == 1
            assert body["failed"] == 1
            assert body["errors"] == ["line 3: invalid trade row"]
            assert len(container.duckdb_store.list_portfolio_trades()) == 1

            # A rejected row is logged with its line number so the failure can be traced.
            # Neither the log nor the response carries row values, which are the user's trade history.
            logged = [line for line in sink.getvalue().splitlines() if "portfolio_trade_csv_row_invalid" in line]
            assert len(logged) == 1
            assert "line=3" in logged[0]
            assert "error_type=ValueError" in logged[0]
            assert "'nope'" not in sink.getvalue()
            assert "600519" not in sink.getvalue()
            assert "nope" not in str(body)
    finally:
        logger.remove(handler_id)
        container.duckdb_store.close()


def test_csv_import_writes_nothing_when_the_storage_layer_fails(tmp_path):
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        store = container.duckdb_store
        with TestClient(app) as client:
            first = client.post(
                "/api/portfolio/trades/import",
                json={"csv_text": "trade_date,trade_type,symbol,price,quantity\n2026-12-22,buy,600519,10,100\n"},
            )
            assert first.json()["imported"] == 1

            class FailingStore:
                """Write the first row, then fail, as a real storage error would mid-batch."""

                def transaction(self):
                    return store.transaction()

                def insert_portfolio_trades(self, payloads):
                    store.insert_portfolio_trade(payloads[0])
                    raise RuntimeError("disk full")

            # The app binds the service to its store at startup, so swap the store on that instance.
            service = container.portfolio_service
            service.duckdb_store = FailingStore()
            try:
                with pytest.raises(PortfolioImportError, match="failed to store 2 trades") as exc_info:
                    client.post(
                        "/api/portfolio/trades/import",
                        json={"csv_text": "trade_date,trade_type,symbol,price,quantity\n2026-12-23,buy,600519,11,100\n2026-12-24,buy,600519,12,100\n"},
                    )
                assert isinstance(exc_info.value.__cause__, RuntimeError)
            finally:
                service.duckdb_store = store
            # The rows written before the failure were rolled back with the rest of the import.
            assert [t["trade_date"] for t in store.list_portfolio_trades()] == [date(2026, 12, 22)]
    finally:
        container.duckdb_store.close()


def test_csv_import_with_no_valid_rows_reports_validation_only_and_skips_storage(tmp_path):
    """An all-invalid CSV is a validation failure: no transaction is opened and storage is never called."""
    container = _make_portfolio_container(tmp_path)
    app = create_app(custom_container=container)
    try:
        store = container.duckdb_store

        class NoWriteStore:
            """Fail the test if the import reaches storage."""

            def transaction(self):
                """Fail the test if a transaction is opened on an all-invalid import."""
                raise AssertionError("an import with no valid rows must not open a transaction")

            def insert_portfolio_trades(self, payloads):
                """Fail the test if rows are inserted on an all-invalid import."""
                raise AssertionError("an import with no valid rows must not insert anything")

        service = container.portfolio_service
        service.duckdb_store = NoWriteStore()  # type: ignore[assignment]
        with TestClient(app) as client:
            resp = client.post(
                "/api/portfolio/trades/import",
                json={"csv_text": "trade_date,trade_type,symbol,price,quantity\n2026-12-22,nope,,1,0\n2026-12-22,buy,,10,100\n"},
            )
        assert resp.status_code == 200
        assert resp.json() == {"imported": 0, "failed": 2, "errors": ["line 2: invalid trade row", "line 3: invalid trade row"]}
        assert store.list_portfolio_trades() == []
    finally:
        container.duckdb_store.close()
