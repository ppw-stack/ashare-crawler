"""Unit tests for ELTDX boards, board members, board kline, and shortline sentiment features."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from ashare_crawler.api.app import AppContainer, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import BoardType, KlinePeriod, StockInfo
from ashare_crawler.models.symbol import is_board_code, normalize_board_code
from ashare_crawler.providers.base import ProviderError, UnsupportedProviderError
from ashare_crawler.providers.eltdx import EltdxProvider
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.services.market_overview_service import MarketOverviewService
from ashare_crawler.services.portfolio_service import PortfolioService
from ashare_crawler.services.scheduler import SyncScheduler
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore


class _FakeTdxClient:
    def __init__(self) -> None:
        self.helpers = SimpleNamespace(
            board_quotes=self._board_quotes,
            board_members=self._board_members,
            market_stat=self._market_stat,
            limit_ladder=self._limit_ladder,
            theme_strength_rank=self._theme_strength_rank,
        )
        self.bars = SimpleNamespace(get=self._bars_get)

    def _board_quotes(self, *, category: str = "概念"):
        if category == "概念":
            return SimpleNamespace(
                rows=[
                    SimpleNamespace(board_code="880515", board_name="通达信88", change_pct=1.25),
                    SimpleNamespace(board_code="880513", board_name="海峡西岸", change_pct=-0.8),
                ]
            )
        return SimpleNamespace(
            rows=[
                SimpleNamespace(board_code="880735", board_name="专精特新", change_pct=2.1),
            ]
        )

    def _board_members(self, code: str):
        assert code == "880515"
        return SimpleNamespace(
            rows=[
                SimpleNamespace(code="600519", full_code="sh600519", name="贵州茅台", market="sh"),
                SimpleNamespace(code="000001", full_code="sz000001", name="平安银行", market="sz"),
            ]
        )

    def _bars_get(self, code: str, *, period: str = "day", count: int = 100):
        assert code == "sh880515"
        tz = timezone(timedelta(hours=8))
        return SimpleNamespace(
            bars=[
                SimpleNamespace(
                    time=datetime(2026, 12, 24, 15, 0, tzinfo=tz),
                    open=2400.0,
                    high=2450.0,
                    low=2390.0,
                    close=2440.0,
                    volume_lots=10000.0,
                    amount=100000000.0,
                ),
                SimpleNamespace(
                    time=datetime(2026, 12, 25, 15, 0, tzinfo=tz),
                    open=2440.0,
                    high=2460.0,
                    low=2420.0,
                    close=2450.0,
                    volume_lots=12000.0,
                    amount=120000000.0,
                ),
            ]
        )

    def _market_stat(self):
        return SimpleNamespace(
            up_count=735,
            down_count=4788,
            neutral_count=54,
            suspended_count=8,
            total_count=5585,
            limit_up_count=29,
            limit_down_count=90,
            total_amount=1234998788096.0,
            total_volume=907884706.0,
            total_market_cap=97594700000000.0,
        )

    def _limit_ladder(self, *, include_touched: bool = True):
        return SimpleNamespace(
            rows=[
                SimpleNamespace(
                    full_code="sz002101",
                    code="002101",
                    ladder_level=4,
                    limit_board_text="4天4板",
                    limit_status="sealed",
                    limit_up_streak_days=4,
                    year_limit_up_days=4,
                    pre_close=9.69,
                    open_price=10.66,
                    open_change_pct=10.01,
                    open_amount=33136290.0,
                    opening_rush=0.0,
                    open_volume_ratio=43.75,
                    seal_amount=219323104.0,
                    seal_to_amount_ratio=1.4081,
                    seal_to_float_ratio=6.3228,
                    float_market_value=7059181918.75,
                    pe_ttm=33.17,
                    target_trade_date=date(2026, 12, 25),
                ),
                SimpleNamespace(
                    full_code="sh600519",
                    code="600519",
                    ladder_level=1,
                    limit_board_text="炸板",
                    limit_status="touched",
                    limit_up_streak_days=0,
                    year_limit_up_days=1,
                    pre_close=1500.0,
                    open_price=1520.0,
                    open_change_pct=1.33,
                    open_amount=50000000.0,
                    opening_rush=1.2,
                    open_volume_ratio=2.1,
                    seal_amount=0.0,
                    seal_to_amount_ratio=0.0,
                    seal_to_float_ratio=0.0,
                    float_market_value=1800000000000.0,
                    pe_ttm=22.5,
                    target_trade_date=date(2026, 12, 25),
                ),
            ]
        )

    def _theme_strength_rank(self, *, codes=None, count: int = 30):
        self.last_theme_codes = codes
        return SimpleNamespace(
            rows=[
                SimpleNamespace(
                    rank=1,
                    topic_id="1034",
                    topic_name="商业航天",
                    limit_up_count=12,
                    highest_ladder_level=4,
                    lianban_count=5,
                    total_seal_amount=2145813750.0,
                    leader_code="sz002101",
                    leader_ladder_level=4,
                )
            ]
        )


def _shortline_tdx_stub(*, ladder, theme=None):
    fake = _FakeTdxClient()
    fake.helpers = SimpleNamespace(
        market_stat=fake._market_stat,
        limit_ladder=lambda **_: ladder,
        theme_strength_rank=lambda **_: theme or SimpleNamespace(rows=[]),
    )
    return fake


@pytest.mark.asyncio
async def test_fetch_shortline_snapshot_coerces_datetime_row_date():
    row = SimpleNamespace(
        full_code="sz002101",
        code="002101",
        ladder_level=2,
        limit_board_text="2天2板",
        limit_status="sealed",
        limit_up_streak_days=2,
        year_limit_up_days=2,
        pre_close=None,
        open_price=None,
        open_change_pct=None,
        open_amount=None,
        opening_rush=None,
        open_volume_ratio=None,
        seal_amount=100.0,
        seal_to_amount_ratio=None,
        seal_to_float_ratio=None,
        float_market_value=None,
        pe_ttm=None,
        target_trade_date=datetime(2026, 12, 25, 15, 0),
    )
    fake_tdx = _shortline_tdx_stub(ladder=SimpleNamespace(rows=[row]))
    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)
        snap = await provider.fetch_shortline_snapshot()

    assert snap.trade_date == date(2026, 12, 25)
    assert type(snap.trade_date) is date
    assert snap.limit_ladder[0].trade_date == date(2026, 12, 25)


@pytest.mark.asyncio
async def test_fetch_shortline_snapshot_refuses_when_no_trade_date():
    fake_tdx = _shortline_tdx_stub(
        ladder=SimpleNamespace(rows=[]),
        theme=SimpleNamespace(rows=[]),
    )
    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)
        with pytest.raises(ProviderError, match="trade date"):
            await provider.fetch_shortline_snapshot()


@pytest.mark.asyncio
async def test_fetch_shortline_snapshot_uses_table_trade_date_when_ladder_empty():
    fake_tdx = _shortline_tdx_stub(
        ladder=SimpleNamespace(trade_date=date(2026, 12, 25), rows=[]),
        theme=SimpleNamespace(rows=[]),
    )
    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)
        snap = await provider.fetch_shortline_snapshot()

    assert snap.trade_date == date(2026, 12, 25)
    assert snap.limit_ladder == []
    assert snap.theme_strength == []


def test_tdx_board_code_normalization():
    assert is_board_code("tdx_880515") is True
    assert is_board_code("TDX_880515") is True
    assert normalize_board_code("TDX_880515") == "tdx_880515"


@pytest.mark.asyncio
async def test_eltdx_boards_members_kline_and_shortline(tmp_path):
    fake_tdx = _FakeTdxClient()
    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)

        boards = await provider.fetch_boards()
        assert [b.board_code for b in boards] == ["tdx_880515", "tdx_880513", "tdx_880735"]
        assert boards[0].board_type == BoardType.CONCEPT
        assert boards[2].board_type == BoardType.INDUSTRY

        members = await provider.fetch_board_members("tdx_880515", BoardType.CONCEPT)
        assert [(m.symbol, m.stock_name) for m in members] == [
            ("600519.SH", "贵州茅台"),
            ("000001.SZ", "平安银行"),
        ]
        with pytest.raises(UnsupportedProviderError):
            await provider.fetch_board_members("ths_881155", BoardType.CONCEPT)

        bars = await provider.fetch_board_kline(
            "tdx_880515", KlinePeriod.DAILY, date(2026, 12, 24), date(2026, 12, 25)
        )
        assert len(bars) == 2
        assert bars[-1].close == 2450.0

        snap = await provider.fetch_shortline_snapshot(include_touched=True, theme_count=10)
        assert snap.trade_date == date(2026, 12, 25)
        assert snap.market_stat.limit_up_count == 29
        assert snap.market_stat.highest_ladder == 4
        assert snap.market_stat.lianban_count == 1
        assert snap.market_stat.touched_count == 1
        assert snap.theme_strength[0].leader_symbol == "002101.SZ"


@pytest.mark.asyncio
async def test_shortline_sync_duckdb_and_api(tmp_path):
    fake_tdx = _FakeTdxClient()
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_stocks(
            [
                StockInfo(symbol="002101.SZ", code="002101", name="广东鸿图", market="SZ", source="exchange"),
                StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="exchange"),
            ]
        )
        async with httpx.AsyncClient() as http_client:
            eltdx_provider = EltdxProvider(client=http_client, rate_per_sec=100.0, tdx_client=fake_tdx)
            router = FailoverRouter(providers={"eltdx": eltdx_provider})
            sync_service = SyncService(router=router, parquet_store=pq_store, duckdb_store=db_store)
            res = await sync_service.sync_shortline()
            assert res["status"] == "completed"
            assert res["ladder_rows"] == 2
            assert res["theme_rows"] == 1

            settings = Settings(data_dir=tmp_path)
            container = AppContainer(
                settings=settings,
                client=http_client,
                proxy_pool=None,
                clash_manager=None,
                parquet_store=pq_store,
                duckdb_store=db_store,
                router=router,
                sync_service=sync_service,
                portfolio_service=PortfolioService(duckdb_store=db_store),
                market_overview_service=MarketOverviewService(duckdb_store=db_store),
                scheduler=SyncScheduler(sync_service=sync_service, duckdb_store=db_store, enabled=False),
            )
            app = create_app(custom_container=container)
            with TestClient(app) as tc:
                ov = tc.get("/api/shortline/overview").json()
                assert ov["trade_date"] == "2026-12-25"
                assert ov["market_stat"]["limit_up_count"] == 29
                assert ov["limit_ladder"][0]["symbol"] == "002101.SZ"
                assert ov["limit_ladder"][0]["stock_name"] == "广东鸿图"
                assert ov["theme_strength"][0]["leader_name"] == "广东鸿图"
    finally:
        db_store.close()


def test_shortline_ui_section_present():
    try:
        html = Path("src/ashare_crawler/web/index.html").read_text(encoding="utf-8")
    except OSError as exc:
        pytest.fail(f"无法读取 index.html: {exc}")
    assert 'id="shortline-section"' in html
    assert "function loadShortlineOverview(" in html
    assert "function triggerShortlineSync()" in html
    assert "tdx_" in html


@pytest.mark.asyncio
async def test_eltdx_shortline_uses_two_stage_prefilter_and_dedicated_client():
    """fetch_shortline_snapshot uses realtime_rank -> limit_ladder(codes) -> theme_strength_rank(sealed)
    on a dedicated TDX client that is closed after the fetch."""
    calls: dict[str, object] = {"closed": False}

    class _DedicatedTdx(_FakeTdxClient):
        def __init__(self) -> None:
            super().__init__()
            self.helpers = SimpleNamespace(
                market_stat=self._market_stat,
                realtime_rank=self._realtime_rank,
                limit_ladder=self._limit_ladder_checked,
                theme_strength_rank=self._theme_checked,
            )

        def _realtime_rank(self, *, category: str, sort_by: str, count: int):
            calls["rank_count"] = count
            return SimpleNamespace(
                rows=[
                    SimpleNamespace(full_code="sz002101", change_pct=10.0),
                    SimpleNamespace(full_code="sh600519", change_pct=4.2),
                    SimpleNamespace(full_code="sz000001", change_pct=1.0),
                ]
            )

        def _limit_ladder_checked(self, *, codes=None, include_touched: bool = True):
            calls["ladder_codes"] = codes
            return self._limit_ladder(include_touched=include_touched)

        def _theme_checked(self, *, codes=None, count: int = 30):
            calls["theme_codes"] = codes
            return self._theme_strength_rank(codes=codes, count=count)

        def close(self) -> None:
            calls["closed"] = True

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(
            client=client,
            rate_per_sec=100.0,
            tdx_client_factory=_DedicatedTdx,
        )
        snap = await provider.fetch_shortline_snapshot(include_touched=True, theme_count=10)
        assert snap.trade_date == date(2026, 12, 25)
        assert calls["rank_count"] == 300
        assert calls["ladder_codes"] == ["sz002101", "sh600519", "sz000001"]
        assert calls["theme_codes"] == ["sz002101"]
        assert calls["closed"] is True


@pytest.mark.asyncio
async def test_eltdx_fetch_intraday_for_tdx_board_and_rejects_others():
    tz = timezone(timedelta(hours=8))

    class _IntradayTdx(_FakeTdxClient):
        def _bars_get(self, code: str, *, period: str = "day", count: int = 100):
            assert code == "sh880515"
            assert period == "1m"
            assert count == 250
            return SimpleNamespace(
                bars=[
                    SimpleNamespace(
                        time=datetime(2026, 12, 24, 15, 0, tzinfo=tz),
                        close=2440.0,
                        volume_lots=None,
                        amount=5000000.0,
                    ),
                    SimpleNamespace(
                        time=datetime(2026, 12, 25, 9, 31, tzinfo=tz),
                        close=2452.2,
                        volume_lots=None,
                        amount=10000000.0,
                    ),
                    SimpleNamespace(
                        time=datetime(2026, 12, 25, 9, 32, tzinfo=tz),
                        close=2464.4,
                        volume_lots=None,
                        amount=30000000.0,
                    ),
                ]
            )

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=_IntradayTdx())
        assert provider.capabilities.intraday is True
        assert provider.capabilities.shortline is True

        bars = await provider.fetch_intraday("tdx_880515")
        assert len(bars) == 2
        assert bars[0].symbol == "tdx_880515"
        assert bars[0].trade_date == date(2026, 12, 25)
        assert bars[0].trade_time == "09:31"
        assert bars[0].price == 2452.2
        assert bars[0].prev_close == 2440.0
        assert bars[0].pct_change == 0.5
        assert bars[0].avg_price == 2452.2
        assert bars[0].amount == 10000000.0
        assert bars[0].source == "eltdx"
        # Amount-weighted average: (2452.2 * 10M + 2464.4 * 30M) / 40M = 2461.35
        assert bars[1].trade_time == "09:32"
        assert bars[1].avg_price == 2461.35
        assert bars[1].pct_change == 1.0

        for unsupported in ("600519.SH", "ths_881155", "BK0475"):
            with pytest.raises(UnsupportedProviderError):
                await provider.fetch_intraday(unsupported)


@pytest.mark.asyncio
async def test_sync_shortline_routes_through_failover_router_and_records_health(tmp_path):
    """sync_shortline must execute via FailoverRouter so health metrics and circuit breaker apply."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        async with httpx.AsyncClient() as http_client:
            ok_provider = EltdxProvider(
                client=http_client, rate_per_sec=100.0, tdx_client=_FakeTdxClient()
            )
            router = FailoverRouter(
                providers={"eltdx": ok_provider},
                failure_threshold=2,
                cooldown_seconds=60.0,
            )
            service = SyncService(router=router, parquet_store=pq_store, duckdb_store=db_store)

            res_ok = await service.sync_shortline()
            assert res_ok["status"] == "completed"
            assert router.health["eltdx"].total_requests == 1
            assert router.health["eltdx"].success_count == 1
            assert router.health["eltdx"].failure_count == 0

            # Repeated failures update health and trip the circuit breaker
            failing_tdx = _shortline_tdx_stub(ladder=SimpleNamespace(rows=[]))
            failing_provider = EltdxProvider(
                client=http_client, rate_per_sec=100.0, tdx_client=failing_tdx
            )
            router.providers["eltdx"] = failing_provider
            for _ in range(2):
                res_fail = await service.sync_shortline()
                assert res_fail["status"] == "failed"

            assert router.health["eltdx"].failure_count == 2
            assert router.health["eltdx"].is_open is True
    finally:
        db_store.close()
