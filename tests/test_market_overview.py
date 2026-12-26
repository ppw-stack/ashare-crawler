"""End-to-end tests for broad market indices, breadth, capital flow, margin, and index valuation."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from ashare_crawler.api.app import AppContainer, build_container, create_app
from ashare_crawler.config import Settings
from ashare_crawler.models.market import (
    AdjustType,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
    StockInfo,
)
from ashare_crawler.models.market_overview import (
    DEFAULT_MARKET_INDICES,
    IndexValuationDaily,
    MarketCapitalFlowDaily,
    MarketMarginDaily,
)
from ashare_crawler.providers.base import ProviderError, UnsupportedProviderError
from ashare_crawler.providers.eastmoney import MARKET_MARGIN_MAX_LIMIT, EastmoneyProvider
from ashare_crawler.providers.market_valuation import MarketValuationProvider
from ashare_crawler.services.market_overview_service import MarketOverviewService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore


@pytest.mark.asyncio
@respx.mock
async def test_eastmoney_realtime_disambiguates_index_and_stock_via_f13():
    """f13=1 + f12=000001 must resolve to 000001.SH (上证指数), not 000001.SZ (平安银行)."""
    respx.get("https://push2.eastmoney.com/api/qt/ulist.np/get").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "diff": [
                        {
                            "f12": "000001",
                            "f13": 1,
                            "f14": "上证指数",
                            "f2": 3350.25,
                            "f3": 1.12,
                            "f5": 420000000,
                            "f6": 520000000000.0,
                            "f15": 3360.0,
                            "f16": 3310.0,
                            "f17": 3320.0,
                            "f18": 3313.15,
                        },
                        {
                            "f12": "000001",
                            "f13": 0,
                            "f14": "平安银行",
                            "f2": 11.45,
                            "f3": -0.43,
                            "f5": 1200000,
                            "f6": 1370000000.0,
                            "f15": 11.6,
                            "f16": 11.3,
                            "f17": 11.5,
                            "f18": 11.5,
                        },
                        {
                            "f12": "899050",
                            "f13": 0,
                            "f14": "北证50",
                            "f2": 1120.5,
                            "f3": 2.3,
                            "f5": 9500000,
                            "f6": 18000000000.0,
                            "f18": 1095.3,
                        },
                    ]
                }
            },
        )
    )
    async with httpx.AsyncClient() as client:
        provider = EastmoneyProvider(client=client, rate_per_sec=100.0)
        quotes = await provider.fetch_realtime(["000001.SH", "000001.SZ", "899050.BJ"])

    by_sym = {q.symbol: q for q in quotes}
    assert set(by_sym.keys()) == {"000001.SH", "000001.SZ", "899050.BJ"}
    assert by_sym["000001.SH"].name == "上证指数"
    assert by_sym["000001.SH"].price == 3350.25
    assert by_sym["000001.SZ"].name == "平安银行"
    assert by_sym["000001.SZ"].price == 11.45
    assert by_sym["899050.BJ"].name == "北证50"


@pytest.mark.asyncio
@respx.mock
async def test_eastmoney_index_intraday_capital_flow_and_margin():
    respx.get("https://push2his.eastmoney.com/api/qt/stock/trends2/get").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "preClose": 3300.0,
                    "trends": [
                        "2026-12-25 09:30,3305,3310,3312,3302,10000,500000000,3308.5",
                        "2026-12-25 09:31,3310,3316.5,3318,3309,12000,600000000,3312.0",
                    ],
                }
            },
        )
    )
    respx.get(
        "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get",
        params__contains={"secid": "1.000001"},
    ).mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "klines": [
                        "2026-12-24,-1000000000,500000000,500000000,-400000000,-600000000,-1.5",
                        "2026-12-25,3000000000,-1500000000,-1500000000,1000000000,2000000000,3.2",
                    ]
                }
            },
        )
    )
    respx.get(
        "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get",
        params__contains={"secid": "0.399001"},
    ).mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "klines": [
                        "2026-12-24,-2000000000,1000000000,1000000000,-800000000,-1200000000,-2.5",
                        "2026-12-25,4000000000,-2000000000,-2000000000,1500000000,2500000000,4.0",
                    ]
                }
            },
        )
    )
    respx.get("https://datacenter-web.eastmoney.com/api/data/v1/get").mock(
        return_value=httpx.Response(
            200,
            json={
                "result": {
                    "pages": 1,
                    "data": [
                        {
                            "DIM_DATE": "2026-12-24 00:00:00",
                            "RZYE": 1820000000000.0,
                            "RZMRE": 120000000000.0,
                            "RZCHE": 110000000000.0,
                            "RZJME": 10000000000.0,
                            "RQYE": 12000000000.0,
                            "RZRQYE": 1832000000000.0,
                        },
                        {
                            "DIM_DATE": "2026-12-23 00:00:00",
                            "RZYE": 1810000000000.0,
                            "RZMRE": 105000000000.0,
                            "RZCHE": 100000000000.0,
                            "RZJME": 5000000000.0,
                            "RQYE": 11500000000.0,
                            "RZRQYE": 1821500000000.0,
                        },
                    ],
                }
            },
        )
    )

    async with httpx.AsyncClient() as client:
        provider = EastmoneyProvider(client=client, rate_per_sec=100.0)
        bars = await provider.fetch_intraday("000001.SH")
        flows = await provider.fetch_market_capital_flow(limit=10)
        margins = await provider.fetch_market_margin(limit=10)

    assert len(bars) == 2
    assert bars[-1].symbol == "000001.SH"
    assert bars[-1].pct_change == 0.5

    assert len(flows) == 2
    assert flows[-1].trade_date == date(2026, 12, 25)
    assert flows[-1].main_net == 7_000_000_000.0
    assert flows[-1].super_large_net == 4_500_000_000.0
    assert flows[-1].sh_main_net == 3_000_000_000.0
    assert flows[-1].sz_main_net == 4_000_000_000.0

    assert len(margins) == 2
    assert margins[-1].trade_date == date(2026, 12, 24)
    assert margins[-1].total_balance == 1_832_000_000_000.0
    assert margins[-1].balance_delta == 10_500_000_000.0


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, -1, MARKET_MARGIN_MAX_LIMIT + 1])
async def test_eastmoney_market_margin_rejects_out_of_range_limit(limit):
    async with httpx.AsyncClient() as client:
        provider = EastmoneyProvider(client=client, rate_per_sec=100.0)
        with pytest.raises(ValueError, match=f"limit must be between 1 and {MARKET_MARGIN_MAX_LIMIT}"):
            await provider.fetch_market_margin(limit=limit)


@pytest.mark.asyncio
@respx.mock
async def test_eastmoney_market_capital_flow_maps_single_leg_failure_to_provider_error():
    sh_route = respx.get(
        "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get",
        params__contains={"secid": "1.000001"},
    ).mock(return_value=httpx.Response(502))
    sz_route = respx.get(
        "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get",
        params__contains={"secid": "0.399001"},
    ).mock(return_value=httpx.Response(200, json={"data": {"klines": []}}))

    async with httpx.AsyncClient() as client:
        provider = EastmoneyProvider(client=client, rate_per_sec=100.0)
        with pytest.raises(ProviderError, match=r"daily market capital flow failed \(SH: ") as exc_info:
            await provider.fetch_market_capital_flow(limit=10)

    # The other leg is still awaited instead of being abandoned, and the cause is chained.
    assert sh_route.call_count == 1
    assert sz_route.call_count == 1
    assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)


@pytest.mark.asyncio
async def test_eastmoney_market_capital_flow_does_not_wrap_unexpected_errors():
    async with httpx.AsyncClient() as client:
        provider = EastmoneyProvider(client=client, rate_per_sec=100.0)

        async def _buggy_leg(secid, limit):
            raise TypeError("bug")

        provider._fetch_single_market_fflow_daily = _buggy_leg  # type: ignore[method-assign]

        with pytest.raises(TypeError, match="bug"):
            await provider.fetch_market_capital_flow(limit=10)


@pytest.mark.asyncio
@respx.mock
async def test_market_valuation_provider_danjuan_and_csindex_fallback():
    respx.get("https://danjuanfunds.com/djapi/index_eva/pe_history/SH000300").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "index_eva_pe_growths": [
                        {"ts": "2026-12-24", "pe": 11.8},
                        {"ts": "2026-12-25", "pe": 12.1},
                    ]
                }
            },
        )
    )
    respx.get("https://danjuanfunds.com/djapi/index_eva/pb_history/SH000300").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "index_eva_pb_growths": [
                        {"ts": "2026-12-24", "pb": 1.32},
                        {"ts": "2026-12-25", "pb": 1.35},
                    ]
                }
            },
        )
    )
    respx.get("https://danjuanfunds.com/djapi/index_eva/dj").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "items": [
                        {
                            "index_code": "SH000300",
                            "ts": "2026-12-25",
                            "pe": 12.1,
                            "pb": 1.35,
                            "yeild": 0.0295,
                            "roe": 0.112,
                        }
                    ]
                }
            },
        )
    )

    async with httpx.AsyncClient() as client:
        provider = MarketValuationProvider(client=client, rate_per_sec=100.0)
        items = await provider.fetch_index_valuation("000300.SH")

    assert len(items) == 2
    assert items[-1].symbol == "000300.SH"
    assert items[-1].pe_ttm == 12.1
    assert items[-1].pb == 1.35
    assert items[-1].dividend_yield == 2.95
    assert items[-1].roe == 11.2


@pytest.mark.asyncio
@respx.mock
async def test_market_valuation_provider_accepts_bare_index_code_and_keeps_fraction_units():
    """The summary row is matched with or without the exchange prefix, and `yeild`/`roe` are
    always treated as decimal fractions (ROE of 1.05 means 105%, not 1.05%)."""
    respx.get(url__startswith="https://danjuanfunds.com/djapi/index_eva/pe_history/").mock(
        return_value=httpx.Response(200, json={"data": {"index_eva_pe_growths": [{"ts": "2026-12-25", "pe": 12.1}]}}),
    )
    respx.get(url__startswith="https://danjuanfunds.com/djapi/index_eva/pb_history/").mock(
        return_value=httpx.Response(200, json={"data": {"index_eva_pb_growths": [{"ts": "2026-12-25", "pb": 1.35}]}}),
    )
    respx.get("https://danjuanfunds.com/djapi/index_eva/dj").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": {
                    "items": [
                        {"index_code": "399006", "ts": "2026-12-25", "pe": 25.4, "pb": 3.6, "yeild": 0.014, "roe": 0.1434},
                        {"index_code": "000300", "ts": "2026-12-25", "pe": 13.1, "pb": 1.36, "yeild": 0.0283, "roe": 1.05},
                    ]
                }
            },
        )
    )

    async with httpx.AsyncClient() as client:
        provider = MarketValuationProvider(client=client, rate_per_sec=100.0)
        items = await provider.fetch_index_valuation("000300.SH")

    assert len(items) == 1
    assert items[0].dividend_yield == 2.83
    assert items[0].roe == 105.0


@pytest.mark.asyncio
@respx.mock
async def test_market_valuation_provider_bj50_csindex_fallback():
    """BJ50 (899050.BJ) falls back to CSIndex, filters non-trading boundary rows, and degrades cleanly if indicator.xls 404s."""
    respx.get("https://danjuanfunds.com/djapi/index_eva/pe_history/BJ899050").mock(
        return_value=httpx.Response(200, json={"data": {"index_eva_pe_growths": []}})
    )
    respx.get("https://danjuanfunds.com/djapi/index_eva/pb_history/BJ899050").mock(
        return_value=httpx.Response(200, json={"data": {"index_eva_pb_growths": []}})
    )
    respx.get("https://danjuanfunds.com/djapi/index_eva/dj").mock(
        return_value=httpx.Response(200, json={"data": {"items": []}})
    )
    respx.get("https://www.csindex.com.cn/csindex-home/perf/index-perf").mock(
        return_value=httpx.Response(
            200,
            json={
                "code": "200",
                "data": [
                    {"tradeDate": "20200101", "indexCode": "899050", "open": None, "high": None, "low": None, "close": 1000.0, "peg": 20.0},
                    {"tradeDate": "20261224", "indexCode": "899050", "open": 790.0, "high": 800.0, "low": 788.0, "close": 796.15, "peg": 30.25},
                    {"tradeDate": "20261225", "indexCode": "899050", "open": 794.0, "high": 796.4, "low": 768.5, "close": 768.51, "peg": 29.2},
                ],
            },
        )
    )
    respx.get(
        "https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile/indicator/899050indicator.xls"
    ).mock(return_value=httpx.Response(404))

    async with httpx.AsyncClient() as client:
        provider = MarketValuationProvider(client=client, rate_per_sec=100.0)
        items = await provider.fetch_index_valuation("899050.BJ")

    assert len(items) == 2
    assert items[0].symbol == "899050.BJ"
    assert items[0].trade_date == date(2026, 12, 24)
    assert items[0].pe_ttm == 30.25
    assert items[1].trade_date == date(2026, 12, 25)
    assert items[1].pe_ttm == 29.2
    assert items[1].source == "csindex"


def test_sync_service_compute_daily_index_pb_from_realtime(tmp_path):
    """Latest-day aggregate PB is market-cap weighted per market and never backfills historical PB."""
    from ashare_crawler.providers.router import FailoverRouter
    from ashare_crawler.services.sync_service import SyncService
    from ashare_crawler.storage.duckdb_store import DuckDBStore
    from ashare_crawler.storage.parquet_store import ParquetStore

    pstore = ParquetStore(tmp_path / "parquet")
    store = DuckDBStore(tmp_path / "test.duckdb", pstore)
    svc = SyncService(FailoverRouter({}), pstore, store)

    # Mock realtime stock quotes directly on store
    snap_ts = datetime(2026, 12, 25, 15, 0, 0)
    store.query_realtime_stock_quotes_for_breadth = lambda: [  # type: ignore[method-assign]
        {"symbol": "600001.SH", "market": "SH", "pb": 2.0, "total_mv": 200.0, "quote_time": snap_ts},
        {"symbol": "600002.SH", "market": "SH", "pb": 1.0, "total_mv": 100.0, "quote_time": snap_ts},
        {"symbol": "000001.SZ", "market": "SZ", "pb": 4.0, "total_mv": 400.0, "quote_time": snap_ts},
        {"symbol": "830799.BJ", "market": "BJ", "pb": 3.0, "total_mv": 300.0, "quote_time": snap_ts},
    ]

    pb_map = svc._compute_daily_index_pb_from_realtime()
    # SH: total_mv=300, total_bv=200/2 + 100/1 = 200 -> PB=1.5
    assert pb_map["000001.SH"] == (date(2026, 12, 25), 1.5)
    # All A: total_mv=1000, total_bv=100+100+100+100 = 400 -> PB=2.5
    assert pb_map["000985.SH"] == (date(2026, 12, 25), 2.5)
    # BJ: total_mv=300, total_bv=100 -> PB=3.0
    assert pb_map["899050.BJ"] == (date(2026, 12, 25), 3.0)
    store.close()


@pytest.mark.asyncio
@respx.mock
async def test_market_valuation_provider_tolerates_malformed_upstream_payloads():
    """Non-mapping ``data`` and failing upstream endpoints degrade to an empty result instead of raising."""
    respx.get(url__startswith="https://danjuanfunds.com/djapi/index_eva/").mock(
        return_value=httpx.Response(200, json={"data": []}),
    )
    respx.get("https://www.csindex.com.cn/csindex-home/perf/index-perf").mock(
        return_value=httpx.Response(500),
    )

    async with httpx.AsyncClient() as client:
        provider = MarketValuationProvider(client=client, rate_per_sec=100.0)
        items = await provider.fetch_index_valuation("000300.SH")

    assert items == []
    with pytest.raises(UnsupportedProviderError):
        await provider.fetch_index_valuation("600519.SH")


def test_market_overview_service_breadth_and_valuation_percentiles(tmp_path):
    p_store = ParquetStore(tmp_path / "parquet")
    d_store = DuckDBStore(tmp_path / "ashare.duckdb", p_store)
    try:
        # 1. Default 10 market indices auto-seeded
        indices = d_store.query_market_indices()
        assert len(indices) == len(DEFAULT_MARKET_INDICES)

        # 2. Insert diverse active stocks + one delisted stock (must be excluded)
        d_store.upsert_stocks(
            [
                StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="test"),
                StockInfo(symbol="600001.SH", code="600001", name="*ST样例", market="SH", source="test"),
                StockInfo(symbol="300750.SZ", code="300750", name="宁德时代", market="SZ", source="test"),
                StockInfo(symbol="830799.BJ", code="830799", name="北交样例", market="BJ", source="test"),
                StockInfo(
                    symbol="600999.SH",
                    code="600999",
                    name="已退市股",
                    market="SH",
                    status="delisted",
                    source="test",
                ),
            ]
        )

        # 3. Realtime snapshots across boards to test differentiated limit-up/down thresholds
        now = datetime(2026, 12, 25, 14, 30, 0)
        d_store.upsert_realtime_quotes(
            [
                RealtimeQuote(
                    symbol="600519.SH",
                    name="贵州茅台",
                    price=1650.0,
                    prev_close=1500.0,
                    pct_change=10.0,  # main board limit up (>= 9.85)
                    volume=10000,
                    amount=5_000_000_000.0,
                    pe_ttm=22.5,
                    pb=6.5,
                    quote_time=now,
                    source="eastmoney",
                ),
                RealtimeQuote(
                    symbol="600001.SH",
                    name="*ST样例",
                    price=4.75,
                    prev_close=5.0,
                    pct_change=-5.0,  # ST limit down (<= -4.85)
                    volume=5000,
                    amount=200_000_000.0,
                    pe_ttm=15.0,
                    pb=1.5,
                    quote_time=now,
                    source="eastmoney",
                ),
                RealtimeQuote(
                    symbol="300750.SZ",
                    name="宁德时代",
                    price=240.0,
                    prev_close=200.0,
                    pct_change=20.0,  # ChiNext limit up (>= 19.8)
                    volume=20000,
                    amount=8_000_000_000.0,
                    pe_ttm=25.0,
                    pb=4.2,
                    quote_time=now,
                    source="eastmoney",
                ),
                RealtimeQuote(
                    symbol="830799.BJ",
                    name="北交样例",
                    price=10.0,
                    prev_close=10.0,
                    pct_change=0.0,  # flat
                    volume=1000,
                    amount=100_000_000.0,
                    pe_ttm=18.0,
                    pb=2.1,
                    quote_time=now,
                    source="eastmoney",
                ),
                RealtimeQuote(
                    symbol="600999.SH",
                    name="已退市股",
                    price=1.0,
                    prev_close=1.0,
                    pct_change=-10.0,
                    volume=100,
                    amount=100.0,
                    quote_time=now,
                    source="eastmoney",
                ),
            ]
        )

        svc = MarketOverviewService(d_store)
        rt_breadth = svc.compute_realtime_breadth(persist=True)
        assert rt_breadth is not None
        assert rt_breadth.trade_date == date(2026, 12, 25)
        assert rt_breadth.total_count == 4  # delisted excluded
        assert rt_breadth.up_count == 2
        assert rt_breadth.down_count == 1
        assert rt_breadth.flat_count == 1
        assert rt_breadth.limit_up_count == 2  # 600519 (+10%) & 300750 (+20%)
        assert rt_breadth.limit_down_count == 1  # *ST (-5%)
        assert rt_breadth.sh_amount == 5_200_000_000.0
        assert rt_breadth.sz_amount == 8_000_000_000.0
        assert rt_breadth.bj_amount == 100_000_000.0
        assert rt_breadth.total_amount == 13_300_000_000.0

        # 4. Historical breadth SQL with 25 days of NONE daily klines -> checks MA20 above ratio
        start_dt = date(2026, 11, 1)
        bars: list[KlineBar] = []
        for i in range(25):
            dt = start_dt + timedelta(days=i)
            bars.append(
                KlineBar(
                    symbol="600519.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=dt,
                    open=100.0 + i,
                    high=101.0 + i,
                    low=99.0 + i,
                    close=100.0 + i,  # steadily rising -> always above MA20
                    volume=1000.0,
                    amount=1_000_000_000.0,
                    pct_change=1.0,
                    source="tencent",
                )
            )
            bars.append(
                KlineBar(
                    symbol="300750.SZ",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=dt,
                    open=200.0 - i,
                    high=201.0 - i,
                    low=199.0 - i,
                    close=200.0 - i,  # steadily falling -> always below MA20
                    volume=1000.0,
                    amount=2_000_000_000.0,
                    pct_change=-1.0,
                    source="tencent",
                )
            )
        p_store.save_klines(bars)
        d_store.refresh_views()
        hist = svc.compute_historical_breadth(persist=True)
        assert len(hist) == 25
        # Day 25 has >=20 bars: 1 of 2 stocks above MA20 => 50.0%
        assert hist[-1].above_ma20_ratio == 50.0
        assert hist[-1].advance_ratio == 50.0

        # 5. Index valuation percentiles (10 daily records -> latest is 2nd lowest => 20% or undervalued)
        val_rows = [
            IndexValuationDaily(
                symbol="000300.SH",
                trade_date=date(2026, 12, 10) + timedelta(days=i),
                pe_ttm=float(10 + i),
                pb=float(1.0 + i * 0.1),
                dividend_yield=2.8,
                roe=11.0,
                source="danjuan",
            )
            for i in range(10)
        ]
        # Make latest PE low (10.5 -> only 10.0 and 10.5 <= 10.5 out of 11 -> 18.18% -> undervalued)
        val_rows.append(
            IndexValuationDaily(
                symbol="000300.SH",
                trade_date=date(2026, 12, 25),
                pe_ttm=10.5,
                pb=1.05,
                dividend_yield=3.1,
                roe=11.2,
                source="danjuan",
            )
        )
        d_store.upsert_index_valuation(val_rows)
        summary = svc.get_valuation_summary(window="5y")
        assert len(summary) == 1
        assert summary[0]["symbol"] == "000300.SH"
        assert summary[0]["active_pe_percentile"] == round(2 / 11 * 100.0, 2)
        assert summary[0]["valuation_zone"] == "undervalued"

        detail = svc.get_valuation_detail("000300.SH", window="5y")
        assert detail["bands"]["pe"]["p50"] is not None
        assert len(detail["items"]) == 11
    finally:
        d_store.close()


def test_market_api_endpoints_and_index_kline_rules(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container: AppContainer = build_container(settings)
    try:
        # Seed index daily NONE klines + flow + margin
        container.parquet_store.save_klines(
            [
                KlineBar(
                    symbol="000001.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 12, 24),
                    open=3300.0,
                    high=3330.0,
                    low=3290.0,
                    close=3320.0,
                    volume=300000000.0,
                    amount=480_000_000_000.0,
                    pct_change=0.8,
                    source="tencent",
                ),
                KlineBar(
                    symbol="000001.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 12, 25),
                    open=3325.0,
                    high=3360.0,
                    low=3315.0,
                    close=3355.0,
                    volume=340000000.0,
                    amount=520_000_000_000.0,
                    pct_change=1.05,
                    source="tencent",
                ),
            ]
        )
        container.duckdb_store.upsert_stock_latest_klines(
            [
                KlineBar(
                    symbol="000001.SH",
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=date(2026, 12, 25),
                    open=3325.0,
                    high=3360.0,
                    low=3315.0,
                    close=3355.0,
                    pct_change=1.05,
                    source="tencent",
                )
            ]
        )
        container.duckdb_store.refresh_views()
        container.duckdb_store.upsert_market_capital_flow(
            [
                MarketCapitalFlowDaily(
                    trade_date=date(2026, 12, 25),
                    main_net=6_500_000_000.0,
                    super_large_net=4_200_000_000.0,
                    large_net=2_300_000_000.0,
                    medium_net=-1_500_000_000.0,
                    small_net=-5_000_000_000.0,
                    source="eastmoney",
                )
            ]
        )
        container.duckdb_store.upsert_market_margin(
            [
                MarketMarginDaily(
                    trade_date=date(2026, 12, 24),
                    rz_balance=1_820_000_000_000.0,
                    rz_buy=120_000_000_000.0,
                    rz_repay=110_000_000_000.0,
                    rz_net_buy=10_000_000_000.0,
                    rq_balance=12_000_000_000.0,
                    total_balance=1_832_000_000_000.0,
                    source="eastmoney",
                )
            ]
        )

        app = create_app(custom_container=container)
        with TestClient(app) as client:
            r_indices = client.get("/api/market/indices")
            assert r_indices.status_code == 200
            idx_items = {i["symbol"]: i for i in r_indices.json()["items"]}
            assert idx_items["000001.SH"]["price"] == 3355.0
            assert idx_items["000001.SH"]["pct_change"] == 1.05

            # /api/kline automatically coerces adjust=qfq -> adjust=none for index symbols
            r_kline = client.get("/api/kline?symbol=000001.SH&period=1d&adjust=qfq")
            assert r_kline.status_code == 200
            assert r_kline.json()["adjust"] == "none"
            assert r_kline.json()["count"] == 2

            # /api/cyq and /api/auction reject market index symbols with 400
            assert client.get("/api/cyq?symbol=000001.SH").status_code == 400
            assert client.get("/api/auction?symbol=000001.SH").status_code == 400

            r_overview = client.get("/api/market/overview?range=3m&valuation_window=5y")
            assert r_overview.status_code == 200
            ov = r_overview.json()
            assert len(ov["indices"]) == len(DEFAULT_MARKET_INDICES)
            assert ov["latest_capital_flow"]["main_net"] == 6_500_000_000.0
            assert ov["latest_margin"]["is_t_plus_1"] is True

            r_overview_all = client.get("/api/market/overview?range=all&valuation_window=all")
            assert r_overview_all.status_code == 200
            assert r_overview_all.json()["range"] == "all"

            assert client.get("/api/market/breadth").status_code == 200
            assert client.get("/api/market/capital-flow?mode=daily").status_code == 200
            assert client.get("/api/market/margin").status_code == 200
            assert client.get("/api/market/valuation?window=5y").status_code == 200
            assert client.get("/api/market/valuation?symbol=600519.SH").status_code == 400

            # Health endpoint includes market indicator stats
            stats = client.get("/api/health").json()["storage"]
            assert stats["market_index_count"] == len(DEFAULT_MARKET_INDICES)
            assert stats["market_capital_flow_days"] == 1
            assert stats["market_margin_days"] == 1
    finally:
        container.duckdb_store.close()


def test_market_overview_range_all_not_truncated_at_500(tmp_path):
    """range='all' and range='3y' must not truncate series at the old 500-row limit."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        base_day = date(2020, 1, 2)
        margins = [
            MarketMarginDaily(
                trade_date=base_day + timedelta(days=i),
                rz_balance=1_000_000_000_000.0 + i * 1_000_000.0,
                rz_buy=50_000_000_000.0,
                rz_repay=49_000_000_000.0,
                rz_net_buy=1_000_000_000.0,
                rq_balance=20_000_000_000.0,
                total_balance=1_020_000_000_000.0 + i * 1_000_000.0,
                balance_delta=1_000_000.0,
                source="eastmoney",
            )
            for i in range(600)
        ]
        db_store.upsert_market_margin(margins)
        svc = MarketOverviewService(db_store)
        ov = svc.get_overview(range_key="all", valuation_window="all")
        assert ov["range"] == "all"
        assert len(ov["margin_series"]) == 600
    finally:
        db_store.close()


def test_market_overview_range_cutoff_uses_shanghai_trading_date(monkeypatch):
    """The range cutoff must follow the A-share calendar date, not the server's local timezone or UTC."""
    from unittest.mock import MagicMock

    service_module = pytest.importorskip("ashare_crawler.services.market_overview_service")

    # 2026-12-28 00:30 in Shanghai is still 2026-12-27 in UTC: the two calendars disagree here.
    shanghai_tz = timezone(timedelta(hours=8))
    requested_tz: list[object | None] = []

    class _FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            requested_tz.append(tz)
            # 2026-12-28 00:30 Shanghai == 2026-12-27 16:30 UTC.
            return datetime(2026, 12, 27, 16, 30, tzinfo=UTC).astimezone(tz or UTC)

    monkeypatch.setattr(service_module, "datetime", _FrozenDatetime)
    svc = service_module.MarketOverviewService(MagicMock())
    svc.get_overview(range_key="1m")
    expected = date(2026, 12, 28) - timedelta(days=35)
    for name in ("query_market_breadth", "query_market_capital_flow", "query_market_margin"):
        assert getattr(svc.duckdb_store, name).call_args.kwargs["start_date"] == expected
    assert shanghai_tz in requested_tz


@pytest.mark.asyncio
async def test_sync_market_overview_defaults_to_all_periods_and_intraday(tmp_path):
    """sync_market_overview defaults to syncing 1d/1w/1M index klines and intraday data."""
    from unittest.mock import AsyncMock

    from ashare_crawler.providers.router import FailoverRouter
    from ashare_crawler.services.sync_service import SyncService

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        svc = SyncService(
            router=FailoverRouter(providers={}),
            parquet_store=pq_store,
            duckdb_store=db_store,
        )
        svc.sync_market_indices_realtime = AsyncMock(return_value={"status": "completed"})
        svc.sync_market_indices_kline = AsyncMock(return_value={"status": "completed"})
        svc.sync_market_indices_intraday = AsyncMock(return_value={"status": "completed"})
        svc.sync_market_breadth = AsyncMock(return_value={"status": "completed"})
        svc.sync_market_capital_flow = AsyncMock(return_value={"status": "completed"})
        svc.sync_market_margin = AsyncMock(return_value={"status": "completed"})
        svc.sync_index_valuation = AsyncMock(return_value={"status": "completed"})

        res = await svc.sync_market_overview()
        assert res["status"] == "completed"
        assert res["completed"] == 7
        assert res["failed"] == 0
        svc.sync_market_indices_kline.assert_awaited_once_with(
            symbols=None,
            periods=[KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY],
            incremental=True,
            preferred_provider=None,
        )
        svc.sync_market_indices_intraday.assert_awaited_once_with(
            symbols=None,
            preferred_provider=None,
        )
    finally:
        db_store.close()
