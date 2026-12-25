import asyncio
import io
import json
import zipfile
from datetime import date, datetime, timedelta
from unittest.mock import patch

import httpx
import pytest
import respx

from ashare_crawler.models.market import AdjustType, BoardType, KlinePeriod
from ashare_crawler.providers import (
    AuthRequiredError,
    BaoStockProvider,
    EastmoneyProvider,
    ExchangeProvider,
    ProviderError,
    TencentProvider,
    THSProvider,
    UnsupportedProviderError,
    XueqiuProvider,
)
from ashare_crawler.providers.exchange import _parse_xlsx_rows


@pytest.mark.asyncio
async def test_eastmoney_kline_and_realtime():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://push2his.eastmoney.com/api/qt/stock/kline/get").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "klines": [
                            "2026-12-14,1500.0,1510.0,1520.0,1495.0,10000,15000000.0,1.67,0.67,10.0,0.5",
                            "2026-12-15,1512.0,1525.0,1530.0,1508.0,12000,18000000.0,1.46,0.99,15.0,0.6",
                        ]
                    }
                },
            )
        )
        mock.get("https://push2.eastmoney.com/api/qt/ulist.np/get").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "diff": [
                            {
                                "f12": "600519",
                                "f14": "贵州茅台",
                                "f2": 1525.0,
                                "f3": 0.99,
                                "f5": 12000,
                                "f6": 18000000.0,
                                "f8": 0.6,
                                "f9": 22.5,
                                "f15": 1530.0,
                                "f16": 1508.0,
                                "f17": 1512.0,
                                "f18": 1510.0,
                                "f20": 1915000000000.0,
                                "f23": 8.1,
                            }
                        ]
                    }
                },
            )
        )

        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            bars = await em.fetch_kline(
                "600519.SH",
                KlinePeriod.DAILY,
                date(2026, 12, 1),
                date(2026, 12, 16),
                AdjustType.QFQ,
            )
            assert len(bars) == 2
            assert bars[0].symbol == "600519.SH"
            assert bars[1].close == 1525.0

            quotes = await em.fetch_realtime(["600519.SH"])
            assert len(quotes) == 1
            assert quotes[0].name == "贵州茅台"
            assert quotes[0].price == 1525.0


def test_resample_daily_bars_weekly():
    from ashare_crawler.models.market import KlineBar
    from ashare_crawler.providers.base import resample_daily_bars

    daily = [
        KlineBar(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.NONE,
            trade_date=date(2026, 12, 7),
            open=1500.0,
            high=1510.0,
            low=1490.0,
            close=1505.0,
            volume=1000.0,
            amount=1500000.0,
            source="exchange",
        ),
        KlineBar(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.NONE,
            trade_date=date(2026, 12, 8),
            open=1506.0,
            high=1520.0,
            low=1500.0,
            close=1515.0,
            volume=2000.0,
            amount=3020000.0,
            source="exchange",
        ),
    ]
    weekly = resample_daily_bars(daily, KlinePeriod.WEEKLY)
    assert len(weekly) == 1
    assert weekly[0].period == KlinePeriod.WEEKLY
    assert weekly[0].open == 1500.0
    assert weekly[0].close == 1515.0
    assert weekly[0].high == 1520.0
    assert weekly[0].low == 1490.0
    assert weekly[0].volume == 3000.0
    assert weekly[0].amount == 4520000.0


@pytest.mark.asyncio
async def test_tencent_kline_and_xueqiu_auth_required():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "sh600519": {
                            "qfqmonth": [
                                ["2026-12-15", "1480.0", "1525.0", "1530.0", "1470.0", "50000.0", {}, "0.45", "760000.0"]
                            ]
                        }
                    }
                },
            )
        )

        async with httpx.AsyncClient() as client:
            tx = TencentProvider(client=client, rate_per_sec=100.0)
            bars = await tx.fetch_kline(
                "600519.SH",
                KlinePeriod.MONTHLY,
                date(2026, 12, 1),
                date(2026, 12, 16),
                AdjustType.QFQ,
            )
            assert len(bars) == 1
            assert bars[0].period == KlinePeriod.MONTHLY
            assert bars[0].close == 1525.0
            assert bars[0].turnover_rate == 0.45
            assert bars[0].amount == 7600000000.0

            xq = XueqiuProvider(client=client, cookie=None)
            with pytest.raises(AuthRequiredError):
                await xq.fetch_realtime(["600519.SH"])


@pytest.mark.asyncio
async def test_tencent_kline_paginates_backwards_and_dedups():
    end = date(2026, 12, 31)
    page1_start = end - timedelta(days=639)
    page1_rows = [
        [
            (page1_start + timedelta(days=i)).isoformat(),
            "10.0",
            "11.0",
            "9.5",
            "10.5",
            "1000.0",
            {},
            "0.5",
            "100.0",
        ]
        for i in range(640)
    ]
    page2_rows = [
        [
            (page1_start - timedelta(days=i)).isoformat(),
            "9.0",
            "10.0",
            "8.5",
            "9.5",
            "900.0",
            {},
            "0.4",
            "90.0",
        ]
        for i in (0, 1, 2)
    ]
    with respx.mock(assert_all_called=True) as mock:
        route = mock.get(
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
        ).mock(
            side_effect=[
                httpx.Response(200, json={"data": {"sh600519": {"day": page1_rows}}}),
                httpx.Response(200, json={"data": {"sh600519": {"day": page2_rows}}}),
            ]
        )
        async with httpx.AsyncClient() as client:
            tx = TencentProvider(client=client, rate_per_sec=100.0)
            bars = await tx.fetch_kline(
                "600519.SH",
                KlinePeriod.DAILY,
                date(2025, 1, 1),
                end,
                AdjustType.NONE,
            )
            assert route.call_count == 2
            assert (
                (page1_start - timedelta(days=1)).isoformat()
                in route.calls[1].request.url.params["param"]
            )
            assert len(bars) == 642
            assert bars[0].trade_date == page1_start - timedelta(days=2)
            assert bars[-1].trade_date == end
            assert bars[0].amount == 900000.0
            assert bars[0].turnover_rate == 0.4
            assert [b.trade_date for b in bars] == sorted(b.trade_date for b in bars)


@pytest.mark.asyncio
async def test_eastmoney_industry_concept_boards_and_members():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://push2.eastmoney.com/api/qt/clist/get", params__contains={"fs": "m:90+t:2+f:!50"}).mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "total": 1,
                        "diff": [
                            {
                                "f12": "BK0477",
                                "f14": "酿酒行业",
                                "f3": 2.35,
                                "f8": 1.45,
                                "f20": 3500000000000.0,
                                "f104": 30,
                                "f105": 5,
                                "f128": "贵州茅台",
                                "f136": 3.12,
                            }
                        ],
                    }
                },
            )
        )
        mock.get("https://push2.eastmoney.com/api/qt/clist/get", params__contains={"fs": "m:90+t:3+f:!50"}).mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "total": 1,
                        "diff": [
                            {
                                "f12": "BK0800",
                                "f14": "人工智能",
                                "f3": 4.18,
                                "f8": 3.21,
                                "f20": 5200000000000.0,
                                "f104": 80,
                                "f105": 12,
                                "f128": "科大讯飞",
                                "f136": 9.98,
                            }
                        ],
                    }
                },
            )
        )
        mock.get("https://push2.eastmoney.com/api/qt/clist/get", params__contains={"fs": "b:BK0477+f:!50"}).mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "total": 2,
                        "diff": [
                            {"f12": "600519", "f14": "贵州茅台"},
                            {"f12": "000858", "f14": "五粮液"},
                        ],
                    }
                },
            )
        )

        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            boards = await em.fetch_boards()
            assert len(boards) == 2
            ind = next(b for b in boards if b.board_type == BoardType.INDUSTRY)
            con = next(b for b in boards if b.board_type == BoardType.CONCEPT)
            assert ind.board_code == "BK0477"
            assert ind.up_count == 30 and ind.down_count == 5 and ind.stock_count == 35
            assert ind.leading_pct_change == 3.12
            assert con.board_code == "BK0800"

            members = await em.fetch_board_members("BK0477", BoardType.INDUSTRY)
            assert [m.symbol for m in members] == ["600519.SH", "000858.SZ"]


class _FakeBSResult:
    def __init__(self, fields, rows, error_code="0", error_msg="success"):
        self.fields = fields
        self._rows = rows
        self._idx = -1
        self.error_code = error_code
        self.error_msg = error_msg

    def next(self):
        self._idx += 1
        return self._idx < len(self._rows)

    def get_row_data(self):
        return self._rows[self._idx]


class _FakeBaoStock:
    def __init__(self):
        self.login_calls = 0
        self.logout_calls = 0
        self.last_kline_kwargs = None
        self.fail_once = False

    def login(self):
        self.login_calls += 1
        return _FakeBSResult([], [])

    def logout(self):
        self.logout_calls += 1
        return _FakeBSResult([], [])

    def query_stock_basic(self):
        return _FakeBSResult(
            ["code", "code_name", "ipoDate", "outDate", "type", "status"],
            [
                ["sh.600519", "贵州茅台", "2001-08-27", "", "1", "1"],
                ["sz.000001", "平安银行", "1991-04-03", "", "1", "1"],
                ["sz.000002", "万科A", "1991-01-29", "1990-12-19", "1", "1"],  # listed, placeholder outDate -> kept
                ["sz.000003", "待退市", "1991-01-29", "2999-12-31", "1", "0"],  # status 0, future outDate -> filtered out
                ["sh.000001", "上证综指", "1991-07-15", "", "2", "1"],  # index -> filtered out
                ["sh.600001", "已退市", "1999-01-01", "2020-01-01", "1", "0"],  # delisted -> filtered out
            ],
        )

    def query_history_k_data_plus(self, **kwargs):
        self.last_kline_kwargs = kwargs
        if self.fail_once:
            self.fail_once = False
            return _FakeBSResult([], [], error_code="10001001", error_msg="session expired")
        if kwargs["frequency"] == "d":
            return _FakeBSResult(
                ["date", "open", "high", "low", "close", "volume", "amount", "turn", "pctChg"],
                [
                    ["2026-12-15", "1500.0", "1530.0", "1495.0", "1525.0", "1200000", "1800000000.0", "0.6", "1.25"],
                    ["2026-12-16", "", "", "", "", "", "", "", ""],  # suspended row -> skipped
                ],
            )
        return _FakeBSResult(
            ["date", "open", "high", "low", "close", "volume", "amount", "turn"],
            [
                ["2026-12-11", "1480.0", "1520.0", "1470.0", "1510.0", "5000000", "7500000000.0", "2.1"],
            ],
        )

    def query_adjust_factor(self, **kwargs):
        return _FakeBSResult(
            ["code", "dividOperateDate", "foreAdjustFactor", "backAdjustFactor", "adjustFactor"],
            [
                ["sh.600519", "2025-06-20", "0.985432", "12.345678", "1.014783"],
            ],
        )


@pytest.mark.asyncio
async def test_baostock_stock_list_kline_and_adj_factor():
    fake_bs = _FakeBaoStock()
    async with httpx.AsyncClient() as client:
        bs_provider = BaoStockProvider(client=client, rate_per_sec=100.0, bs_module=fake_bs)

        stocks = await bs_provider.fetch_stock_list()
        assert len(stocks) == 3
        assert stocks[0].symbol == "600519.SH"
        assert stocks[0].list_date == date(2001, 8, 27)
        assert stocks[1].symbol == "000001.SZ"
        assert stocks[2].symbol == "000002.SZ"

        # Daily QFQ with auto-relogin recovery
        fake_bs.fail_once = True
        bars = await bs_provider.fetch_kline(
            "600519.SH",
            KlinePeriod.DAILY,
            date(2026, 12, 1),
            date(2026, 12, 16),
            AdjustType.QFQ,
        )
        assert fake_bs.login_calls == 2
        assert fake_bs.last_kline_kwargs["code"] == "sh.600519"
        assert fake_bs.last_kline_kwargs["adjustflag"] == "2"
        assert len(bars) == 1
        assert bars[0].close == 1525.0
        assert bars[0].volume == 12000.0  # shares -> lots
        assert bars[0].pct_change == 1.25
        assert bars[0].source == "baostock"

        # Weekly HFQ
        weekly = await bs_provider.fetch_kline(
            "600519.SH",
            KlinePeriod.WEEKLY,
            date(2026, 12, 1),
            date(2026, 12, 16),
            AdjustType.HFQ,
        )
        assert fake_bs.last_kline_kwargs["frequency"] == "w"
        assert fake_bs.last_kline_kwargs["adjustflag"] == "1"
        assert len(weekly) == 1
        assert weekly[0].close == 1510.0

        # Adjustment factors
        factors = await bs_provider.fetch_adj_factor("600519.SH")
        assert len(factors) == 1
        assert factors[0].ex_date == date(2025, 6, 20)
        assert factors[0].qfq_factor == 0.985432
        assert factors[0].hfq_factor == 12.345678

        # BJ symbols are unsupported (should not penalize circuit breaker)
        with pytest.raises(UnsupportedProviderError):
            await bs_provider.fetch_kline("830799.BJ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 16))
        with pytest.raises(UnsupportedProviderError):
            await bs_provider.fetch_adj_factor("830799.BJ")

        bs_provider.close()
        assert fake_bs.logout_calls == 1

        # A failed logout must not leave the provider marked as logged in.
        fake_bs.logout = lambda: (_ for _ in ()).throw(OSError("socket closed"))
        bs_provider._logged_in = True
        with pytest.raises(OSError, match="socket closed"):
            bs_provider.close()
        assert bs_provider._logged_in is False


def _build_minimal_xlsx(rows: list[list[str]]) -> bytes:
    """Create a minimal valid .xlsx binary in memory for SZSE tests."""
    buf = io.BytesIO()
    shared_strings: list[str] = []
    ss_index: dict[str, int] = {}

    def _ss_id(val: str) -> int:
        if val not in ss_index:
            ss_index[val] = len(shared_strings)
            shared_strings.append(val)
        return ss_index[val]

    sheet_rows_xml: list[str] = []
    for r_idx, row in enumerate(rows, start=1):
        cells_xml: list[str] = []
        for c_idx, val in enumerate(row):
            col_letter = chr(ord("A") + c_idx)
            sid = _ss_id(val)
            cells_xml.append(f'<c r="{col_letter}{r_idx}" t="s"><v>{sid}</v></c>')
        sheet_rows_xml.append(f'<row r="{r_idx}">{"".join(cells_xml)}</row>')

    ss_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        + "".join(f"<si><t>{s}</t></si>" for s in shared_strings)
        + "</sst>"
    )
    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(sheet_rows_xml)}</sheetData>'
        "</worksheet>"
    )
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", ss_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)
    return buf.getvalue()


@pytest.mark.asyncio
async def test_exchange_provider_sse_and_szse_stock_list():
    szse_xlsx = _build_minimal_xlsx(
        [
            ["板块", "A股代码", "A股简称", "A股上市日期", "所属行业"],
            ["主板", "000001", "平安银行", "1991-04-03", "J 金融业"],
            ["创业板", "300750", "宁德时代", "2018-06-11", "C 制造业"],
        ]
    )
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://query.sse.com.cn/sseQuery/commonQuery.do").mock(
            return_value=httpx.Response(
                200,
                json={
                    "pageHelp": {
                        "total": 2,
                        "data": [
                            {
                                "A_STOCK_CODE": "600519",
                                "SEC_NAME_CN": "贵州茅台",
                                "LIST_DATE": "20010827",
                                "CSRC_CODE_DESC": "制造业",
                            },
                            {
                                "A_STOCK_CODE": "688981",
                                "SEC_NAME_CN": "中芯国际",
                                "LIST_DATE": "20200716",
                                "CSRC_CODE_DESC": "制造业",
                            },
                        ],
                    }
                },
            )
        )
        mock.get("https://www.szse.cn/api/report/ShowReport").mock(
            return_value=httpx.Response(200, content=szse_xlsx)
        )

        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            stocks = await ex.fetch_stock_list()
            assert len(stocks) == 4
            by_sym = {s.symbol: s for s in stocks}
            assert by_sym["600519.SH"].name == "贵州茅台"
            assert by_sym["600519.SH"].list_date == date(2001, 8, 27)
            assert by_sym["600519.SH"].industry == "制造业"
            assert by_sym["688981.SH"].market == "SH"
            assert by_sym["000001.SZ"].name == "平安银行"
            assert by_sym["000001.SZ"].list_date == date(1991, 4, 3)
            assert by_sym["300750.SZ"].industry == "C 制造业"
            assert all(s.source == "exchange" for s in stocks)


@pytest.mark.asyncio
async def test_exchange_provider_realtime_and_unadjusted_kline():
    with respx.mock(assert_all_called=True) as mock:
        mock.get(
            "https://yunhq.sse.com.cn:32042/v1/sh1/snap/600519",
            params={"select": "name,prev_close,open,high,low,last,change,chg_rate,volume,amount"},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": "600519",
                    "date": 20261216,
                    "time": 150000,
                    "snap": ["贵州茅台", 1525.0, 1521.11, 1528.85, 1503.88, 1514.02, -10.98, -0.72, 2820869, 4272482854],
                },
            )
        )
        mock.get("https://www.szse.cn/api/market/ssjjhq/getTimeData").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "code": "000001",
                        "name": "平安银行",
                        "open": "11.88",
                        "close": "11.91",
                        "now": "11.85",
                        "high": "11.95",
                        "low": "11.85",
                        "deltaPercent": "-0.50",
                        "volume": 1143263,
                        "amount": 1359371443.71,
                        "marketTime": "2026-12-16 15:30:00",
                    }
                },
            )
        )
        mock.get("https://yunhq.sse.com.cn:32042/v1/sh1/dayk/600519").mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": "600519",
                    "kline": [
                        [20261215, 1520.0, 1530.0, 1510.0, 1525.0, 2000000, 3050000000.0],
                        [20261216, 1521.11, 1528.85, 1503.88, 1514.02, 2820869, 4272482854.0],
                    ],
                },
            )
        )
        mock.get("https://www.szse.cn/api/market/ssjjhq/getHistoryData").mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": {
                        "picupdata": [
                            ["2026-12-16", "11.88", "11.85", "11.85", "11.95", "-0.06", "-0.50", 1143263, 1359371444.0],
                        ]
                    },
                },
            )
        )

        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)

            quotes = await ex.fetch_realtime(["600519.SH", "000001.SZ"])
            assert len(quotes) == 2
            assert quotes[0].symbol == "600519.SH"
            assert quotes[0].price == 1514.02
            assert quotes[0].prev_close == 1525.0
            assert quotes[0].open == 1521.11
            assert quotes[0].high == 1528.85
            assert quotes[0].low == 1503.88
            assert quotes[0].pct_change == -0.72
            assert quotes[0].volume == 28208.69  # shares -> lots
            assert quotes[1].symbol == "000001.SZ"
            assert quotes[1].price == 11.85
            assert quotes[1].prev_close == 11.91
            assert quotes[1].volume == 1143263.0

            sh_bars = await ex.fetch_kline(
                "600519.SH", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 16), AdjustType.NONE
            )
            assert len(sh_bars) == 2
            assert sh_bars[1].close == 1514.02
            assert sh_bars[1].volume == 28208.69

            sz_bars = await ex.fetch_kline(
                "000001.SZ", KlinePeriod.DAILY, date(2026, 12, 16), date(2026, 12, 16), AdjustType.NONE
            )
            assert len(sz_bars) == 1
            assert sz_bars[0].open == 11.88
            assert sz_bars[0].high == 11.95
            assert sz_bars[0].low == 11.85
            assert sz_bars[0].close == 11.85

            # Adjusted K-line and BJ symbols raise UnsupportedProviderError
            with pytest.raises(UnsupportedProviderError):
                await ex.fetch_kline("600519.SH", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 16), AdjustType.QFQ)
            with pytest.raises(UnsupportedProviderError):
                await ex.fetch_kline("830799.BJ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 16), AdjustType.NONE)
            with pytest.raises(UnsupportedProviderError):
                await ex.fetch_realtime(["830799.BJ"])
            with pytest.raises(UnsupportedProviderError, match="830799.BJ"):
                await ex.fetch_realtime(["600519.SH", "830799.BJ"])


def test_exchange_xlsx_parse_errors_and_size_limit():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", "<sst>")
        zf.writestr("xl/worksheets/sheet1.xml", "<worksheet />")
    with pytest.raises(ProviderError, match="XML parse failed"):
        _parse_xlsx_rows(buf.getvalue())

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/sharedStrings.xml", "<sst />")
        zf.writestr("xl/worksheets/sheet1.xml", "<worksheet />")
    raw = bytearray(buf.getvalue())
    entry_name = b"xl/sharedStrings.xml"
    central_header = raw.find(b"PK\x01\x02")
    assert central_header >= 0
    assert raw[central_header + 46 : central_header + 46 + len(entry_name)] == entry_name
    raw[central_header + 24 : central_header + 28] = (21 * 1024 * 1024).to_bytes(4, "little")
    with pytest.raises(ProviderError, match="exceeds size limit"):
        _parse_xlsx_rows(bytes(raw))


@pytest.mark.asyncio
async def test_exchange_transport_errors_and_truncated_szse_history():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://query.sse.com.cn/sseQuery/commonQuery.do").mock(
            side_effect=httpx.ConnectError("connection failed")
        )
        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            with pytest.raises(ProviderError, match="SSE stock list request failed"):
                await ex.fetch_stock_list()

    with respx.mock(assert_all_called=True) as mock:
        truncated_rows = [
            [
                (date(2026, 12, 16) - timedelta(days=offset)).isoformat(),
                "11",
                "11",
                "10",
                "12",
                "0",
                "0",
                "1",
                "1",
            ]
            for offset in range(201)
        ]
        mock.get("https://www.szse.cn/api/market/ssjjhq/getHistoryData").mock(
            return_value=httpx.Response(200, json={"data": {"picupdata": truncated_rows}})
        )
        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            with pytest.raises(ProviderError, match="later than requested start date"):
                await ex.fetch_kline(
                    "000001.SZ",
                    KlinePeriod.DAILY,
                    date(2026, 1, 1),
                    date(2026, 12, 16),
                    AdjustType.NONE,
                )


@pytest.mark.asyncio
async def test_exchange_szse_short_history_and_period_boundary_are_preserved():
    short_rows = [["2026-12-01", "11", "11", "10", "12", "0", "0", "1", "1"]]
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://www.szse.cn/api/market/ssjjhq/getHistoryData").mock(
            return_value=httpx.Response(200, json={"data": {"picupdata": short_rows}})
        )
        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            bars = await ex.fetch_kline(
                "000001.SZ",
                KlinePeriod.DAILY,
                date(2026, 11, 1),
                date(2026, 12, 16),
                AdjustType.NONE,
            )
            assert [b.trade_date for b in bars] == [date(2026, 12, 1)]

    earliest = date(2026, 12, 16) - timedelta(weeks=200)
    weekly_rows = [
        [
            (earliest + timedelta(weeks=offset)).isoformat(),
            "11",
            "11",
            "10",
            "12",
            "0",
            "0",
            "1",
            "1",
        ]
        for offset in range(201)
    ]
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://www.szse.cn/api/market/ssjjhq/getHistoryData").mock(
            return_value=httpx.Response(200, json={"data": {"picupdata": weekly_rows}})
        )
        async with httpx.AsyncClient() as client:
            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            bars = await ex.fetch_kline(
                "000001.SZ",
                KlinePeriod.WEEKLY,
                earliest - timedelta(days=3),
                date(2026, 12, 16),
                AdjustType.NONE,
            )
            assert len(bars) == 201
            assert bars[0].trade_date == earliest


@pytest.mark.asyncio
async def test_eastmoney_board_kline():
    with respx.mock(assert_all_called=True) as mock:
        mock.get(
            "https://push2his.eastmoney.com/api/qt/stock/kline/get",
            params__contains={"secid": "90.BK0477", "fqt": "0", "klt": "101"},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "name": "酿酒行业",
                        "klines": [
                            "2026-12-14,1200.0,1220.0,1230.0,1195.0,500000,800000000.0,2.92,1.67,20.0,1.2",
                            "2026-12-15,1222.0,1245.0,1250.0,1218.0,560000,910000000.0,2.62,2.05,25.0,1.4",
                        ],
                    }
                },
            )
        )

        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            bars = await em.fetch_board_kline(
                "90.bk0477",
                KlinePeriod.DAILY,
                date(2026, 12, 1),
                date(2026, 12, 16),
            )
            assert len(bars) == 2
            assert bars[0].symbol == "BK0477"
            assert bars[0].adjust == AdjustType.NONE
            assert bars[1].close == 1245.0


def test_baostock_safe_socket_patch_handles_eof_and_timeout(monkeypatch):
    import socket as socket_mod
    import sys
    import types

    from ashare_crawler.providers import baostock as bs_mod

    fake_cons = types.SimpleNamespace(
        BAOSTOCK_SERVER_IP="127.0.0.1",
        BAOSTOCK_VIP_SERVER_IP="127.0.0.2",
        BAOSTOCK_SERVER_PORT=10030,
        MESSAGE_HEADER_LENGTH=10,
        MESSAGE_SPLIT="\x01",
        COMPRESSED_MESSAGE_TYPE_TUPLE=(),
    )
    fake_context = types.SimpleNamespace(default_socket=None)

    class _FakeSocketUtil:
        def connect(self, api_key: str) -> None:
            pass

    fake_socketutil = types.SimpleNamespace(SocketUtil=_FakeSocketUtil, send_msg=lambda msg: None)

    monkeypatch.setitem(sys.modules, "baostock", types.ModuleType("baostock"))
    monkeypatch.setitem(sys.modules, "baostock.common", types.ModuleType("baostock.common"))
    monkeypatch.setitem(sys.modules, "baostock.util", types.ModuleType("baostock.util"))
    monkeypatch.setitem(sys.modules, "baostock.common.contants", fake_cons)
    monkeypatch.setitem(sys.modules, "baostock.common.context", fake_context)
    monkeypatch.setitem(sys.modules, "baostock.util.socketutil", fake_socketutil)
    monkeypatch.setattr(bs_mod, "_SOCKET_PATCH_INSTALLED", False)

    bs_mod._install_safe_socket_patch(timeout=5.0)

    class _ConnectSocket:
        def __init__(self, fail: bool = False) -> None:
            self.fail = fail
            self.timeouts: list[float] = []
            self.connected: list[tuple[str, int]] = []
            self.closed = False

        def settimeout(self, t: float) -> None:
            self.timeouts.append(t)

        def connect(self, addr: tuple[str, int]) -> None:
            if self.fail:
                raise OSError("timed out")
            self.connected.append(addr)

        def close(self) -> None:
            self.closed = True

    created: list[_ConnectSocket] = []

    def _fake_socket(family: int, sock_type: int) -> _ConnectSocket:
        assert (family, sock_type) == (socket_mod.AF_INET, socket_mod.SOCK_STREAM)
        sock = _ConnectSocket()
        created.append(sock)
        return sock

    monkeypatch.setattr(bs_mod.socket, "socket", _fake_socket)

    # Upstream calls SocketUtil().connect(api_key) on an instance.
    fake_socketutil.SocketUtil().connect("anonymous")
    assert len(created) == 1
    conn_sock = created[0]
    assert conn_sock.timeouts == [5.0]
    assert conn_sock.connected == [("127.0.0.1", 10030)]
    assert fake_context.default_socket is conn_sock

    # Also accept a class-level SocketUtil.connect(api_key) call.
    fake_socketutil.SocketUtil.connect("bs-vip-key")
    assert len(created) == 2
    vip_sock = created[1]
    assert conn_sock.closed is True
    assert vip_sock.timeouts == [5.0]
    assert vip_sock.connected == [("127.0.0.2", 10030)]
    assert fake_context.default_socket is vip_sock

    # Connect failures must surface instead of leaving default_socket as None.
    def _failing_socket(family: int, sock_type: int) -> _ConnectSocket:
        sock = _ConnectSocket(fail=True)
        created.append(sock)
        return sock

    monkeypatch.setattr(bs_mod.socket, "socket", _failing_socket)
    with pytest.raises(ProviderError, match="socket connect failed: timed out"):
        fake_socketutil.SocketUtil().connect("anonymous")
    failed_sock = created[-1]
    assert failed_sock.closed is True
    assert failed_sock.timeouts == [5.0]
    assert fake_context.default_socket is None

    class _EofSocket:
        def __init__(self) -> None:
            self.closed = False
            self.timeouts: list[float] = []

        def settimeout(self, t: float) -> None:
            self.timeouts.append(t)

        def sendall(self, data: bytes) -> None:
            pass

        def recv(self, n: int) -> bytes:
            return b""

        def close(self) -> None:
            self.closed = True

    eof_sock = _EofSocket()
    fake_context.default_socket = eof_sock
    assert fake_socketutil.send_msg("ping") is None
    assert eof_sock.closed is True
    assert fake_context.default_socket is None
    assert eof_sock.timeouts and eof_sock.timeouts[0] == 5.0

    class _TimeoutSocket(_EofSocket):
        def recv(self, n: int) -> bytes:
            raise TimeoutError("timed out")

    timeout_sock = _TimeoutSocket()
    fake_context.default_socket = timeout_sock
    assert fake_socketutil.send_msg("ping") is None
    assert timeout_sock.closed is True
    assert fake_context.default_socket is None

    class _OkSocket(_EofSocket):
        def __init__(self) -> None:
            super().__init__()
            self._chunks = [b"00\x0101\x010000hello", b"<![CDATA[]]>\n"]

        def recv(self, n: int) -> bytes:
            return self._chunks.pop(0) if self._chunks else b""

    ok_sock = _OkSocket()
    fake_context.default_socket = ok_sock
    resp = fake_socketutil.send_msg("ping")
    assert resp == "00\x0101\x010000hello<![CDATA[]]>\n"
    assert ok_sock.closed is False
    assert ok_sock.timeouts == [5.0, 5.0, 5.0]

    class _BuggySocket(_EofSocket):
        def recv(self, n: int) -> bytes:
            raise RuntimeError("unexpected bug")

    buggy_sock = _BuggySocket()
    fake_context.default_socket = buggy_sock
    with pytest.raises(RuntimeError, match="unexpected bug"):
        fake_socketutil.send_msg("ping")
    assert fake_context.default_socket is buggy_sock


@pytest.mark.asyncio
async def test_baostock_retries_once_on_pagination_exception():
    class _FailingRS:
        error_code = "0"
        error_msg = "success"
        fields = ["date", "open", "high", "low", "close", "volume", "amount", "turn", "pctChg"]

        def next(self) -> bool:
            raise ConnectionError("socket reset mid-stream")

    class _OkRS:
        error_code = "0"
        error_msg = "success"
        fields = ["date", "open", "high", "low", "close", "volume", "amount", "turn", "pctChg"]

        def __init__(self) -> None:
            self._idx = 0
            self._rows = [["2026-12-16", "10.0", "11.0", "9.5", "10.5", "10000", "105000", "1.2", "2.0"]]

        def next(self) -> bool:
            if self._idx < len(self._rows):
                self._idx += 1
                return True
            return False

        def get_row_data(self) -> list[str]:
            return self._rows[self._idx - 1]

    class _FakeBS:
        def __init__(self) -> None:
            self.logins = 0
            self.calls = 0

        def login(self):
            self.logins += 1
            return type("R", (), {"error_code": "0", "error_msg": "success"})()

        def query_history_k_data_plus(self, **kwargs):
            self.calls += 1
            return _FailingRS() if self.calls == 1 else _OkRS()

    fake_bs = _FakeBS()
    async with httpx.AsyncClient() as client:
        provider = BaoStockProvider(client=client, rate_per_sec=100.0, bs_module=fake_bs)
        bars = await provider.fetch_kline(
            "600519.SH",
            KlinePeriod.DAILY,
            date(2026, 12, 1),
            date(2026, 12, 16),
            AdjustType.QFQ,
        )
        assert len(bars) == 1
        assert bars[0].close == 10.5
        assert fake_bs.logins == 2
        assert fake_bs.calls == 2


@pytest.mark.asyncio
async def test_baostock_retries_once_on_connect_failure():
    class _FlakyConnectBS:
        def __init__(self) -> None:
            self.logins = 0
            self.calls = 0

        def login(self):
            self.logins += 1
            if self.logins == 1:
                raise ProviderError("BaoStock socket connect failed: timed out")
            return type("R", (), {"error_code": "0", "error_msg": "success"})()

        def query_history_k_data_plus(self, **kwargs):
            self.calls += 1
            return _FakeBSResult(
                ["date", "open", "high", "low", "close", "volume", "amount", "turn", "pctChg"],
                [["2026-12-16", "10.0", "11.0", "9.5", "10.5", "10000", "105000", "1.2", "2.0"]],
            )

    fake_bs = _FlakyConnectBS()
    async with httpx.AsyncClient() as client:
        provider = BaoStockProvider(client=client, rate_per_sec=100.0, bs_module=fake_bs)
        bars = await provider.fetch_kline(
            "600519.SH",
            KlinePeriod.DAILY,
            date(2026, 12, 1),
            date(2026, 12, 16),
            AdjustType.QFQ,
        )
        assert len(bars) == 1
        assert bars[0].close == 10.5
        assert fake_bs.logins == 2
        assert fake_bs.calls == 1


@pytest.mark.asyncio
async def test_baostock_does_not_retry_unexpected_query_errors():
    class _BrokenBS:
        def __init__(self) -> None:
            self.logins = 0
            self.calls = 0

        def login(self):
            self.logins += 1
            return type("R", (), {"error_code": "0", "error_msg": "success"})()

        def query_history_k_data_plus(self, **kwargs):
            self.calls += 1
            raise RuntimeError("unexpected bug")

    fake_bs = _BrokenBS()
    async with httpx.AsyncClient() as client:
        provider = BaoStockProvider(client=client, rate_per_sec=100.0, bs_module=fake_bs)
        with pytest.raises(RuntimeError, match="unexpected bug"):
            await provider.fetch_kline(
                "600519.SH",
                KlinePeriod.DAILY,
                date(2026, 12, 1),
                date(2026, 12, 16),
                AdjustType.QFQ,
            )
        assert fake_bs.logins == 1
        assert fake_bs.calls == 1


@pytest.mark.asyncio
async def test_ths_fetch_board_kline_industry_and_concept_clid():
    with respx.mock(assert_all_called=True) as mock:
        # 1. Industry board (881155): daily last.js + 2025.js backfill
        mock.get("https://d.10jqka.com.cn/v4/line/bk_881155/01/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_line_bk_881155_01_last({"year":{"2025":2,"2026":1},'
                    '"data":"20261218,1431.5,1443.5,1429.8,1438.6,33968,50000,,,,0"})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/line/bk_881155/01/2025.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_line_bk_881155_01_2025({'
                    '"data":"20250102,1199.4,1206.3,1161.5,1166.3,52958,35710,,,,0;'
                    '20250103,1168.7,1180.0,1150.0,1175.0,41000,28000,,,,0"})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/line/bk_881155/01/2026.js").mock(
            return_value=httpx.Response(
                200,
                text='quotebridge_v4_line_bk_881155_01_2026({"data":"20261218,1431.5,1443.5,1429.8,1438.6,33968,50000,,,,0"})',
            )
        )

        # 2. Concept board (309121 -> clid 886071): weekly last.js covers full range
        detail_route = mock.get("https://q.10jqka.com.cn/gn/detail/code/309121/").mock(
            return_value=httpx.Response(
                200,
                content='<input type="hidden" id="clid" value=\'886071\'>'.encode("gbk"),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/line/bk_886071/11/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_line_bk_886071_11_last({"total":"2","year":{"2024":1,"2026":1},'
                    '"data":"20240308,1000.0,1050.0,990.0,1040.0,10000,20000,,,,0;'
                    '20261218,1500.0,1520.0,1480.0,1510.0,12000,25000,,,,0"})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/line/bk_886071/21/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_line_bk_886071_21_last({"total":"1","year":{"2026":1},'
                    '"data":"20261218,1480.0,1520.0,1470.0,1510.0,50000,90000,,,,0"})'
                ),
            )
        )

        async with httpx.AsyncClient() as client:
            ths = THSProvider(client=client, rate_per_sec=100.0)

            ind_bars = await ths.fetch_board_kline(
                "ths_881155", KlinePeriod.DAILY, date(2025, 1, 1), date(2026, 12, 19)
            )
            assert [b.trade_date for b in ind_bars] == [
                date(2025, 1, 2),
                date(2025, 1, 3),
                date(2026, 12, 18),
            ]
            assert all(b.symbol == "ths_881155" and b.source == "ths" for b in ind_bars)

            gn_weekly = await ths.fetch_board_kline(
                "ths_309121", KlinePeriod.WEEKLY, date(2024, 3, 1), date(2026, 12, 19)
            )
            assert [b.trade_date for b in gn_weekly] == [date(2024, 3, 8), date(2026, 12, 18)]
            assert gn_weekly[0].symbol == "ths_309121"

            # Second call for same concept board reuses cached clid without refetching detail HTML
            gn_monthly = await ths.fetch_board_kline(
                "ths_309121", KlinePeriod.MONTHLY, date(2026, 1, 1), date(2026, 12, 19)
            )
            assert len(gn_monthly) == 1
            assert detail_route.call_count == 1

            # Non-THS board codes raise UnsupportedProviderError
            with pytest.raises(UnsupportedProviderError):
                await ths.fetch_board_kline("BK0475", KlinePeriod.DAILY, date(2026, 1, 1), date(2026, 12, 19))


@pytest.mark.asyncio
async def test_ths_http_transport_errors_map_to_provider_error():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://d.10jqka.com.cn/v4/line/bk_881155/01/last.js").mock(
            side_effect=httpx.ConnectError("connection failed")
        )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(client=client, rate_per_sec=100.0)
            with pytest.raises(ProviderError, match="THS request failed"):
                await ths.fetch_board_kline(
                    "ths_881155", KlinePeriod.DAILY, date(2026, 1, 1), date(2026, 12, 19)
                )


@pytest.mark.asyncio
async def test_ths_fetch_intraday_stock_and_boards():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://d.10jqka.com.cn/v6/time/hs_600519/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v6_time_hs_600519_last({"hs_600519":{"name":"贵州茅台",'
                    '"pre":"1500.00","date":"20261221",'
                    '"data":"0930,1515.00,30300000,1515.000,20000;0931,1530.00,61200000,1522.500,40000;"}})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/time/bk_881155/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_time_bk_881155_last({"bk_881155":{"name":"银行",'
                    '"pre":"1400.000","date":"20261221",'
                    '"data":"0930,1414.000,150556100,9.134,16482337"}})'
                ),
            )
        )
        mock.get("https://q.10jqka.com.cn/gn/detail/code/309121/").mock(
            return_value=httpx.Response(
                200,
                content='<input type="hidden" id="clid" value="886071"/>'.encode("gbk"),
            )
        )
        mock.get("https://d.10jqka.com.cn/v4/time/bk_886071/last.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_time_bk_886071_last({"bk_886071":{"name":"低空经济",'
                    '"pre":"1000.000","date":"20261221",'
                    '"data":"0930,1010.000,50000000,,500000"}})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v6/time/hs_000001/last.js").mock(
            return_value=httpx.Response(403, text="blocked")
        )

        async with httpx.AsyncClient() as client:
            ths = THSProvider(client=client, rate_per_sec=100.0)

            stock_bars = await ths.fetch_intraday("600519.SH")
            assert len(stock_bars) == 2
            assert stock_bars[0].symbol == "600519.SH"
            assert stock_bars[0].trade_date == date(2026, 12, 21)
            assert stock_bars[0].trade_time == "09:30"
            assert stock_bars[0].price == 1515.0
            assert stock_bars[0].avg_price == 1515.0
            assert stock_bars[0].prev_close == 1500.0
            assert stock_bars[0].pct_change == 1.0
            assert stock_bars[0].volume == 20000.0
            assert stock_bars[0].amount == 30300000.0
            assert stock_bars[1].trade_time == "09:31"
            assert stock_bars[1].pct_change == 2.0

            ind_bars = await ths.fetch_intraday("ths_881155")
            assert len(ind_bars) == 1
            assert ind_bars[0].symbol == "ths_881155"
            assert ind_bars[0].pct_change == 1.0

            gn_bars = await ths.fetch_intraday("ths_309121")
            assert len(gn_bars) == 1
            assert gn_bars[0].symbol == "ths_309121"
            assert gn_bars[0].avg_price is None
            assert gn_bars[0].pct_change == 1.0

            with pytest.raises(UnsupportedProviderError):
                await ths.fetch_intraday("BK0475")

            with pytest.raises(AuthRequiredError):
                await ths.fetch_intraday("000001.SZ")

            # A market suffix that disagrees with the code must not be stored as-is.
            with pytest.raises(UnsupportedProviderError):
                await ths.fetch_intraday("600519.SZ")


class _RecordingClient:
    """Minimal ``AsyncHttpClient`` that records each request URL and delegates to a real client."""

    def __init__(self, inner: httpx.AsyncClient) -> None:
        self._inner = inner
        self.urls: list[str] = []

    async def get(self, url: str, **kwargs: object) -> httpx.Response:
        self.urls.append(url)
        response: httpx.Response = await self._inner.get(url, **kwargs)  # type: ignore[arg-type]
        return response


@pytest.mark.asyncio
async def test_ths_board_intraday_uses_intraday_client_for_clid_resolution():
    """Board intraday sends both the clid lookup and the last.js request through ``intraday_client``."""
    detail_url = "https://q.10jqka.com.cn/gn/detail/code/309121/"
    bars_url = "https://d.10jqka.com.cn/v4/time/bk_886071/last.js"
    with respx.mock(assert_all_called=True) as mock:
        mock.get(detail_url).mock(
            return_value=httpx.Response(
                200,
                content='<input type="hidden" id="clid" value="886071"/>'.encode("gbk"),
            )
        )
        mock.get(bars_url).mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v4_time_bk_886071_last({"bk_886071":{"name":"低空经济",'
                    '"pre":"1000.000","date":"20261221",'
                    '"data":"0930,1010.000,50000000,,500000"}})'
                ),
            )
        )
        direct = _RecordingClient(httpx.AsyncClient())
        proxied = _RecordingClient(httpx.AsyncClient())
        try:
            ths = THSProvider(client=direct, rate_per_sec=100.0, intraday_client=proxied)

            bars = await ths.fetch_intraday("ths_309121")

            assert len(bars) == 1
            # Neither the clid lookup nor the last.js request may fall back to the direct client.
            assert direct.urls == []
            assert proxied.urls == [detail_url, bars_url]
        finally:
            await direct._inner.aclose()
            await proxied._inner.aclose()


@pytest.mark.asyncio
async def test_ths_retries_transient_gateway_and_transport_errors():
    payload = (
        'quotebridge_v6_time_hs_600519_last({"hs_600519":{"date":"20261221","pre":"1500.00",'
        '"data":"0930,1505.00,100000.0,1505.00,100"}})'
    )
    with respx.mock(assert_all_called=True) as mock:
        route = mock.get("https://d.10jqka.com.cn/v6/time/hs_600519/last.js").mock(
            side_effect=[
                httpx.Response(502, text="Bad Gateway"),
                httpx.ConnectError("reset by peer"),
                httpx.Response(504, text="Gateway Timeout"),
                httpx.Response(200, text=payload),
            ]
        )
        auth_route = mock.get("https://d.10jqka.com.cn/v6/time/hs_000001/last.js").mock(
            return_value=httpx.Response(403, text="Forbidden")
        )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(
                client=client,
                rate_per_sec=100.0,
                max_retries=3,
                retry_backoff=0.0,
            )
            bars = await ths.fetch_intraday("600519.SH")
            assert len(bars) == 1
            assert route.call_count == 4

            # 403 must not be retried.
            with pytest.raises(AuthRequiredError):
                await ths.fetch_intraday("000001.SZ")
            assert auth_route.call_count == 1


@pytest.mark.asyncio
async def test_ths_logs_each_retry_and_final_failure():
    url = "https://d.10jqka.com.cn/v6/time/hs_600519/last.js"
    with respx.mock(assert_all_called=True) as mock:
        # Three attempts, all failing: one retry is logged, then the final failure.
        route = mock.get(url).mock(
            side_effect=[
                httpx.Response(502, text="Bad Gateway"),
                httpx.Response(502, text="Bad Gateway"),
                httpx.Response(504, text="Gateway Timeout"),
            ]
        )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(
                client=client,
                rate_per_sec=100.0,
                max_retries=2,
                retry_backoff=0.0,
            )
            with (
                patch("ashare_crawler.providers.ths.logger") as ths_logger,
                pytest.raises(ProviderError),
            ):
                await ths.fetch_intraday("600519.SH")
            # Every attempt but the last is logged as a warning before it is retried; the
            # final 5xx is logged with its traceback when it is handed back to the caller.
            assert [c.args[0] for c in ths_logger.warning.call_args_list] == [
                f"THS request got 502, retrying (retry 1/2, backoff=0.0s): {url}",
                f"THS request got 502, retrying (retry 2/2, backoff=0.0s): {url}",
            ]
            ths_logger.exception.assert_called_once_with(
                f"THS request got 504, retries exhausted (2): {url}"
            )
            assert route.call_count == 3


@pytest.mark.asyncio
async def test_ths_logs_retries_and_failure_for_transport_errors():
    url = "https://d.10jqka.com.cn/v6/time/hs_600519/last.js"
    with respx.mock(assert_all_called=True) as mock:
        # A timeout is retried, then a transport error exhausts the retries.
        route = mock.get(url).mock(
            side_effect=[
                httpx.ReadTimeout("timed out"),
                httpx.ConnectError("reset by peer"),
                httpx.ConnectError("reset by peer"),
            ]
        )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(
                client=client,
                rate_per_sec=100.0,
                max_retries=2,
                retry_backoff=0.0,
            )
            with (
                patch("ashare_crawler.providers.ths.logger") as ths_logger,
                pytest.raises(ProviderError, match="reset by peer"),
            ):
                await ths.fetch_intraday("600519.SH")
            assert [c.args[0] for c in ths_logger.warning.call_args_list] == [
                f"THS request timeout, retrying (retry 1/2, backoff=0.0s): {url}",
                f"THS transport error, retrying (retry 2/2, backoff=0.0s): {url}: ConnectError: reset by peer",
            ]
            ths_logger.exception.assert_called_once_with(
                f"THS transport error, retries exhausted (2): {url}: ConnectError: reset by peer"
            )
            assert route.call_count == 3


@pytest.mark.asyncio
async def test_eastmoney_auction_logs_retries_and_final_failure():
    url = "https://push2.eastmoney.com/api/qt/stock/details/get"
    with respx.mock(assert_all_called=True) as mock:
        # Both transport attempts fail, so the request is given up and reported.
        errors = [httpx.ReadTimeout("timed out"), httpx.ConnectError("reset by peer")]
        route = mock.get(url).mock(side_effect=errors)
        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            with (
                patch("ashare_crawler.providers.eastmoney.logger") as em_logger,
                pytest.raises(ProviderError, match="reset by peer") as exc_info,
            ):
                await em.fetch_auction("600519.SH")
            # Each failed attempt is logged with the symbol, attempt number and cause. Arguments
            # are passed to loguru unformatted, so the message is only built when it is emitted.
            template = "Auction request attempt {}/2 failed for {}: url={} error={!r}"
            assert [c.args for c in em_logger.warning.call_args_list] == [
                (template, 1, "600519.SH", url, errors[0]),
                (template, 2, "600519.SH", url, errors[1]),
            ]
            # The final failure is logged and the original transport error is kept as its cause.
            em_logger.error.assert_called_once_with(
                "Auction request failed for {}: url={} error={!r}", "600519.SH", url, errors[1]
            )
            assert exc_info.value.__cause__ is errors[1]
            assert route.call_count == 2


@pytest.mark.asyncio
async def test_eastmoney_auction_parses_details_and_filters_time_window():
    url = "https://push2.eastmoney.com/api/qt/stock/details/get"
    payload = {
        "data": {
            "prePrice": 10.0,
            # Ticks are ordered by time; entries before 09:15:00 are skipped and parsing
            # stops at the first tick from 09:30:00.
            "details": [
                "09:14:59,9.90,5,1,2",
                "09:15:00,10.10,12,2,2",
                "09:25:00,10.50,300,40,4",
                "not-a-tick",
                "09:26:00,10.40,7",
                12345,
                "09:27:00,-,3,1,1",
                "09:28:00,0,3,1,1",
                "09:29:59,10.45,8,x,1",
                "09:30:00,10.46,9,1,1",
                "09:30:03,10.47,9,1,1",
            ],
        }
    }
    with respx.mock(assert_all_called=True) as mock:
        mock.get(url).mock(return_value=httpx.Response(200, json=payload))
        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            ticks = await em.fetch_auction("sh600519", trade_date=date(2026, 12, 24))

    assert [(t.trade_time, t.price) for t in ticks] == [
        ("09:15:00", 10.1),
        ("09:25:00", 10.5),
        ("09:29:59", 10.45),
    ]
    assert all(
        t.symbol == "600519.SH" and t.trade_date == date(2026, 12, 24) and t.source == "eastmoney"
        for t in ticks
    )
    # Volume stays in lots; the amount is lots * 100 shares * price.
    assert [(t.volume, t.amount) for t in ticks] == [
        (12.0, round(10.1 * 12 * 100, 2)),
        (300.0, round(10.5 * 300 * 100, 2)),
        (8.0, round(10.45 * 8 * 100, 2)),
    ]
    # Deal count and the buy/sell flag come from the 4th and 5th fields; unknown values fall
    # back to 0 and "N".
    assert [(t.deal_count, t.bs_flag) for t in ticks] == [(2, "B"), (40, "N"), (0, "S")]
    # Change is relative to prePrice; the 09:25 open match is kept as an ordinary tick.
    assert [(t.prev_close, t.pct_change) for t in ticks] == [
        (10.0, 1.0),
        (10.0, 5.0),
        (10.0, 4.5),
    ]


@pytest.mark.asyncio
async def test_eastmoney_auction_handles_missing_or_unusable_source_data():
    url = "https://push2.eastmoney.com/api/qt/stock/details/get"
    responses = [
        # No data at all.
        {},
        # No prePrice: change stays unset instead of dividing by zero.
        {"data": {"details": ["09:20:00,10.00,1,1,1"]}},
        # Pre-close of zero is unusable in the same way.
        {"data": {"prePrice": 0, "details": ["09:20:00,10.00,1,1,1"]}},
    ]
    expected = [
        [],
        [("09:20:00", None, None)],
        [("09:20:00", 0.0, None)],
    ]
    with respx.mock(assert_all_called=True) as mock:
        route = mock.get(url)
        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            for body, want in zip(responses, expected, strict=True):
                route.mock(return_value=httpx.Response(200, json=body))
                ticks = await em.fetch_auction("600519.SH")
                assert [(t.trade_time, t.prev_close, t.pct_change) for t in ticks] == want
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://d.10jqka.com.cn/v2/blockrank/881155/199112/d2000.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v2_blockrank_881155_199112_d2000({"block":{"name":"银行"},'
                    '"items":[{"5":"600000","55":"浦发银行"},{"5":"000001","55":"平安银行"},'
                    '{"5":"600000","55":"浦发银行"}]})'
                ),
            )
        )
        mock.get("https://q.10jqka.com.cn/gn/detail/code/309121/").mock(
            return_value=httpx.Response(
                200,
                content='<input id="clid" value="886071"/>'.encode("gbk"),
            )
        )
        mock.get("https://d.10jqka.com.cn/v2/blockrank/886071/199112/d2000.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v2_blockrank_886071_199112_d2000({"block":{"name":"AI PC"},'
                    '"items":[{"5":"600536","55":"中国软件"}]})'
                ),
            )
        )
        mock.get("https://d.10jqka.com.cn/v2/blockrank/881199/199112/d2000.js").mock(
            return_value=httpx.Response(403, text="Forbidden")
        )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(client=client, rate_per_sec=100.0, retry_backoff=0.0)

            ind = await ths.fetch_board_members("ths_881155", BoardType.INDUSTRY)
            assert [(m.symbol, m.stock_name, m.board_code, m.board_type, m.source) for m in ind] == [
                ("600000.SH", "浦发银行", "ths_881155", BoardType.INDUSTRY, "ths"),
                ("000001.SZ", "平安银行", "ths_881155", BoardType.INDUSTRY, "ths"),
            ]

            gn = await ths.fetch_board_members("ths_309121", BoardType.CONCEPT)
            assert [(m.symbol, m.stock_name, m.board_code, m.board_type) for m in gn] == [
                ("600536.SH", "中国软件", "ths_309121", BoardType.CONCEPT),
            ]

            with pytest.raises(AuthRequiredError):
                await ths.fetch_board_members("ths_881199", BoardType.INDUSTRY)

            with pytest.raises(UnsupportedProviderError):
                await ths.fetch_board_members("BK0475", BoardType.INDUSTRY)


@pytest.mark.asyncio
async def test_ths_clid_cache_persists_across_instances(tmp_path):
    """Resolved concept clid mappings persist to disk and avoid repeat detail page fetches."""
    cache_path = tmp_path / "ths_clid_cache.json"
    with respx.mock(assert_all_called=True) as mock:
        detail_route = mock.get("https://q.10jqka.com.cn/gn/detail/code/309121/").mock(
            return_value=httpx.Response(
                200,
                content=b'<input type="hidden" id="clid" value="886071">',
            )
        )
        blockrank_route = mock.get("https://d.10jqka.com.cn/v2/blockrank/886071/199112/d2000.js").mock(
            return_value=httpx.Response(
                200,
                text=(
                    'quotebridge_v2_blockrank_886071_199112_d2000({"block":{"name":"AI PC"},'
                    '"items":[{"5":"600536","55":"中国软件"}]})'
                ),
            )
        )
        async with httpx.AsyncClient() as client:
            ths1 = THSProvider(
                client=client,
                rate_per_sec=100.0,
                retry_backoff=0.0,
                clid_cache_path=cache_path,
            )
            members1 = await ths1.fetch_board_members("ths_309121", BoardType.CONCEPT)
            assert len(members1) == 1
            assert detail_route.call_count == 1
            assert cache_path.exists()

            # A fresh provider instance loads the cache from disk and skips the detail HTML request.
            ths2 = THSProvider(
                client=client,
                rate_per_sec=100.0,
                retry_backoff=0.0,
                clid_cache_path=cache_path,
            )
            members2 = await ths2.fetch_board_members("ths_309121", BoardType.CONCEPT)
            assert len(members2) == 1
            assert detail_route.call_count == 1
            assert blockrank_route.call_count == 2

    # Corrupted cache file falls back cleanly without crashing initialization.
    corrupt_path = tmp_path / "corrupt_clid.json"
    corrupt_path.write_text("{not-json", encoding="utf-8")
    async with httpx.AsyncClient() as client:
        ths3 = THSProvider(client=client, clid_cache_path=corrupt_path)
        assert ths3._clid_cache == {}


def test_eastmoney_provider_rejects_non_positive_auction_rate():
    """A zero or negative auction rate must fail fast instead of misbehaving at request time."""
    client = httpx.AsyncClient()
    try:
        for bad in (0.0, -1.5):
            with pytest.raises(ValueError, match="auction_rate_per_sec must be positive"):
                EastmoneyProvider(client=client, auction_rate_per_sec=bad)
    finally:
        asyncio.run(client.aclose())


@pytest.mark.asyncio
async def test_eastmoney_fetch_auction_502_retries_then_raises_unsupported_without_breaker():
    """Per-symbol HTTP 502 retries once, then raises UnsupportedProviderError without tripping breaker."""
    from ashare_crawler.providers.router import FailoverRouter

    url = "https://push2.eastmoney.com/api/qt/stock/details/get"
    with respx.mock(assert_all_called=True) as mock:
        route = mock.get(url)
        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0, auction_rate_per_sec=100.0)
            router = FailoverRouter({"eastmoney": em}, failure_threshold=2)

            # 1. Persistent 502 (e.g. delisted stock) retries once and does NOT penalize router health.
            route.mock(return_value=httpx.Response(502, text="Bad Gateway"))
            for _ in range(3):
                with pytest.raises(ProviderError, match="HTTP 502"):
                    await router.execute("auction", lambda p: p.fetch_auction("000047.SZ"))
            assert router.health["eastmoney"].consecutive_failures == 0
            assert not router.health["eastmoney"].is_open

            # 2. Transient 502 followed by 200 succeeds on the second attempt.
            route.side_effect = [
                httpx.Response(502, text="Bad Gateway"),
                httpx.Response(
                    200,
                    json={"data": {"prePrice": 10.0, "details": ["09:20:00,10.10,5,2,2"]}},
                ),
            ]
            ticks = await em.fetch_auction("600519.SH")
            assert len(ticks) == 1
            assert ticks[0].price == 10.10


@pytest.mark.asyncio
async def test_tencent_fetch_intraday_main_star_and_board_rejection():
    """Tencent fetch_intraday converts cumulative lots/shares into per-minute bars and rejects board codes."""
    url = "https://web.ifzq.gtimg.cn/appstock/app/minute/query"
    with respx.mock(assert_all_called=True) as mock:
        mock.get(url, params={"code": "sh600519"}).mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "sh600519": {
                            "data": {
                                "date": "20261225",
                                "data": [
                                    "0930 1500.00 100 15000000.00",
                                    "0931 1515.00 150 22575000.00",
                                    "1505 1515.00 150 22575000.00",
                                ],
                            },
                            "qt": {"sh600519": ["1", "贵州茅台", "600519", "1515.00", "1500.00"]},
                        }
                    },
                },
            )
        )
        mock.get(url, params={"code": "sh688981"}).mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "sh688981": {
                            "data": {
                                "date": "20261225",
                                "data": [
                                    "0930 100.00 10000 1000000.00",
                                    "0931 102.00 15000 1510000.00",
                                ],
                            },
                            "qt": {"sh688981": ["1", "中芯国际", "688981", "102.00", "100.00"]},
                        }
                    },
                },
            )
        )
        async with httpx.AsyncClient() as client:
            tx = TencentProvider(client=client, rate_per_sec=100.0)

            # Main board: cumulative lots -> per-minute shares (x100), post-market 15:05 excluded
            main_bars = await tx.fetch_intraday("600519.SH")
            assert [b.trade_time for b in main_bars] == ["09:30", "09:31"]
            assert main_bars[0].trade_date == date(2026, 12, 25)
            assert main_bars[0].volume == 10000.0
            assert main_bars[0].amount == 15000000.0
            assert main_bars[1].volume == 5000.0
            assert main_bars[1].amount == 7575000.0
            assert main_bars[1].pct_change == 1.0
            assert main_bars[1].avg_price == 1505.0
            assert main_bars[1].source == "tencent"

            # STAR board: cumulative shares (x1) auto-detected
            star_bars = await tx.fetch_intraday("688981.SH")
            assert [b.trade_time for b in star_bars] == ["09:30", "09:31"]
            assert star_bars[0].volume == 10000.0
            assert star_bars[1].volume == 5000.0
            assert star_bars[1].amount == 510000.0

            # Board codes rejected with UnsupportedProviderError so router falls back to THS
            with pytest.raises(UnsupportedProviderError):
                await tx.fetch_intraday("ths_881155")


@pytest.mark.asyncio
async def test_eastmoney_and_exchange_fetch_stock_list_filters_delisted():
    """Eastmoney and SSE stock list endpoints must skip delisted stocks while keeping active ST stocks."""
    szse_xlsx = _build_minimal_xlsx(
        [
            ["A股代码", "A股简称", "A股上市日期", "所属行业"],
            ["000001", "平安银行", "1991-04-03", "J 金融业"],
        ]
    )
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://82.push2.eastmoney.com/api/qt/clist/get").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "total": 6,
                        "diff": [
                            {"f12": "000001", "f13": 0, "f14": "平安银行", "f100": "银行", "f148": 1089, "f292": 5},
                            {"f12": "000010", "f13": 0, "f14": "*ST美丽", "f100": "基础建设", "f148": 4, "f292": 5},
                            {"f12": "000033", "f13": 0, "f14": "新都退", "f100": "-", "f148": 2, "f292": 7},
                            {"f12": "000040", "f13": 0, "f14": "*ST旭蓝", "f100": "-", "f148": 2, "f292": 5},
                            {"f12": "920305", "f13": 0, "f14": "云创退", "f100": "-", "f148": 0, "f292": 7},
                            {"f12": "600519", "f13": 1, "f14": "贵州茅台", "f100": "白酒"},
                        ],
                    }
                },
            )
        )
        mock.get("https://query.sse.com.cn/sseQuery/commonQuery.do").mock(
            return_value=httpx.Response(
                200,
                json={
                    "pageHelp": {
                        "total": 5,
                        "data": [
                            {
                                "A_STOCK_CODE": "600000",
                                "SEC_NAME_CN": "浦发银行",
                                "LIST_DATE": "19991110",
                                "DELIST_DATE": "-",
                                "STATE_CODE": "2",
                                "STATE_CODE_STOCK": "4",
                                "CSRC_CODE_DESC": "金融业",
                            },
                            {
                                "A_STOCK_CODE": "600053",
                                "SEC_NAME_CN": "*ST九鼎",
                                "LIST_DATE": "19970519",
                                "DELIST_DATE": "-",
                                "STATE_CODE": "7",
                                "STATE_CODE_STOCK": "8",
                                "CSRC_CODE_DESC": "金融业",
                            },
                            {
                                "A_STOCK_CODE": "600001",
                                "SEC_NAME_CN": "-",
                                "COMPANY_ABBR": "邯郸钢铁",
                                "LIST_DATE": "19980122",
                                "DELIST_DATE": "20091229",
                                "STATE_CODE": "3",
                                "STATE_CODE_STOCK": "6",
                                "CSRC_CODE_DESC": "制造业",
                            },
                            {
                                "A_STOCK_CODE": "600070",
                                "SEC_NAME_CN": "退市样例",
                                "LIST_DATE": "19970604",
                                "DELIST_DATE": "20250430",
                                "STATE_CODE": "2",
                                "STATE_CODE_STOCK": "4",
                                "CSRC_CODE_DESC": "制造业",
                            },
                            {
                                "A_STOCK_CODE": "600074",
                                "SEC_NAME_CN": "-",
                                "COMPANY_ABBR": "退市保千",
                                "LIST_DATE": "20000601",
                                "DELIST_DATE": "-",
                                "STATE_CODE": "2",
                                "STATE_CODE_STOCK": "4",
                                "CSRC_CODE_DESC": "制造业",
                            },
                        ],
                    }
                },
            )
        )
        mock.get("https://www.szse.cn/api/report/ShowReport").mock(
            return_value=httpx.Response(200, content=szse_xlsx)
        )

        async with httpx.AsyncClient() as client:
            em = EastmoneyProvider(client=client, rate_per_sec=100.0)
            em_stocks = await em.fetch_stock_list()
            assert [s.symbol for s in em_stocks] == ["000001.SZ", "000010.SZ", "600519.SH"]

            ex = ExchangeProvider(client=client, rate_per_sec=100.0)
            ex_stocks = await ex.fetch_stock_list()
            assert [s.symbol for s in ex_stocks] == ["600000.SH", "600053.SH", "000001.SZ"]


async def test_ths_clid_cache_write_is_coalesced(tmp_path, monkeypatch):
    """A burst of concept resolutions shares one cache write instead of one write each."""
    cache_path = tmp_path / "ths_clid_cache.json"
    calls = 0
    real_save = THSProvider._save_clid_cache

    def counting_save(self):
        nonlocal calls
        calls += 1
        real_save(self)

    monkeypatch.setattr(THSProvider, "_save_clid_cache", counting_save)
    with respx.mock(assert_all_called=True) as mock:
        for code in ("309121", "309122", "309123", "309124"):
            mock.get(f"https://q.10jqka.com.cn/gn/detail/code/{code}/").mock(
                return_value=httpx.Response(200, content=b'<input type="hidden" id="clid" value="886071">')
            )
        async with httpx.AsyncClient() as client:
            ths = THSProvider(
                client=client,
                rate_per_sec=100.0,
                retry_backoff=0.0,
                clid_cache_path=cache_path,
                clid_cache_flush_interval=60.0,
            )
            codes = ("309121", "309122", "309123", "309124")
            clids = [await ths._resolve_ths_clid(code) for code in codes]

    assert clids == ["886071"] * 4
    # First resolution writes immediately; every later one joins the single trailing write.
    assert calls == 1
    assert ths._clid_cache_flush_timer is not None
    ths.flush_clid_cache()
    assert calls == 2
    try:
        cached_clids = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        pytest.fail(f"cannot read or parse clid cache: {exc}")
    assert cached_clids == {c: "886071" for c in codes}


async def test_ths_clid_cache_not_configured_never_writes(tmp_path, monkeypatch):
    """Without a cache path the scheduler must not create timers or write anything."""
    monkeypatch.setattr(
        THSProvider, "_save_clid_cache", lambda self: pytest.fail("cache write without a cache path")
    )
    async with httpx.AsyncClient() as client:
        ths = THSProvider(client=client)
        assert await ths._resolve_ths_clid("886071") == "886071"


@pytest.mark.asyncio
async def test_eltdx_fetch_auction_same_day_series_and_snapshot():
    """EltdxProvider parses 09:15-09:29 virtual ticks, drops tail auction, and adds 09:25 open match."""
    from types import SimpleNamespace

    from ashare_crawler.providers.eltdx import EltdxProvider

    series_calls: list[tuple[str, date | None]] = []

    class _FakeAuctions:
        def series(self, code: str, date: date | None = None):
            series_calls.append((code, date))
            return SimpleNamespace(
                points=[
                    SimpleNamespace(
                        time_label="09:15:02",
                        price=1526.7501,
                        price_milli=1526750,
                        matched_volume=221,
                        unmatched_direction_raw=1,
                        unmatched_signed_raw=10,
                    ),
                    SimpleNamespace(
                        time_label="09:24:59",
                        price=1515.3001,
                        price_milli=1515300,
                        matched_volume=403,
                        unmatched_direction_raw=-1,
                        unmatched_signed_raw=-5,
                    ),
                    # Tail auction must be excluded from pre-market call-auction ticks.
                    SimpleNamespace(
                        time_label="14:59:59",
                        price=1531.49,
                        price_milli=1531490,
                        matched_volume=178,
                        unmatched_direction_raw=-1,
                        unmatched_signed_raw=-44,
                    ),
                ]
            )

    class _FakeQuotes:
        def get_snapshots(self, codes: list[str]):
            assert codes == ["sh600519"]
            return [
                SimpleNamespace(
                    pre_close_price=1526.75,
                    open_price=1518.75,
                    open_amount_yuan=61205600.0,
                )
            ]

    fake_tdx = SimpleNamespace(auctions=_FakeAuctions(), quotes=_FakeQuotes())

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)
        ticks = await provider.fetch_auction("600519.SH")

    assert len(series_calls) == 1
    assert series_calls[0][0] == "sh600519"
    assert [t.trade_time for t in ticks] == ["09:15:02", "09:24:59", "09:25:00"]
    assert ticks[0].price == 1526.75
    assert ticks[0].volume == 221.0
    assert ticks[0].bs_flag == "B"
    assert ticks[0].prev_close == 1526.75
    assert ticks[0].pct_change == 0.0
    assert ticks[0].source == "eltdx"

    assert ticks[1].price == 1515.3
    assert ticks[1].bs_flag == "S"

    # Official 09:25:00 match synthesized from snapshot open_price + open_amount_yuan.
    assert ticks[2].price == 1518.75
    assert ticks[2].volume == 403.0
    assert ticks[2].amount == 61205600.0
    assert ticks[2].bs_flag == "N"
    assert ticks[2].pct_change == round((1518.75 - 1526.75) / 1526.75 * 100.0, 2)


@pytest.mark.asyncio
async def test_eltdx_fetch_auction_explicit_today_still_falls_back_to_live_session(monkeypatch):
    """An explicit today trade_date keeps the live-session fallback when today is not yet indexed."""
    from types import SimpleNamespace

    from ashare_crawler.providers import eltdx as eltdx_module
    from ashare_crawler.providers.eltdx import EltdxProvider

    today = date(2026, 12, 25)  # Friday
    fixed_now = datetime(2026, 12, 25, 9, 40, tzinfo=eltdx_module._SHANGHAI_TZ)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now

    monkeypatch.setattr(eltdx_module, "datetime", _FixedDatetime)

    series_calls: list[date | None] = []

    class _FakeAuctions:
        def series(self, code: str, date: date | None = None):
            series_calls.append(date)
            # Today is not indexed under YYYYMMDD yet; only the live session has points.
            points = (
                []
                if date is not None
                else [SimpleNamespace(time_label="09:20:00", price_milli=1520000, matched_volume=5)]
            )
            return SimpleNamespace(points=points)

    class _FakeQuotes:
        def get_snapshots(self, codes: list[str]):
            return [SimpleNamespace(pre_close_price=1520.0, open_price=1520.0, open_amount_yuan=1000.0)]

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(
            client=client,
            rate_per_sec=100.0,
            tdx_client=SimpleNamespace(auctions=_FakeAuctions(), quotes=_FakeQuotes()),
        )
        ticks = await provider.fetch_auction("600519.SH", trade_date=today)

    assert series_calls == [today, None]
    assert [t.trade_time for t in ticks] == ["09:20:00", "09:25:00"]
    assert all(t.trade_date == today for t in ticks)


@pytest.mark.asyncio
async def test_eltdx_fetch_auction_historical_uses_auction_data_helper():
    """Historical trade_date uses eltdx helpers.auction_data and replaces virtual 09:25 with official match."""
    from types import SimpleNamespace

    from ashare_crawler.providers.eltdx import EltdxProvider

    helper_calls: list[tuple[str, date | None]] = []

    class _FakeHelpers:
        def auction_data(self, code: str, date: date | None = None):
            helper_calls.append((code, date))
            return SimpleNamespace(
                pre_close_price=12.10,
                series=SimpleNamespace(
                    points=[
                        SimpleNamespace(
                            time_label="09:15:00",
                            price=12.08,
                            price_milli=12080,
                            matched_volume=100,
                            unmatched_direction_raw=0,
                            unmatched_signed_raw=0,
                        ),
                        SimpleNamespace(
                            time_label="09:25:00",
                            price=12.07,
                            price_milli=12070,
                            matched_volume=999,
                            unmatched_direction_raw=-1,
                            unmatched_signed_raw=-10,
                        ),
                    ]
                ),
                snapshot_0925=SimpleNamespace(
                    price=12.05,
                    price_milli=12050,
                    volume=1729,
                    trade_amount_yuan=2083445.0,
                    order_count=127,
                    side="buy",
                ),
            )

    fake_tdx = SimpleNamespace(helpers=_FakeHelpers())
    target_date = date(2025, 12, 1)

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(client=client, rate_per_sec=100.0, tdx_client=fake_tdx)
        ticks = await provider.fetch_auction("000001.SZ", trade_date=target_date)

    assert helper_calls == [("sz000001", target_date)]
    assert [t.trade_time for t in ticks] == ["09:15:00", "09:25:00"]
    assert all(t.trade_date == target_date and t.prev_close == 12.10 for t in ticks)
    assert ticks[1].price == 12.05
    assert ticks[1].volume == 1729.0
    assert ticks[1].amount == 2083445.0
    assert ticks[1].deal_count == 127
    assert ticks[1].bs_flag == "B"


@pytest.mark.asyncio
async def test_eltdx_fetch_auction_rejects_boards_handles_empty_and_closes():
    """EltdxProvider rejects boards, returns [] on non-trading/tail-only days, wraps errors, and closes owned client."""
    from types import SimpleNamespace

    from ashare_crawler.providers.base import UnsupportedProviderError
    from ashare_crawler.providers.eltdx import EltdxProvider

    closed = False

    class _FakeAuctions:
        def __init__(self, fail: bool = False):
            self.fail = fail

        def series(self, code: str, date: date | None = None):
            if self.fail:
                raise RuntimeError("TDX connection reset")
            return SimpleNamespace(
                points=[
                    SimpleNamespace(
                        time_label="14:57:14",
                        price=8.7,
                        price_milli=8700,
                        matched_volume=100,
                        unmatched_direction_raw=0,
                    )
                ]
            )

    class _FakeQuotes:
        def get_snapshots(self, codes: list[str]):
            raise AssertionError("get_snapshots should not be called when morning points are empty")

    def _close():
        nonlocal closed
        closed = True

    async with httpx.AsyncClient() as client:
        provider = EltdxProvider(
            client=client,
            rate_per_sec=100.0,
            tdx_client_factory=lambda: SimpleNamespace(
                auctions=_FakeAuctions(),
                quotes=_FakeQuotes(),
                close=_close,
            ),
        )
        with pytest.raises(UnsupportedProviderError):
            await provider.fetch_auction("ths_881155")

        # Afternoon-only points (e.g. BJ or non-trading day) return [] without calling snapshots.
        assert await provider.fetch_auction("920001.BJ") == []
        provider.close()
        assert closed is True

        failing = EltdxProvider(
            client=client,
            rate_per_sec=100.0,
            tdx_client=SimpleNamespace(auctions=_FakeAuctions(fail=True), quotes=_FakeQuotes()),
        )
        with pytest.raises(ProviderError, match="TDX connection reset"):
            await failing.fetch_auction("600519.SH")
