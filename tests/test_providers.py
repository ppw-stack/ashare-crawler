from datetime import date

import httpx
import pytest
import respx

from ashare_crawler.models.market import AdjustType, BoardType, KlinePeriod
from ashare_crawler.providers import (
    AuthRequiredError,
    EastmoneyProvider,
    SinaProvider,
    TencentProvider,
    XueqiuProvider,
)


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


@pytest.mark.asyncio
async def test_sina_realtime_and_weekly_resample():
    sina_hq = (
        'var hq_str_sh600519="贵州茅台,1512.00,1510.00,1525.00,1530.00,1508.00,'
        '0,0,1200000,1800000000,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,2026-12-15,15:00:00,00";'
    ).encode("gbk")

    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://hq.sinajs.cn/list=sh600519").mock(
            return_value=httpx.Response(200, content=sina_hq)
        )
        mock.get(
            "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
        ).mock(
            return_value=httpx.Response(
                200,
                json=[
                    {"day": "2026-12-07", "open": "1500", "high": "1510", "low": "1490", "close": "1505", "volume": "100000"},
                    {"day": "2026-12-08", "open": "1506", "high": "1520", "low": "1500", "close": "1515", "volume": "200000"},
                ],
            )
        )

        async with httpx.AsyncClient() as client:
            sina = SinaProvider(client=client, rate_per_sec=100.0)
            quotes = await sina.fetch_realtime(["600519.SH"])
            assert len(quotes) == 1
            assert quotes[0].price == 1525.0

            weekly = await sina.fetch_kline(
                "600519.SH",
                KlinePeriod.WEEKLY,
                date(2026, 12, 1),
                date(2026, 12, 16),
            )
            assert len(weekly) == 1
            assert weekly[0].period == KlinePeriod.WEEKLY
            assert weekly[0].open == 1500.0
            assert weekly[0].close == 1515.0
            assert weekly[0].high == 1520.0
            assert weekly[0].low == 1490.0


@pytest.mark.asyncio
async def test_tencent_kline_and_xueqiu_auth_required():
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": {
                        "sh600519": {
                            "qfqmonth": [
                                ["2026-12-15", "1480.0", "1525.0", "1530.0", "1470.0", "50000.0"]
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

            xq = XueqiuProvider(client=client, cookie=None)
            with pytest.raises(AuthRequiredError):
                await xq.fetch_heat_rank()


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


@pytest.mark.asyncio
async def test_sina_boards_fallback():
    sina_hy = 'var S_Finance_bankuai_sinaindustry = {"new_jrhy":"new_jrhy,金融行业,100,12.5,0.2,1.65,1000,2000,sh601318,2.1,50.0,1.0,中国平安"};'.encode("gbk")
    with respx.mock(assert_all_called=True) as mock:
        mock.get("https://vip.stock.finance.sina.com.cn/q/view/newSinaHy.php").mock(
            return_value=httpx.Response(200, content=sina_hy)
        )
        async with httpx.AsyncClient() as client:
            sina = SinaProvider(client=client, rate_per_sec=100.0)
            boards = await sina.fetch_boards(BoardType.INDUSTRY)
            assert len(boards) == 1
            assert boards[0].board_name == "金融行业"
            assert boards[0].board_type == BoardType.INDUSTRY
            assert boards[0].pct_change == 1.65
            assert boards[0].leading_stock == "中国平安"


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
