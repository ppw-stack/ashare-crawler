from datetime import date

import httpx
import pytest
import respx

from ashare_crawler.models.market import AdjustType, KlinePeriod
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
