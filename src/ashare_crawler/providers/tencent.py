"""Tencent Finance (腾讯财经) data provider."""

from datetime import date, datetime
import re
from typing import Any

from ashare_crawler.models.market import (
    AdjustType,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
)
from ashare_crawler.models.symbol import Symbol
from ashare_crawler.providers.base import (
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
)

_TX_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
}

_TX_PERIOD_MAP = {
    KlinePeriod.DAILY: "day",
    KlinePeriod.WEEKLY: "week",
    KlinePeriod.MONTHLY: "month",
}

_TX_LINE_RE = re.compile(r'v_(\w+)="(.*?)";')


def _opt_float(val: str) -> float | None:
    if not val:
        return None
    try:
        return float(val)
    except ValueError:
        return None


class TencentProvider(BaseProvider):
    """Tencent Finance adapter for batch realtime quotes and K-line fallback."""

    name = "tencent"
    capabilities = ProviderCapabilities(
        kline=True,
        realtime=True,
    )

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        if not symbols:
            return []
        parsed = [Symbol.from_any(s) for s in symbols]
        quotes: list[RealtimeQuote] = []

        for i in range(0, len(parsed), 60):
            batch = parsed[i : i + 60]
            q_param = ",".join(s.to_tencent() for s in batch)
            await self.limiter.acquire()
            resp = await self.client.get(
                f"https://qt.gtimg.cn/q={q_param}",
                headers=_TX_HEADERS,
            )
            if resp.status_code == 429:
                raise RateLimitError("Tencent rate limited (429)")
            resp.raise_for_status()

            text = resp.content.decode("gbk", errors="replace")
            for match in _TX_LINE_RE.finditer(text):
                raw_sym, payload = match.groups()
                fields = payload.split("~")
                if len(fields) < 46:
                    continue
                sym = Symbol.from_any(raw_sym)
                price = _opt_float(fields[3])
                if price is None:
                    continue
                try:
                    q_time = datetime.strptime(fields[30], "%Y%m%d%H%M%S")
                except ValueError:
                    q_time = datetime.now()

                quotes.append(
                    RealtimeQuote(
                        symbol=sym.standard,
                        name=fields[1].strip(),
                        price=price,
                        prev_close=_opt_float(fields[4]),
                        open=_opt_float(fields[5]),
                        volume=_opt_float(fields[6]) or 0.0,
                        pct_change=_opt_float(fields[32]),
                        high=_opt_float(fields[33]),
                        low=_opt_float(fields[34]),
                        amount=(_opt_float(fields[37]) or 0.0) * 10000.0,
                        turnover_rate=_opt_float(fields[38]),
                        pe_ttm=_opt_float(fields[39]),
                        total_mv=(_opt_float(fields[45]) or 0.0) * 1e8 if fields[45] else None,
                        pb=_opt_float(fields[46]) if len(fields) > 46 else None,
                        quote_time=q_time,
                        source=self.name,
                    )
                )
        return quotes

    async def fetch_kline(
        self,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        sym = Symbol.from_any(symbol)
        tx_sym = sym.to_tencent()
        tx_period = _TX_PERIOD_MAP[period]
        fq_flag = "" if adjust == AdjustType.NONE else adjust.value

        await self.limiter.acquire()
        url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
        params: dict[str, Any] = {
            "param": f"{tx_sym},{tx_period},{start_date.isoformat()},{end_date.isoformat()},640,{fq_flag}"
        }
        resp = await self.client.get(url, params=params, headers=_TX_HEADERS)
        if resp.status_code == 429:
            raise RateLimitError("Tencent kline rate limited")
        resp.raise_for_status()
        payload = resp.json()

        stock_data = (payload.get("data") or {}).get(tx_sym)
        if not isinstance(stock_data, dict):
            raise ProviderError(f"Tencent returned no data for {sym.standard}")

        key_candidates = [f"{fq_flag}{tx_period}", tx_period]
        raw_rows: list[Any] = []
        for k in key_candidates:
            if k in stock_data and isinstance(stock_data[k], list):
                raw_rows = stock_data[k]
                break

        bars: list[KlineBar] = []
        for row in raw_rows:
            if not isinstance(row, list) or len(row) < 6:
                continue
            dt = date.fromisoformat(str(row[0])[:10])
            if dt < start_date or dt > end_date:
                continue
            bars.append(
                KlineBar(
                    symbol=sym.standard,
                    period=period,
                    adjust=adjust,
                    trade_date=dt,
                    open=float(row[1]),
                    close=float(row[2]),
                    high=float(row[3]),
                    low=float(row[4]),
                    volume=float(row[5]),
                    source=self.name,
                )
            )
        return bars
