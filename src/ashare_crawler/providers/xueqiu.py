"""Xueqiu (雪球) supplementary data provider (requires cookie)."""

from datetime import datetime
from typing import Any

import httpx

from ashare_crawler.models.market import HeatRank, RealtimeQuote
from ashare_crawler.models.symbol import Symbol
from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    RateLimitError,
)


class XueqiuProvider(BaseProvider):
    """Supplementary provider for Xueqiu popularity ranks and quotes."""

    name = "xueqiu"
    capabilities = ProviderCapabilities(
        realtime=True,
        heat_rank=True,
    )

    def __init__(
        self,
        client: httpx.AsyncClient,
        cookie: str | None = None,
        rate_per_sec: float = 2.0,
    ) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self.cookie = cookie

    def _headers(self) -> dict[str, str]:
        if not self.cookie:
            raise AuthRequiredError("ASHARE_XUEQIU_COOKIE is not configured")
        return {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Referer": "https://xueqiu.com/",
            "Cookie": self.cookie,
        }

    async def _get_json(self, url: str, params: dict[str, Any]) -> dict[str, Any]:
        headers = self._headers()
        await self.limiter.acquire()
        resp = await self.client.get(url, params=params, headers=headers)
        if resp.status_code in (401, 403, 400):
            raise AuthRequiredError(f"Xueqiu rejected cookie/auth ({resp.status_code})")
        if resp.status_code == 429:
            raise RateLimitError("Xueqiu rate limited (429)")
        resp.raise_for_status()
        return resp.json()

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        if not symbols:
            return []
        parsed = [Symbol.from_any(s) for s in symbols]
        payload = await self._get_json(
            "https://stock.xueqiu.com/v5/stock/batch/quote.json",
            {"symbol": ",".join(s.to_xueqiu() for s in parsed)},
        )
        items = (payload.get("data") or {}).get("items") or []
        quotes: list[RealtimeQuote] = []
        now = datetime.now()
        for item in items:
            q = item.get("quote") or {}
            raw_sym = q.get("symbol")
            current = q.get("current")
            if not raw_sym or current is None:
                continue
            sym = Symbol.from_any(str(raw_sym))
            quotes.append(
                RealtimeQuote(
                    symbol=sym.standard,
                    name=str(q.get("name") or ""),
                    price=float(current),
                    prev_close=q.get("last_close"),
                    open=q.get("open"),
                    high=q.get("high"),
                    low=q.get("low"),
                    volume=float(q.get("volume") or 0.0) / 100.0,
                    amount=float(q.get("amount") or 0.0),
                    pct_change=q.get("percent"),
                    turnover_rate=q.get("turnover_rate"),
                    pe_ttm=q.get("pe_ttm"),
                    pb=q.get("pb"),
                    total_mv=q.get("market_capital"),
                    quote_time=now,
                    source=self.name,
                )
            )
        return quotes

    async def fetch_heat_rank(self, limit: int = 30) -> list[HeatRank]:
        payload = await self._get_json(
            "https://stock.xueqiu.com/v5/stock/hot_stock/list.json",
            {"size": min(limit, 50), "type": 10},
        )
        items = (payload.get("data") or {}).get("items") or []
        ranks: list[HeatRank] = []
        for idx, item in enumerate(items[:limit], start=1):
            raw_code = str(item.get("code") or item.get("symbol") or "").strip()
            if not raw_code:
                continue
            try:
                sym = Symbol.from_any(raw_code)
            except ValueError:
                continue
            ranks.append(
                HeatRank(
                    rank=idx,
                    symbol=sym.standard,
                    name=str(item.get("name") or ""),
                    score=item.get("value"),
                    pct_change=item.get("percent"),
                    source=self.name,
                )
            )
        return ranks
