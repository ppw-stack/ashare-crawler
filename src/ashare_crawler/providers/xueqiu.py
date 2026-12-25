"""Xueqiu (雪球) supplementary data provider (requires cookie)."""

from datetime import datetime
from typing import Any

from ashare_crawler.models.market import RealtimeQuote
from ashare_crawler.models.symbol import Symbol
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    RateLimitError,
)
from ashare_crawler.providers.cookie_store import CookieStore, extract_cookie_keys, mask_cookie


class XueqiuProvider(BaseProvider):
    """Supplementary provider for Xueqiu popularity ranks and quotes."""

    name = "xueqiu"
    capabilities = ProviderCapabilities(
        realtime=True,
    )

    def __init__(
        self,
        client: AsyncHttpClient,
        cookie: str | None = None,
        cookie_store: CookieStore | None = None,
        rate_per_sec: float = 2.0,
    ) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._cookie_store = cookie_store
        self._cookie = cookie

    @property
    def cookie(self) -> str | None:
        """Return the active cookie, hot-reloading it from disk first when a store is attached."""
        if self._cookie_store is not None:
            return self._cookie_store.get_cookie()
        return self._cookie

    @cookie.setter
    def cookie(self, value: str | None) -> None:
        """Set the runtime-only cookie (never written to disk); an empty value clears it."""
        if self._cookie_store is not None:
            if value and value.strip():
                self._cookie_store.set_cookie(value, persist=False)
            else:
                self._cookie_store.clear_cookie(remove_file=False)
        else:
            self._cookie = value

    def reload_cookie(self) -> bool:
        """Reload the cookie from disk if the file changed; return True when it was applied."""
        if self._cookie_store is not None:
            return self._cookie_store.reload_if_changed()
        return False

    def get_cookie_status(self) -> dict[str, Any]:
        """Return non-sensitive metadata (source, length, masked value) for the active cookie."""
        if self._cookie_store is not None:
            return self._cookie_store.get_status()
        raw = self._cookie
        return {
            "provider": self.name,
            "configured": bool(raw),
            "source": "runtime" if raw else "none",
            "length": len(raw) if raw else 0,
            "keys": extract_cookie_keys(raw),
            "masked": mask_cookie(raw),
            "updated_at": None,
            "file_path": None,
            "file_exists": False,
        }

    def _headers(self) -> dict[str, str]:
        active_cookie = self.cookie
        if not active_cookie:
            raise AuthRequiredError("ASHARE_XUEQIU_COOKIE is not configured")
        return {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Referer": "https://xueqiu.com/",
            "Cookie": active_cookie,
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
