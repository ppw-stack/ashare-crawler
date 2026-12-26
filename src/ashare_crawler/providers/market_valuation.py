"""Public index valuation provider (Danjuan / CSIndex, cookie-free)."""

from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx
from loguru import logger

from ashare_crawler.models.market_overview import IndexValuationDaily
from ashare_crawler.models.symbol import Symbol, is_index_symbol
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    UnsupportedProviderError,
)

_DJ_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://danjuanfunds.com/",
}

_CSI_HEADERS = {
    "User-Agent": _DJ_HEADERS["User-Agent"],
    "Referer": "https://www.csindex.com.cn/",
}

_MARKET_TZ = timezone(timedelta(hours=8))

# Expected upstream failures: transport/HTTP errors, provider-level errors (rate limit, unsupported),
# and malformed payloads (JSON decode / parse errors). Programming errors are not caught.
_FETCH_ERRORS: tuple[type[Exception], ...] = (httpx.HTTPError, ProviderError, ValueError)


def _safe_float(val: Any) -> float | None:
    if val is None or val == "" or val == "-":
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def _data_dict(payload: dict[str, Any]) -> dict[str, Any]:
    """Return the nested ``data`` mapping of an upstream payload, or an empty dict if it is not a mapping."""
    data = payload.get("data")
    return data if isinstance(data, dict) else {}


def _parse_ts_date(raw: Any) -> date | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        ts_sec = raw / 1000.0 if raw > 1e11 else float(raw)
        return datetime.fromtimestamp(ts_sec, tz=_MARKET_TZ).date()
    text = str(raw).strip()
    if not text:
        return None
    if text.isdigit():
        num = int(text)
        if len(text) == 8:
            try:
                return datetime.strptime(text, "%Y%m%d").date()
            except ValueError:
                return None
        ts_sec = num / 1000.0 if num > 1e11 else float(num)
        return datetime.fromtimestamp(ts_sec, tz=_MARKET_TZ).date()
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


class MarketValuationProvider(BaseProvider):
    """Fetches daily PE-TTM, PB, dividend yield, and ROE for A-share market indices."""

    name = "market_valuation"
    capabilities = ProviderCapabilities(
        index_valuation=True,
    )

    def __init__(self, client: AsyncHttpClient, rate_per_sec: float = 2.0) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)

    async def _get_json(self, url: str, headers: dict[str, str], params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Send a rate-limited GET request and return its JSON object payload.

        Returns:
            The decoded JSON response body.

        Raises:
            RateLimitError: The upstream answers with HTTP 429.
            httpx.HTTPError: The request fails on transport or returns a non-2xx status.
            ProviderError: The response body is not a JSON object.
            ValueError: The response body is not valid JSON.
        """
        await self.limiter.acquire()
        resp = await self.client.get(url, params=params, headers=headers)
        if resp.status_code == 429:
            raise RateLimitError(f"Index valuation endpoint rate limited (429): {url}")
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            raise ProviderError(f"Unexpected non-dict JSON from {url}")
        return payload

    async def _fetch_danjuan_history(
        self,
        sym: Symbol,
        start_date: date | None,
        end_date: date | None,
    ) -> list[IndexValuationDaily]:
        dj_code = sym.to_xueqiu()  # e.g. SH000300, SZ399006, BJ899050
        pe_map: dict[date, float] = {}
        pb_map: dict[date, float] = {}
        latest_div: tuple[date, float | None, float | None] | None = None

        try:
            pe_payload = await self._get_json(
                f"https://danjuanfunds.com/djapi/index_eva/pe_history/{dj_code}",
                headers=_DJ_HEADERS,
                params={"day": "all"},
            )
            pe_rows = _data_dict(pe_payload).get("index_eva_pe_growths") or []
            for row in pe_rows:
                if not isinstance(row, dict):
                    continue
                dt = _parse_ts_date(row.get("ts") or row.get("date"))
                pe = _safe_float(row.get("pe"))
                if dt is not None and pe is not None and pe > 0:
                    pe_map[dt] = round(pe, 4)
        except _FETCH_ERRORS as exc:
            logger.debug("Danjuan pe_history unavailable for {}: {}", sym.standard, exc)

        try:
            pb_payload = await self._get_json(
                f"https://danjuanfunds.com/djapi/index_eva/pb_history/{dj_code}",
                headers=_DJ_HEADERS,
                params={"day": "all"},
            )
            pb_rows = _data_dict(pb_payload).get("index_eva_pb_growths") or []
            for row in pb_rows:
                if not isinstance(row, dict):
                    continue
                dt = _parse_ts_date(row.get("ts") or row.get("date"))
                pb = _safe_float(row.get("pb"))
                if dt is not None and pb is not None and pb > 0:
                    pb_map[dt] = round(pb, 4)
        except _FETCH_ERRORS as exc:
            logger.debug("Danjuan pb_history unavailable for {}: {}", sym.standard, exc)

        # Fetch latest summary table for dividend yield (yeild) and ROE
        try:
            eva_payload = await self._get_json(
                "https://danjuanfunds.com/djapi/index_eva/dj",
                headers=_DJ_HEADERS,
            )
            eva_items = _data_dict(eva_payload).get("items") or []
            for item in eva_items:
                if not isinstance(item, dict):
                    continue
                # Danjuan identifies indices by the exchange-prefixed code (e.g. SH000300); the bare
                # code is accepted too so a format change cannot silently drop dividend yield / ROE.
                raw_index_code = str(item.get("index_code") or "").strip().upper()
                if raw_index_code not in (dj_code, sym.code.upper()):
                    continue
                snap_dt = _parse_ts_date(item.get("ts") or item.get("date")) or datetime.now(tz=_MARKET_TZ).date()
                pe = _safe_float(item.get("pe"))
                pb = _safe_float(item.get("pb"))
                raw_div = _safe_float(item.get("yeild") if "yeild" in item else item.get("yield"))
                raw_roe = _safe_float(item.get("roe"))
                # Danjuan's summary table returns `yeild` and `roe` as decimal fractions
                # (e.g. SH000300: yeild=0.0283, roe=0.1038), so they are always converted to
                # percent. No "<= 1.0 means fraction" heuristic: it would misread a value that is
                # already in percent as a fraction and inflate it 100x.
                div_pct = round(raw_div * 100.0, 2) if raw_div is not None else None
                roe_pct = round(raw_roe * 100.0, 2) if raw_roe is not None else None
                if pe is not None and pe > 0:
                    pe_map.setdefault(snap_dt, round(pe, 4))
                if pb is not None and pb > 0:
                    pb_map.setdefault(snap_dt, round(pb, 4))
                latest_div = (snap_dt, div_pct, roe_pct)
                break
        except _FETCH_ERRORS as exc:
            logger.debug("Danjuan summary unavailable for {}: {}", sym.standard, exc)

        all_dates = sorted(set(pe_map.keys()) | set(pb_map.keys()))
        if start_date is not None:
            all_dates = [d for d in all_dates if d >= start_date]
        if end_date is not None:
            all_dates = [d for d in all_dates if d <= end_date]

        results: list[IndexValuationDaily] = []
        for dt in all_dates:
            div_pct = None
            roe_pct = None
            if latest_div is not None and dt == latest_div[0]:
                div_pct = latest_div[1]
                roe_pct = latest_div[2]
            results.append(
                IndexValuationDaily(
                    symbol=sym.standard,
                    trade_date=dt,
                    pe_ttm=pe_map.get(dt),
                    pb=pb_map.get(dt),
                    dividend_yield=div_pct,
                    roe=roe_pct,
                    source="danjuan",
                )
            )
        return results

    async def _fetch_csindex_history(
        self,
        sym: Symbol,
        start_date: date | None,
        end_date: date | None,
    ) -> list[IndexValuationDaily]:
        if sym.market.value not in ("SH", "BJ"):
            return []
        end_dt = end_date or datetime.now(tz=_MARKET_TZ).date()
        start_dt = start_date or (end_dt - timedelta(days=365 * 5))
        url = "https://www.csindex.com.cn/csindex-home/perf/index-perf"
        params = {
            "indexCode": sym.code,
            "startDate": start_dt.strftime("%Y%m%d"),
            "endDate": end_dt.strftime("%Y%m%d"),
        }
        payload = await self._get_json(url, headers=_CSI_HEADERS, params=params)
        rows = payload.get("data") or []
        if not isinstance(rows, list):
            return []

        results: list[IndexValuationDaily] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            dt = _parse_ts_date(row.get("tradeDate"))
            if dt is None:
                continue
            pe = _safe_float(row.get("peg") or row.get("pe2") or row.get("pe1"))
            pb = _safe_float(row.get("pb"))
            div_y = _safe_float(row.get("dp2") or row.get("dp1"))
            if pe is None and pb is None:
                continue
            results.append(
                IndexValuationDaily(
                    symbol=sym.standard,
                    trade_date=dt,
                    pe_ttm=round(pe, 4) if pe is not None and pe > 0 else None,
                    pb=round(pb, 4) if pb is not None and pb > 0 else None,
                    dividend_yield=round(div_y, 2) if div_y is not None else None,
                    roe=None,
                    source="csindex",
                )
            )
        results.sort(key=lambda r: r.trade_date)
        return results

    async def fetch_index_valuation(
        self,
        symbol: str,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[IndexValuationDaily]:
        """Fetch multi-year daily valuation metrics for a market index.

        Returns:
            Valuation records sorted by trade date; empty when every source is unavailable.

        Raises:
            UnsupportedProviderError: ``symbol`` is not a market index symbol.
        """
        if not is_index_symbol(symbol):
            raise UnsupportedProviderError(f"Index valuation only supports market indices, got: {symbol}")
        sym = Symbol.from_any(symbol)
        items = await self._fetch_danjuan_history(sym, start_date=start_date, end_date=end_date)
        if items:
            return items
        try:
            csi_items = await self._fetch_csindex_history(sym, start_date=start_date, end_date=end_date)
            if csi_items:
                return csi_items
        except _FETCH_ERRORS as exc:
            logger.debug("CSIndex fallback unavailable for {}: {}", sym.standard, exc)
        return []
