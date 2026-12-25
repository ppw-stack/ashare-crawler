"""Eastmoney (东方财富) data provider."""

import asyncio
import random
from collections.abc import Awaitable
from datetime import date, datetime, timedelta, timezone
from typing import Any

import httpx
from loguru import logger

from ashare_crawler.models.market import (
    AdjFactor,
    AdjustType,
    AuctionTick,
    BoardMember,
    BoardType,
    ConceptBoard,
    IntradayBar,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
    StockInfo,
)
from ashare_crawler.models.market_overview import (
    MarketCapitalFlowDaily,
    MarketCapitalFlowIntraday,
    MarketMarginDaily,
)
from ashare_crawler.models.symbol import (
    Symbol,
    is_board_code,
    is_index_symbol,
    normalize_board_code,
)
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    TokenBucketRateLimiter,
    UnsupportedProviderError,
)

_EM_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
}

_PERIOD_MAP = {
    KlinePeriod.DAILY: "101",
    KlinePeriod.WEEKLY: "102",
    KlinePeriod.MONTHLY: "103",
}

_ADJUST_MAP = {
    AdjustType.NONE: "0",
    AdjustType.QFQ: "1",
    AdjustType.HFQ: "2",
}

# Upper bound for ``fetch_market_margin(limit=...)`` trading days; larger values only add
# meaningless pages (the upstream returns at most 200 rows per page).
MARKET_MARGIN_MAX_LIMIT = 5000

# Upstream failures expected from one SH/SZ capital-flow leg. Anything else is a programming
# error and propagates unwrapped.
_MARKET_FLOW_ERRORS = (httpx.HTTPError, ProviderError, ValueError, asyncio.TimeoutError)


def _safe_float(val: Any, default: float | None = None) -> float | None:
    if val is None or val == "-" or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _is_delisted_item(item: dict[str, Any]) -> bool:
    """Return True if an Eastmoney clist/ulist row represents a delisted security."""
    # f292: market trading status (7 = delisted)
    if str(item.get("f292", "")).strip() == "7":
        return True
    # f148: security attribute bitmask (bit 1 / value 2 = delisted)
    raw_flag = item.get("f148")
    if isinstance(raw_flag, int) and (raw_flag & 2) != 0:
        return True
    if isinstance(raw_flag, str) and raw_flag.strip().isdigit() and (int(raw_flag.strip()) & 2) != 0:
        return True
    return False


class EastmoneyProvider(BaseProvider):
    """Primary stock data provider backed by Eastmoney public HTTP endpoints."""

    name = "eastmoney"
    capabilities = ProviderCapabilities(
        stock_list=True,
        kline=True,
        realtime=True,
        adj_factor=True,
        boards=True,
        board_members=True,
        board_kline=True,
        intraday=True,
        auction=True,
        market_capital_flow=True,
        market_margin=True,
    )

    def __init__(
        self,
        client: AsyncHttpClient,
        rate_per_sec: float = 4.0,
        auction_rate_per_sec: float = 1.5,
        auction_jitter_sec: float = 0.0,
        auction_client: AsyncHttpClient | None = None,
    ) -> None:
        """Initialize the Eastmoney provider with a dedicated call-auction limiter.

        Args:
            client: Async HTTP client used for general requests.
            rate_per_sec: Request rate (requests per second) for general endpoints. Defaults to 4.0.
            auction_rate_per_sec: Request rate (requests per second) dedicated to the
                call-auction endpoint. Must be positive. Defaults to 1.5.
            auction_jitter_sec: Upper bound (seconds) of the random delay waited before each
                call-auction request; negative values are clamped to 0. Defaults to 0.0.
            auction_client: Optional dedicated HTTP client (for example a proxy pool) used
                exclusively by ``fetch_auction``; falls back to ``client`` when omitted.

        Raises:
            ValueError: If ``auction_rate_per_sec`` is not positive.
        """
        if auction_rate_per_sec <= 0:
            raise ValueError(f"auction_rate_per_sec must be positive, got {auction_rate_per_sec!r}")
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._auction_limiter = TokenBucketRateLimiter(
            rate_per_sec=auction_rate_per_sec,
            capacity=1.0,
        )
        self._auction_jitter_sec = max(0.0, auction_jitter_sec)
        self._auction_client = auction_client

    async def _get_json(
        self,
        url: str,
        params: dict[str, Any],
        *,
        limiter: TokenBucketRateLimiter | None = None,
        client: AsyncHttpClient | None = None,
    ) -> dict[str, Any]:
        """Send a GET request and return its JSON object response.

        Args:
            url: Request URL.
            params: Query parameters.
            limiter: Optional rate limiter to acquire before the request. When omitted,
                the provider's general limiter is used.
            client: Optional HTTP client override for this request. Defaults to ``self.client``.

        Raises:
            RateLimitError: The server responded with HTTP 429.
            httpx.HTTPError: The request failed or the server returned another non-2xx
                status (via ``raise_for_status``).
            ProviderError: The response body is not a JSON object.
        """
        await (limiter or self.limiter).acquire()
        resp = await (client or self.client).get(url, params=params, headers=_EM_HEADERS)
        if resp.status_code == 429:
            raise RateLimitError("Eastmoney rate limited (429)")
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, dict):
            raise ProviderError("Unexpected non-dict JSON from Eastmoney")
        return data

    async def fetch_stock_list(self) -> list[StockInfo]:
        url = "https://82.push2.eastmoney.com/api/qt/clist/get"
        stocks: list[StockInfo] = []
        page = 1
        page_size = 100

        while True:
            params = {
                "pn": page,
                "pz": page_size,
                "po": 1,
                "np": 1,
                "ut": "bd1d9ddb04089700cf9c27f6f7426281",
                "fltt": 2,
                "invt": 2,
                "fid": "f12",
                "fs": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:81+s:2048",
                "fields": "f12,f13,f14,f100,f148,f292",
            }
            payload = await self._get_json(url, params)
            data = payload.get("data") or {}
            diff = data.get("diff") or []
            if not diff:
                break

            for item in diff:
                if _is_delisted_item(item):
                    continue
                code = str(item.get("f12", "")).strip()
                if len(code) != 6 or not code.isdigit():
                    continue
                name = str(item.get("f14", "")).strip()
                if not name or name == "-":
                    continue
                try:
                    sym = Symbol.from_any(code)
                except ValueError:
                    continue
                stocks.append(
                    StockInfo(
                        symbol=sym.standard,
                        code=sym.code,
                        name=name,
                        market=sym.market.value,
                        industry=(str(item["f100"]).strip() if item.get("f100") not in (None, "-") else None),
                        source=self.name,
                    )
                )

            total = int(data.get("total") or 0)
            if (total > 0 and page * page_size >= total) or len(diff) == 0:
                break
            page += 1

        if not stocks:
            raise ProviderError("Eastmoney returned empty stock list")
        return stocks

    async def _fetch_kline_by_secid(
        self,
        secid: str,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        params = {
            "secid": secid,
            "ut": "fa5fd1943c7b386f172d6893dbfba10b",
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            "klt": _PERIOD_MAP[period],
            "fqt": _ADJUST_MAP[adjust],
            "beg": start_date.strftime("%Y%m%d"),
            "end": end_date.strftime("%Y%m%d"),
        }
        payload = await self._get_json(url, params)
        data = payload.get("data") or {}
        klines = data.get("klines") or []

        bars: list[KlineBar] = []
        for row in klines:
            parts = row.split(",")
            if len(parts) < 11:
                continue
            bars.append(
                KlineBar(
                    symbol=symbol,
                    period=period,
                    adjust=adjust,
                    trade_date=date.fromisoformat(parts[0]),
                    open=float(parts[1]),
                    close=float(parts[2]),
                    high=float(parts[3]),
                    low=float(parts[4]),
                    volume=float(parts[5]),
                    amount=float(parts[6]),
                    amplitude=_safe_float(parts[7]),
                    pct_change=_safe_float(parts[8]),
                    change_amount=_safe_float(parts[9]),
                    turnover_rate=_safe_float(parts[10]),
                    source=self.name,
                )
            )
        return bars

    async def fetch_kline(
        self,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        """Fetch K-line bars for a stock symbol, market index, or board code."""
        if is_board_code(symbol):
            return await self.fetch_board_kline(symbol, period, start_date, end_date)
        sym = Symbol.from_any(symbol)
        eff_adjust = AdjustType.NONE if is_index_symbol(sym.standard) else adjust
        return await self._fetch_kline_by_secid(
            secid=sym.to_eastmoney(),
            symbol=sym.standard,
            period=period,
            start_date=start_date,
            end_date=end_date,
            adjust=eff_adjust,
        )

    async def fetch_board_kline(
        self,
        board_code: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        """Fetch unadjusted K-line bars for an Eastmoney industry or concept board.

        Raises:
            UnsupportedProviderError: If ``board_code`` is not an Eastmoney ``BK*`` board code.
        """
        code = normalize_board_code(board_code)
        if not code.startswith("BK"):
            raise UnsupportedProviderError(f"Eastmoney does not support board code: {board_code}")
        return await self._fetch_kline_by_secid(
            secid=f"90.{code}",
            symbol=code,
            period=period,
            start_date=start_date,
            end_date=end_date,
            adjust=AdjustType.NONE,
        )

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        if not symbols:
            return []
        parsed = [Symbol.from_any(s) for s in symbols]
        url = "https://push2.eastmoney.com/api/qt/ulist.np/get"
        quotes: list[RealtimeQuote] = []
        now = datetime.now()

        # Batch 50 secids per request
        for i in range(0, len(parsed), 50):
            batch = parsed[i : i + 50]
            params = {
                "fltt": 2,
                "invt": 2,
                "fields": "f2,f3,f5,f6,f8,f9,f12,f13,f14,f15,f16,f17,f18,f20,f23",
                "secids": ",".join(s.to_eastmoney() for s in batch),
            }
            payload = await self._get_json(url, params)
            diff = (payload.get("data") or {}).get("diff") or []
            for item in diff:
                code = str(item.get("f12", "")).strip()
                price = _safe_float(item.get("f2"))
                if not code or price is None:
                    continue
                market_flag = item.get("f13")
                raw_sym = f"{market_flag}.{code}" if market_flag in (0, 1, "0", "1") else code
                sym = Symbol.from_any(raw_sym)
                quotes.append(
                    RealtimeQuote(
                        symbol=sym.standard,
                        name=str(item.get("f14", "")).strip(),
                        price=price,
                        pct_change=_safe_float(item.get("f3")),
                        volume=_safe_float(item.get("f5"), 0.0) or 0.0,
                        amount=_safe_float(item.get("f6"), 0.0) or 0.0,
                        turnover_rate=_safe_float(item.get("f8")),
                        pe_ttm=_safe_float(item.get("f9")),
                        high=_safe_float(item.get("f15")),
                        low=_safe_float(item.get("f16")),
                        open=_safe_float(item.get("f17")),
                        prev_close=_safe_float(item.get("f18")),
                        total_mv=_safe_float(item.get("f20")),
                        pb=_safe_float(item.get("f23")),
                        quote_time=now,
                        source=self.name,
                    )
                )
        return quotes

    async def fetch_adj_factor(self, symbol: str) -> list[AdjFactor]:
        """Derive adjustment factor series from unadjusted vs qfq/hfq daily closes."""
        end_dt = date.today()
        start_dt = date(1990, 1, 1)
        raw_bars = await self.fetch_kline(symbol, KlinePeriod.DAILY, start_dt, end_dt, AdjustType.NONE)
        qfq_bars = await self.fetch_kline(symbol, KlinePeriod.DAILY, start_dt, end_dt, AdjustType.QFQ)
        hfq_bars = await self.fetch_kline(symbol, KlinePeriod.DAILY, start_dt, end_dt, AdjustType.HFQ)

        qfq_map = {b.trade_date: b.close for b in qfq_bars}
        hfq_map = {b.trade_date: b.close for b in hfq_bars}
        sym = Symbol.from_any(symbol)

        factors: list[AdjFactor] = []
        prev_pair: tuple[float, float] | None = None
        for bar in raw_bars:
            if bar.close <= 0:
                continue
            q_close = qfq_map.get(bar.trade_date)
            h_close = hfq_map.get(bar.trade_date)
            q_factor = round(q_close / bar.close, 6) if q_close is not None else 1.0
            h_factor = round(h_close / bar.close, 6) if h_close is not None else 1.0
            pair = (q_factor, h_factor)
            if prev_pair is None or abs(pair[0] - prev_pair[0]) > 1e-4 or abs(pair[1] - prev_pair[1]) > 1e-4:
                factors.append(
                    AdjFactor(
                        symbol=sym.standard,
                        ex_date=bar.trade_date,
                        qfq_factor=q_factor,
                        hfq_factor=h_factor,
                        source=self.name,
                    )
                )
                prev_pair = pair
        return factors

    async def _fetch_boards_by_type(self, btype: BoardType) -> list[ConceptBoard]:
        url = "https://push2.eastmoney.com/api/qt/clist/get"
        fs = "m:90+t:2+f:!50" if btype == BoardType.INDUSTRY else "m:90+t:3+f:!50"
        page = 1
        page_size = 100
        boards: list[ConceptBoard] = []

        while True:
            params = {
                "pn": page,
                "pz": page_size,
                "po": 1,
                "np": 1,
                "ut": "bd1d9ddb04089700cf9c27f6f7426281",
                "fltt": 2,
                "invt": 2,
                "fid": "f3",
                "fs": fs,
                "fields": "f3,f8,f12,f14,f20,f104,f105,f128,f136",
            }
            payload = await self._get_json(url, params)
            data = payload.get("data") or {}
            diff = data.get("diff") or []
            if not diff:
                break

            for item in diff:
                code = str(item.get("f12", "")).strip()
                name = str(item.get("f14", "")).strip()
                if not code or not name:
                    continue
                up_raw = item.get("f104")
                down_raw = item.get("f105")
                up = int(up_raw) if up_raw not in (None, "-", "") else None
                down = int(down_raw) if down_raw not in (None, "-", "") else None
                stock_count = (up or 0) + (down or 0) if (up is not None or down is not None) else None
                boards.append(
                    ConceptBoard(
                        board_code=code,
                        board_name=name,
                        board_type=btype,
                        pct_change=_safe_float(item.get("f3")),
                        leading_stock=(
                            str(item["f128"]).strip() if item.get("f128") not in (None, "-", "") else None
                        ),
                        leading_pct_change=_safe_float(item.get("f136")),
                        stock_count=stock_count,
                        up_count=up,
                        down_count=down,
                        source=self.name,
                    )
                )

            total = int(data.get("total") or 0)
            if (total > 0 and page * page_size >= total) or len(diff) == 0:
                break
            page += 1
        return boards

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        target_types = [board_type] if board_type is not None else [BoardType.INDUSTRY, BoardType.CONCEPT]
        boards: list[ConceptBoard] = []
        for btype in target_types:
            boards.extend(await self._fetch_boards_by_type(btype))
        if not boards:
            raise ProviderError("Eastmoney returned empty board list")
        return boards

    async def fetch_board_members(self, board_code: str, board_type: BoardType) -> list[BoardMember]:
        """Fetch member stocks of an Eastmoney BK* board.

        Raises:
            ProviderError: If board_code does not start with ``BK``.
        """
        if not board_code.startswith("BK"):
            raise UnsupportedProviderError(f"Eastmoney only supports BK* board codes, got: {board_code}")
        url = "https://push2.eastmoney.com/api/qt/clist/get"
        page = 1
        page_size = 100
        members: list[BoardMember] = []
        seen: set[str] = set()

        while True:
            params = {
                "pn": page,
                "pz": page_size,
                "po": 1,
                "np": 1,
                "ut": "bd1d9ddb04089700cf9c27f6f7426281",
                "fltt": 2,
                "invt": 2,
                "fid": "f12",
                "fs": f"b:{board_code}+f:!50",
                "fields": "f12,f14",
            }
            payload = await self._get_json(url, params)
            data = payload.get("data") or {}
            diff = data.get("diff") or []
            if not diff:
                break

            for item in diff:
                code = str(item.get("f12", "")).strip()
                if len(code) != 6 or not code.isdigit():
                    continue
                try:
                    sym = Symbol.from_any(code).standard
                except ValueError:
                    continue
                if sym in seen:
                    continue
                seen.add(sym)
                members.append(
                    BoardMember(
                        board_code=board_code,
                        board_type=board_type,
                        symbol=sym,
                        stock_name=str(item.get("f14", "")).strip(),
                        source=self.name,
                    )
                )

            total = int(data.get("total") or 0)
            if (total > 0 and page * page_size >= total) or len(diff) == 0:
                break
            page += 1
        return members

    async def fetch_auction(
        self,
        symbol: str,
        trade_date: date | None = None,
    ) -> list[AuctionTick]:
        """Fetch same-day pre-market call-auction ticks (09:15:00 - 09:29:59) from Eastmoney.

        Args:
            symbol: Stock symbol in any format accepted by ``Symbol.from_any``.
            trade_date: Trade date to request. ``None`` uses the current date in
                Shanghai time (UTC+8).

        Returns:
            Parsed auction ticks; empty when the source returns no matching ticks.

        Raises:
            ProviderError: The request still fails after the transport retry, or the
                response is unusable (non-dict JSON, HTTP error, rate limited).
            ValueError: ``symbol`` cannot be parsed as a stock symbol.
        """
        sym = Symbol.from_any(symbol)
        url = "https://push2.eastmoney.com/api/qt/stock/details/get"
        params = {
            "secid": sym.to_eastmoney(),
            "fields1": "f1,f2,f3,f4",
            "fields2": "f51,f52,f53,f54,f55",
            "pos": "0",
            "iscr": "1",
        }
        payload: dict[str, Any] | None = None
        last_exc: Exception | None = None
        last_502: httpx.HTTPStatusError | None = None
        for attempt in range(2):
            try:
                if self._auction_jitter_sec > 0:
                    await asyncio.sleep(random.uniform(0.0, self._auction_jitter_sec))
                payload = await self._get_json(
                    url,
                    params,
                    limiter=self._auction_limiter,
                    client=self._auction_client,
                )
                break
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 502:
                    last_502 = exc
                    logger.debug(
                        "Auction request attempt {}/2 returned HTTP 502 for {}: url={}",
                        attempt + 1,
                        sym.standard,
                        url,
                    )
                    continue
                raise
            except (httpx.RemoteProtocolError, httpx.ReadTimeout, httpx.ConnectError) as exc:
                last_exc = exc
                logger.warning(
                    "Auction request attempt {}/2 failed for {}: url={} error={!r}",
                    attempt + 1,
                    sym.standard,
                    url,
                    exc,
                )
        if payload is None:
            if last_502 is not None and last_exc is None:
                logger.debug(
                    "Eastmoney auction unavailable for {} (HTTP 502 after retry); "
                    "not penalizing provider health",
                    sym.standard,
                )
                raise UnsupportedProviderError(
                    f"Eastmoney auction unavailable for {sym.standard} (HTTP 502)"
                ) from last_502
            logger.error("Auction request failed for {}: url={} error={!r}", sym.standard, url, last_exc)
            raise ProviderError(
                f"Eastmoney auction request failed for {sym.standard}: {last_exc}"
            ) from last_exc

        data = payload.get("data") or {}
        raw_details = data.get("details") or []
        prev_close = _safe_float(data.get("prePrice"))
        eff_date = trade_date or datetime.now(tz=timezone(timedelta(hours=8))).date()
        bs_map = {"1": "S", "2": "B", "4": "N"}

        ticks: list[AuctionTick] = []
        for entry in raw_details:
            if not isinstance(entry, str):
                continue
            parts = entry.split(",")
            if len(parts) < 5:
                continue
            trade_time = parts[0].strip()
            if not ("09:15:00" <= trade_time <= "09:29:59"):
                if trade_time >= "09:30:00":
                    break
                continue
            price = _safe_float(parts[1])
            volume_lots = _safe_float(parts[2], 0.0) or 0.0
            if price is None or price <= 0:
                continue
            try:
                deal_count = int(parts[3])
            except ValueError:
                deal_count = 0
            bs_flag = bs_map.get(parts[4].strip(), "N")
            amount = round(price * volume_lots * 100.0, 2)
            pct_change = (
                round((price - prev_close) / prev_close * 100.0, 2)
                if prev_close is not None and prev_close > 0
                else None
            )
            ticks.append(
                AuctionTick(
                    symbol=sym.standard,
                    trade_date=eff_date,
                    trade_time=trade_time,
                    price=price,
                    prev_close=prev_close,
                    volume=volume_lots,
                    amount=amount,
                    deal_count=deal_count,
                    bs_flag=bs_flag,
                    pct_change=pct_change,
                    source=self.name,
                )
            )
        return ticks

    async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
        """Fetch 1-minute intraday bars for a stock or market index from Eastmoney trends2.

        Raises:
            UnsupportedProviderError: ``symbol`` is a board code, which trends2 does not serve.
        """
        if is_board_code(symbol):
            raise UnsupportedProviderError(f"Eastmoney trends2 does not support board intraday: {symbol}")

        sym = Symbol.from_any(symbol)
        url = "https://push2his.eastmoney.com/api/qt/stock/trends2/get"
        params = {
            "secid": sym.to_eastmoney(),
            "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "ndays": "1",
            "iscr": "0",
        }
        payload = await self._get_json(url, params)
        data = payload.get("data") or {}
        trends = data.get("trends") or []
        if not isinstance(trends, list) or not trends:
            return []

        prev_close = _safe_float(data.get("preClose"))
        index_mode = is_index_symbol(sym.standard)
        bars_by_time: dict[str, IntradayBar] = {}
        price_sum = 0.0
        price_cnt = 0

        for entry in trends:
            if not isinstance(entry, str):
                continue
            parts = entry.split(",")
            if len(parts) < 8:
                continue
            dt_parts = parts[0].strip().split()
            if len(dt_parts) != 2:
                continue
            try:
                trade_dt = date.fromisoformat(dt_parts[0])
            except ValueError:
                continue
            trade_time = dt_parts[1][:5]
            if not ("09:30" <= trade_time <= "15:00"):
                continue
            price = _safe_float(parts[2])
            if price is None or price <= 0:
                continue
            vol_lots = _safe_float(parts[5], 0.0) or 0.0
            amount = _safe_float(parts[6], 0.0) or 0.0
            raw_avg = _safe_float(parts[7])
            price_sum += price
            price_cnt += 1
            if index_mode:
                avg_price = raw_avg if (raw_avg is not None and raw_avg > 0) else round(price_sum / price_cnt, 4)
            else:
                avg_price = raw_avg if (raw_avg is not None and raw_avg > 0) else price
            pct_change = (
                round((price - prev_close) / prev_close * 100.0, 2)
                if prev_close is not None and prev_close > 0
                else None
            )
            bars_by_time[trade_time] = IntradayBar(
                symbol=sym.standard,
                trade_date=trade_dt,
                trade_time=trade_time,
                price=price,
                avg_price=avg_price,
                prev_close=prev_close,
                volume=round(vol_lots * 100.0, 2),
                amount=round(amount, 2),
                pct_change=pct_change,
                source=self.name,
            )

        return [bars_by_time[t] for t in sorted(bars_by_time.keys())]

    async def _gather_market_flow_parts(
        self,
        what: str,
        sh_coro: Awaitable[Any],
        sz_coro: Awaitable[Any],
    ) -> tuple[Any, Any]:
        """Run the SH and SZ legs of a market capital-flow request and map failures to a domain error.

        Both legs always run to completion, so a slow leg is never left running detached
        after the other one fails. Per-request timeouts come from the shared HTTP client.

        Raises:
            ProviderError: Either leg fails with an expected upstream error (transport/HTTP
                failure, timeout, rate limit, invalid payload). The message names the failing
                market(s) and the first cause is chained.
        """
        results = await asyncio.gather(sh_coro, sz_coro, return_exceptions=True)
        errors: list[str] = []
        first_exc: Exception | None = None
        for market, res in zip(("SH", "SZ"), results, strict=True):
            if not isinstance(res, BaseException):
                continue
            if not isinstance(res, _MARKET_FLOW_ERRORS):
                raise res
            logger.warning("Eastmoney {} failed for {}: {!r}", what, market, res)
            errors.append(f"{market}: {res}")
            if first_exc is None:
                first_exc = res
        if errors:
            raise ProviderError(f"Eastmoney {what} failed ({'; '.join(errors)})") from first_exc
        return results[0], results[1]

    async def _fetch_single_market_fflow_daily(
        self,
        secid: str,
        limit: int,
    ) -> dict[date, tuple[float, float, float, float, float, float | None]]:
        """Fetch one market's daily capital-flow klines.

        Raises:
            RateLimitError: The server responded with HTTP 429.
            ProviderError: The response body is not a JSON object.
            httpx.HTTPError: The request failed (including timeout) or returned a non-2xx status.
            ValueError: The response body is not valid JSON.
        """
        url = "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get"
        params = {
            "lmt": max(1, min(limit, 500)),
            "klt": "101",
            "secid": secid,
            "fields1": "f1,f2,f3,f7",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63",
        }
        payload = await self._get_json(url, params)
        klines = (payload.get("data") or {}).get("klines") or []
        out: dict[date, tuple[float, float, float, float, float, float | None]] = {}
        for row in klines:
            if not isinstance(row, str):
                continue
            parts = row.split(",")
            if len(parts) < 6:
                continue
            try:
                dt = date.fromisoformat(parts[0].strip()[:10])
            except ValueError:
                continue
            main_net = _safe_float(parts[1], 0.0) or 0.0
            small_net = _safe_float(parts[2], 0.0) or 0.0
            medium_net = _safe_float(parts[3], 0.0) or 0.0
            large_net = _safe_float(parts[4], 0.0) or 0.0
            super_large_net = _safe_float(parts[5], 0.0) or 0.0
            main_ratio = _safe_float(parts[6]) if len(parts) > 6 else None
            out[dt] = (main_net, super_large_net, large_net, medium_net, small_net, main_ratio)
        return out

    async def fetch_market_capital_flow(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 120,
    ) -> list[MarketCapitalFlowDaily]:
        """Fetch combined SH + SZ daily market capital flow from Eastmoney.

        Raises:
            ProviderError: The SH or SZ leg fails; the message names the failing market(s).
        """
        sh_map, sz_map = await self._gather_market_flow_parts(
            "daily market capital flow",
            self._fetch_single_market_fflow_daily("1.000001", limit),
            self._fetch_single_market_fflow_daily("0.399001", limit),
        )
        all_dates = sorted(set(sh_map.keys()) | set(sz_map.keys()))
        if start_date is not None:
            all_dates = [d for d in all_dates if d >= start_date]
        if end_date is not None:
            all_dates = [d for d in all_dates if d <= end_date]

        items: list[MarketCapitalFlowDaily] = []
        for dt in all_dates:
            sh = sh_map.get(dt)
            sz = sz_map.get(dt)
            main_net = (sh[0] if sh else 0.0) + (sz[0] if sz else 0.0)
            super_net = (sh[1] if sh else 0.0) + (sz[1] if sz else 0.0)
            large_net = (sh[2] if sh else 0.0) + (sz[2] if sz else 0.0)
            medium_net = (sh[3] if sh else 0.0) + (sz[3] if sz else 0.0)
            small_net = (sh[4] if sh else 0.0) + (sz[4] if sz else 0.0)
            ratios = [v[5] for v in (sh, sz) if v is not None and v[5] is not None]
            main_ratio = round(sum(ratios) / len(ratios), 2) if ratios else None
            items.append(
                MarketCapitalFlowDaily(
                    trade_date=dt,
                    main_net=round(main_net, 2),
                    super_large_net=round(super_net, 2),
                    large_net=round(large_net, 2),
                    medium_net=round(medium_net, 2),
                    small_net=round(small_net, 2),
                    main_ratio=main_ratio,
                    sh_main_net=round(sh[0], 2) if sh else None,
                    sz_main_net=round(sz[0], 2) if sz else None,
                    source=self.name,
                )
            )
        return items

    async def _fetch_single_market_fflow_intraday(
        self,
        secid: str,
    ) -> dict[tuple[date, str], tuple[float, float, float, float, float]]:
        """Fetch one market's 1-minute cumulative capital-flow klines.

        Raises:
            RateLimitError: The server responded with HTTP 429.
            ProviderError: The response body is not a JSON object.
            httpx.HTTPError: The request failed (including timeout) or returned a non-2xx status.
            ValueError: The response body is not valid JSON.
        """
        url = "https://push2.eastmoney.com/api/qt/stock/fflow/kline/get"
        params = {
            "lmt": "0",
            "klt": "1",
            "secid": secid,
            "fields1": "f1,f2,f3,f7",
            "fields2": "f51,f52,f53,f54,f55,f56",
        }
        payload = await self._get_json(url, params)
        klines = (payload.get("data") or {}).get("klines") or []
        out: dict[tuple[date, str], tuple[float, float, float, float, float]] = {}
        for row in klines:
            if not isinstance(row, str):
                continue
            parts = row.split(",")
            if len(parts) < 6:
                continue
            dt_parts = parts[0].strip().split()
            if len(dt_parts) != 2:
                continue
            try:
                dt = date.fromisoformat(dt_parts[0])
            except ValueError:
                continue
            t_str = dt_parts[1][:5]
            out[(dt, t_str)] = (
                _safe_float(parts[1], 0.0) or 0.0,
                _safe_float(parts[5], 0.0) or 0.0,
                _safe_float(parts[4], 0.0) or 0.0,
                _safe_float(parts[3], 0.0) or 0.0,
                _safe_float(parts[2], 0.0) or 0.0,
            )
        return out

    async def fetch_market_capital_flow_intraday(self) -> list[MarketCapitalFlowIntraday]:
        """Fetch current trading-day 1-minute cumulative SH + SZ market capital flows.

        Raises:
            ProviderError: The SH or SZ leg fails; the message names the failing market(s).
        """
        sh_map, sz_map = await self._gather_market_flow_parts(
            "intraday market capital flow",
            self._fetch_single_market_fflow_intraday("1.000001"),
            self._fetch_single_market_fflow_intraday("0.399001"),
        )
        all_keys = sorted(set(sh_map.keys()) | set(sz_map.keys()))
        items: list[MarketCapitalFlowIntraday] = []
        for dt, t_str in all_keys:
            sh = sh_map.get((dt, t_str))
            sz = sz_map.get((dt, t_str))
            items.append(
                MarketCapitalFlowIntraday(
                    trade_date=dt,
                    trade_time=t_str,
                    main_net=round((sh[0] if sh else 0.0) + (sz[0] if sz else 0.0), 2),
                    super_large_net=round((sh[1] if sh else 0.0) + (sz[1] if sz else 0.0), 2),
                    large_net=round((sh[2] if sh else 0.0) + (sz[2] if sz else 0.0), 2),
                    medium_net=round((sh[3] if sh else 0.0) + (sz[3] if sz else 0.0), 2),
                    small_net=round((sh[4] if sh else 0.0) + (sz[4] if sz else 0.0), 2),
                    source=self.name,
                )
            )
        return items

    async def fetch_market_margin(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 250,
    ) -> list[MarketMarginDaily]:
        """Fetch daily SH + SZ margin trading & securities lending summary from Eastmoney Datacenter.

        Raises:
            ValueError: ``limit`` is outside ``[1, MARKET_MARGIN_MAX_LIMIT]``.
            RateLimitError: The server responded with HTTP 429.
            ProviderError: The response body is not a JSON object.
            httpx.HTTPError: The request failed (including timeout) or returned a non-2xx status.
        """
        if not 1 <= limit <= MARKET_MARGIN_MAX_LIMIT:
            raise ValueError(f"limit must be between 1 and {MARKET_MARGIN_MAX_LIMIT}, got {limit}")
        url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
        page = 1
        page_size = min(max(limit, 50), 200)
        by_date: dict[date, MarketMarginDaily] = {}

        while len(by_date) < limit:
            params = {
                "reportName": "RPTA_RZRQ_LSHJ",
                "columns": "ALL",
                "source": "WEB",
                "pageNumber": page,
                "pageSize": page_size,
                "sortColumns": "DIM_DATE",
                "sortTypes": "-1",
            }
            payload = await self._get_json(url, params)
            result = payload.get("result") or {}
            rows = result.get("data") or []
            if not isinstance(rows, list) or not rows:
                break

            reached_start = False
            for row in rows:
                if not isinstance(row, dict):
                    continue
                raw_dt = str(row.get("DIM_DATE") or "").strip()
                if len(raw_dt) < 10:
                    continue
                try:
                    dt = date.fromisoformat(raw_dt[:10])
                except ValueError:
                    continue
                if end_date is not None and dt > end_date:
                    continue
                if start_date is not None and dt < start_date:
                    reached_start = True
                    continue

                rz_balance = _safe_float(row.get("RZYE"), 0.0) or 0.0
                rz_buy = _safe_float(row.get("RZMRE"), 0.0) or 0.0
                rz_repay = _safe_float(row.get("RZCHE"), 0.0) or 0.0
                rz_net_buy = _safe_float(row.get("RZJME"))
                if rz_net_buy is None:
                    rz_net_buy = rz_buy - rz_repay
                rq_balance = _safe_float(row.get("RQYE"), 0.0) or 0.0
                total_balance = _safe_float(row.get("RZRQYE"))
                if total_balance is None:
                    total_balance = rz_balance + rq_balance

                by_date[dt] = MarketMarginDaily(
                    trade_date=dt,
                    rz_balance=round(rz_balance, 2),
                    rz_buy=round(rz_buy, 2),
                    rz_repay=round(rz_repay, 2),
                    rz_net_buy=round(rz_net_buy, 2),
                    rq_balance=round(rq_balance, 2),
                    total_balance=round(total_balance, 2),
                    balance_delta=None,
                    source=self.name,
                )

            total_pages = int(result.get("pages") or 1)
            if reached_start or page >= total_pages or len(rows) < page_size:
                break
            page += 1

        ordered = [by_date[d] for d in sorted(by_date.keys())]
        for idx in range(1, len(ordered)):
            ordered[idx].balance_delta = round(
                ordered[idx].total_balance - ordered[idx - 1].total_balance, 2
            )
        if len(ordered) > limit:
            ordered = ordered[-limit:]
        return ordered
