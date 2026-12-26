"""Base provider interface, exceptions, and token-bucket rate limiter."""

import asyncio
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol

import httpx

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
    IndexValuationDaily,
    MarketCapitalFlowDaily,
    MarketCapitalFlowIntraday,
    MarketMarginDaily,
)
from ashare_crawler.models.shortline import ShortlineSnapshot


class ProviderError(Exception):
    """Base error raised by a data provider."""


class RateLimitError(ProviderError):
    """Raised when a remote platform throttles requests."""


class UnsupportedProviderError(ProviderError):
    """Raised when a provider does not support the requested symbol or board code."""


class AuthRequiredError(ProviderError):
    """Raised when a platform requires valid cookies or authentication."""


@dataclass(frozen=True, slots=True)
class ProviderCapabilities:
    """Declares which data endpoints a provider supports."""

    stock_list: bool = False
    kline: bool = False
    realtime: bool = False
    adj_factor: bool = False
    boards: bool = False
    board_members: bool = False
    board_kline: bool = False
    intraday: bool = False
    auction: bool = False
    market_capital_flow: bool = False
    market_margin: bool = False
    index_valuation: bool = False
    shortline: bool = False


class TokenBucketRateLimiter:
    """Async token-bucket rate limiter to avoid triggering remote IP bans."""

    def __init__(self, rate_per_sec: float = 4.0, capacity: float | None = None) -> None:
        self.rate = max(rate_per_sec, 0.1)
        self.capacity = capacity if capacity is not None else max(self.rate, 1.0)
        self._tokens = self.capacity
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Wait until at least one token is available."""
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = now - self._last_refill
                self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
                self._last_refill = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait_seconds = (1.0 - self._tokens) / self.rate
            await asyncio.sleep(wait_seconds)


class AsyncHttpClient(Protocol):
    """Minimal async HTTP client protocol satisfied by httpx.AsyncClient and ProxyPoolClient."""

    async def get(
        self,
        url: str,
        *,
        params: Any = ...,
        headers: Any = ...,
        timeout: Any = ...,
    ) -> httpx.Response:
        """Send an async GET request to ``url`` and return the response.

        Raises:
            httpx.HTTPError: If the request fails before a response is received.
        """
        ...

    async def aclose(self) -> None:
        """Release the underlying connections and other resources held by the client."""
        ...


class BaseProvider:
    """Abstract base class for all stock data platform adapters."""

    name: str = "base"
    capabilities: ProviderCapabilities = ProviderCapabilities()
    supports_historical_auction: bool = False

    def __init__(
        self,
        client: AsyncHttpClient,
        rate_per_sec: float = 4.0,
    ) -> None:
        self.client = client
        self.limiter = TokenBucketRateLimiter(rate_per_sec=rate_per_sec)

    def reload_cookie(self) -> bool:
        """Check for an updated cookie source (e.g. file hot-reload). No-op by default."""
        return False

    def get_cookie_status(self) -> dict[str, Any] | None:
        """Return non-sensitive cookie metadata for cookie-based providers, else None."""
        return None

    async def fetch_stock_list(self) -> list[StockInfo]:
        raise NotImplementedError(f"{self.name} does not support fetch_stock_list")

    async def fetch_kline(
        self,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        raise NotImplementedError(f"{self.name} does not support fetch_kline")

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        raise NotImplementedError(f"{self.name} does not support fetch_realtime")

    async def fetch_adj_factor(self, symbol: str) -> list[AdjFactor]:
        raise NotImplementedError(f"{self.name} does not support fetch_adj_factor")

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        raise NotImplementedError(f"{self.name} does not support fetch_boards")

    async def fetch_board_members(self, board_code: str, board_type: BoardType) -> list[BoardMember]:
        raise NotImplementedError(f"{self.name} does not support fetch_board_members")

    async def fetch_board_kline(
        self,
        board_code: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        raise NotImplementedError(f"{self.name} does not support fetch_board_kline")

    async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
        raise NotImplementedError(f"{self.name} does not support fetch_intraday")

    async def fetch_auction(
        self,
        symbol: str,
        trade_date: date | None = None,
    ) -> list[AuctionTick]:
        """Fetch pre-market call-auction ticks (09:15:00-09:29:59) for a stock.

        Args:
            symbol: Stock symbol in any format accepted by ``Symbol.from_any``.
            trade_date: Trade date to request. ``None`` means the implementation's
                default, which is the current date in the exchange's timezone.

        Returns:
            Auction ticks for the requested trade date; empty when the source has
            no matching ticks.

        Raises:
            NotImplementedError: The provider does not support auction data.
        """
        raise NotImplementedError(f"{self.name} does not support fetch_auction")

    async def fetch_market_capital_flow(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 120,
    ) -> list[MarketCapitalFlowDaily]:
        """Fetch daily broad-market main & tiered capital flow records.

        Raises:
            NotImplementedError: The provider does not support market capital flow data.
        """
        raise NotImplementedError(f"{self.name} does not support fetch_market_capital_flow")

    async def fetch_market_capital_flow_intraday(self) -> list[MarketCapitalFlowIntraday]:
        """Fetch current trading-day 1-minute cumulative market capital flow records.

        Raises:
            NotImplementedError: The provider does not support intraday market capital flow data.
        """
        raise NotImplementedError(
            f"{self.name} does not support fetch_market_capital_flow_intraday"
        )

    async def fetch_market_margin(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 250,
    ) -> list[MarketMarginDaily]:
        """Fetch daily SH+SZ margin trading & securities lending summary records.

        Raises:
            NotImplementedError: The provider does not support margin trading data.
        """
        raise NotImplementedError(f"{self.name} does not support fetch_market_margin")

    async def fetch_index_valuation(
        self,
        symbol: str,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[IndexValuationDaily]:
        """Fetch daily PE-TTM, PB, dividend yield, and ROE records for a market index.

        Raises:
            NotImplementedError: The provider does not support index valuation data.
        """
        raise NotImplementedError(f"{self.name} does not support fetch_index_valuation")

    async def fetch_shortline_snapshot(
        self,
        *,
        include_touched: bool = True,
        theme_count: int = 30,
    ) -> ShortlineSnapshot:
        """Fetch daily shortline sentiment, limit-up ladder, and theme strength snapshot.

        Raises:
            NotImplementedError: The provider does not support shortline sentiment data.
        """
        raise NotImplementedError(f"{self.name} does not support fetch_shortline_snapshot")


def resample_daily_bars(bars: list[KlineBar], period: KlinePeriod) -> list[KlineBar]:
    """Aggregate daily bars into weekly or monthly bars when a source only serves daily."""
    if period == KlinePeriod.DAILY or not bars:
        return bars

    buckets: dict[tuple[int, int], list[KlineBar]] = {}
    for bar in sorted(bars, key=lambda b: b.trade_date):
        if period == KlinePeriod.WEEKLY:
            iso = bar.trade_date.isocalendar()
            key = (iso.year, iso.week)
        else:
            key = (bar.trade_date.year, bar.trade_date.month)
        buckets.setdefault(key, []).append(bar)

    result: list[KlineBar] = []
    prev_close: float | None = None
    for _, group in sorted(buckets.items()):
        first, last = group[0], group[-1]
        high_val = max(b.high for b in group)
        low_val = min(b.low for b in group)
        pct_change = round((last.close - prev_close) / prev_close * 100, 2) if prev_close else None
        change_amt = round(last.close - prev_close, 4) if prev_close else None
        result.append(
            KlineBar(
                symbol=last.symbol,
                period=period,
                adjust=last.adjust,
                trade_date=last.trade_date,
                open=first.open,
                high=high_val,
                low=low_val,
                close=last.close,
                volume=sum(b.volume for b in group),
                amount=sum(b.amount for b in group),
                pct_change=pct_change,
                change_amount=change_amt,
                source=last.source,
            )
        )
        prev_close = last.close
    return result
