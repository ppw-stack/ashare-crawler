"""ELTDX (通达信 7709 协议) call-auction data provider.

Note:
    ``eltdx`` is distributed under the ELTDX Non-Commercial Learning and Data
    Research License and is intended strictly for personal learning and
    non-commercial research use.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from datetime import time as dt_time
from typing import Any

from loguru import logger

from ashare_crawler.models.market import AuctionTick
from ashare_crawler.models.symbol import Symbol, is_board_code
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    UnsupportedProviderError,
)

_SHANGHAI_TZ = timezone(timedelta(hours=8))
_LIVE_AUCTION_START = dt_time(9, 15, 0)
_LIVE_MARKET_END = dt_time(15, 5, 0)


def _positive_float(value: Any) -> float | None:
    """Return ``float(value)`` when finite and strictly positive, else ``None``."""
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _extract_point_price(point: Any) -> float | None:
    """Extract clean decimal price from an eltdx ``AuctionPoint`` or ``TradeTick``."""
    price_milli = getattr(point, "price_milli", None)
    if price_milli is not None:
        try:
            milli = int(price_milli)
            if milli > 0:
                return round(milli / 1000.0, 4)
        except (TypeError, ValueError):
            pass
    raw_price = _positive_float(getattr(point, "price", None))
    return round(raw_price, 4) if raw_price is not None else None


def _map_unmatched_bs_flag(point: Any) -> str:
    """Map eltdx auction unmatched direction to ``B`` / ``S`` / ``N``."""
    direction = getattr(point, "unmatched_direction_raw", None)
    if direction is None:
        direction = getattr(point, "unmatched_signed_raw", 0)
    try:
        val = int(direction or 0)
    except (TypeError, ValueError):
        return "N"
    if val > 0:
        return "B"
    if val < 0:
        return "S"
    return "N"


def _map_trade_side(side: Any) -> str:
    """Map eltdx ``TradeTick.side`` string to ``B`` / ``S`` / ``N``."""
    text = str(side or "").strip().lower()
    if text == "buy":
        return "B"
    if text == "sell":
        return "S"
    return "N"


def _calc_pct_change(price: float, prev_close: float | None) -> float | None:
    if prev_close is None or prev_close <= 0:
        return None
    return round((price - prev_close) / prev_close * 100.0, 2)


class EltdxProvider(BaseProvider):
    """TongDaXin 7709 protocol adapter backed by ``eltdx`` for call-auction ticks.

    Supports both same-day and historical pre-market call-auction ticks
    (09:15:00-09:29:59) using TDX command ``0x056a`` (second-level virtual
    matching series) combined with ``0x054c`` snapshots (same-day fast path) or
    ``helpers.auction_data`` (historical path with official 09:25 match and
    historical ``pre_close_price``).
    """

    name = "eltdx"
    capabilities = ProviderCapabilities(
        auction=True,
    )
    supports_historical_auction = True

    def __init__(
        self,
        client: AsyncHttpClient,
        rate_per_sec: float = 10.0,
        timeout: float = 10.0,
        tdx_client: Any | None = None,
        tdx_client_factory: Callable[[], Any] | None = None,
    ) -> None:
        """Initialize the ELTDX provider with lazy TDX client creation.

        Args:
            client: Unused HTTP client accepted for ``BaseProvider`` compatibility.
            rate_per_sec: Token-bucket rate limit (requests per second). Defaults to 10.0.
            timeout: Per-operation TDX socket timeout in seconds. Defaults to 10.0.
            tdx_client: Optional pre-built ``eltdx.TdxClient`` (useful for tests).
            tdx_client_factory: Optional zero-arg callable creating a ``TdxClient``.
        """
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._timeout = max(1.0, float(timeout))
        self._tdx_client = tdx_client
        self._owns_client = tdx_client is None
        self._tdx_client_factory = tdx_client_factory
        self._client_lock = threading.Lock()

    def _get_tdx_client(self) -> Any:
        """Return the shared ``eltdx.TdxClient``, creating it lazily on first use."""
        if self._tdx_client is not None:
            return self._tdx_client
        with self._client_lock:
            if self._tdx_client is not None:
                return self._tdx_client
            if self._tdx_client_factory is not None:
                self._tdx_client = self._tdx_client_factory()
                self._owns_client = True
                return self._tdx_client
            try:
                from eltdx import TdxClient
            except ImportError as exc:
                raise ProviderError(
                    "eltdx package is not installed; install with `pip install eltdx`"
                ) from exc
            self._tdx_client = TdxClient(timeout=self._timeout)
            self._owns_client = True
            return self._tdx_client

    def close(self) -> None:
        """Close the underlying ``eltdx.TdxClient`` connection pool if owned."""
        with self._client_lock:
            tdx = self._tdx_client
            self._tdx_client = None
        if tdx is not None and self._owns_client:
            close_fn = getattr(tdx, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception as exc:
                    logger.warning(f"eltdx client close failed: {exc}")

    def _build_series_ticks(
        self,
        *,
        symbol: str,
        trade_date: date,
        points: list[Any],
        prev_close: float | None,
    ) -> dict[str, AuctionTick]:
        ticks_by_time: dict[str, AuctionTick] = {}
        for pt in points:
            trade_time = str(getattr(pt, "time_label", "") or "").strip()
            if not ("09:15:00" <= trade_time <= "09:29:59"):
                continue
            price = _extract_point_price(pt)
            if price is None:
                continue
            raw_vol = getattr(pt, "matched_volume", 0) or 0
            try:
                volume_lots = max(0.0, float(raw_vol))
            except (TypeError, ValueError):
                volume_lots = 0.0
            amount = round(price * volume_lots * 100.0, 2)
            ticks_by_time[trade_time] = AuctionTick(
                symbol=symbol,
                trade_date=trade_date,
                trade_time=trade_time,
                price=price,
                prev_close=prev_close,
                volume=volume_lots,
                amount=amount,
                deal_count=0,
                bs_flag=_map_unmatched_bs_flag(pt),
                pct_change=_calc_pct_change(price, prev_close),
                source=self.name,
            )
        return ticks_by_time

    def _fetch_same_day_sync(
        self,
        tdx: Any,
        sym: Symbol,
        tdx_code: str,
        eff_date: date,
        now_sh: datetime,
        explicit_date: bool,
    ) -> list[AuctionTick]:
        series = tdx.auctions.series(tdx_code, date=eff_date)
        points = list(getattr(series, "points", None) or [])

        # During active trading hours (09:15-15:05) on weekdays, if the server has not
        # yet indexed today's date under YYYYMMDD, fall back to date=None (live session).
        if (
            not points
            and not explicit_date
            and now_sh.weekday() < 5
            and _LIVE_AUCTION_START <= now_sh.time() <= _LIVE_MARKET_END
        ):
            series = tdx.auctions.series(tdx_code)
            points = list(getattr(series, "points", None) or [])

        morning_points = [
            pt
            for pt in points
            if "09:15:00" <= str(getattr(pt, "time_label", "") or "").strip() <= "09:29:59"
        ]
        if not morning_points:
            return []

        prev_close: float | None = None
        open_price: float | None = None
        open_amount_yuan: float | None = None
        try:
            snapshots = tdx.quotes.get_snapshots([tdx_code])
            snap = snapshots[0] if snapshots else None
            if snap is not None:
                prev_close = _positive_float(getattr(snap, "pre_close_price", None))
                open_price = _positive_float(getattr(snap, "open_price", None))
                open_amount_yuan = _positive_float(getattr(snap, "open_amount_yuan", None))
        except Exception as exc:
            logger.debug(
                "eltdx snapshot lookup failed for {} (continuing with series only): {!r}",
                sym.standard,
                exc,
            )

        ticks_by_time = self._build_series_ticks(
            symbol=sym.standard,
            trade_date=eff_date,
            points=morning_points,
            prev_close=prev_close,
        )

        # Synthesize the authoritative 09:25:00 official opening match from 0x054c snapshot
        # when the market has matched an open price and opening turnover.
        if open_price is not None and open_amount_yuan is not None:
            open_price_rounded = round(open_price, 4)
            est_lots = float(round(open_amount_yuan / (open_price_rounded * 100.0)))
            ticks_by_time["09:25:00"] = AuctionTick(
                symbol=sym.standard,
                trade_date=eff_date,
                trade_time="09:25:00",
                price=open_price_rounded,
                prev_close=prev_close,
                volume=max(0.0, est_lots),
                amount=round(open_amount_yuan, 2),
                deal_count=0,
                bs_flag="N",
                pct_change=_calc_pct_change(open_price_rounded, prev_close),
                source=self.name,
            )

        return [ticks_by_time[t] for t in sorted(ticks_by_time)]

    def _fetch_historical_sync(
        self,
        tdx: Any,
        sym: Symbol,
        tdx_code: str,
        eff_date: date,
    ) -> list[AuctionTick]:
        auction_data = tdx.helpers.auction_data(tdx_code, date=eff_date)
        prev_close = _positive_float(getattr(auction_data, "pre_close_price", None))
        series = getattr(auction_data, "series", None)
        points = list(getattr(series, "points", None) or [])

        ticks_by_time = self._build_series_ticks(
            symbol=sym.standard,
            trade_date=eff_date,
            points=points,
            prev_close=prev_close,
        )

        snap_0925 = getattr(auction_data, "snapshot_0925", None)
        if snap_0925 is not None:
            snap_price = _extract_point_price(snap_0925)
            if snap_price is not None:
                raw_vol = getattr(snap_0925, "volume", 0) or 0
                try:
                    vol_lots = max(0.0, float(raw_vol))
                except (TypeError, ValueError):
                    vol_lots = 0.0
                raw_amt = _positive_float(getattr(snap_0925, "trade_amount_yuan", None))
                amount = (
                    round(raw_amt, 2)
                    if raw_amt is not None
                    else round(snap_price * vol_lots * 100.0, 2)
                )
                try:
                    deal_count = max(0, int(getattr(snap_0925, "order_count", 0) or 0))
                except (TypeError, ValueError):
                    deal_count = 0
                ticks_by_time["09:25:00"] = AuctionTick(
                    symbol=sym.standard,
                    trade_date=eff_date,
                    trade_time="09:25:00",
                    price=snap_price,
                    prev_close=prev_close,
                    volume=vol_lots,
                    amount=amount,
                    deal_count=deal_count,
                    bs_flag=_map_trade_side(getattr(snap_0925, "side", None)),
                    pct_change=_calc_pct_change(snap_price, prev_close),
                    source=self.name,
                )

        return [ticks_by_time[t] for t in sorted(ticks_by_time)]

    async def fetch_auction(
        self,
        symbol: str,
        trade_date: date | None = None,
    ) -> list[AuctionTick]:
        """Fetch pre-market call-auction ticks (09:15:00-09:29:59) via ``eltdx``.

        Args:
            symbol: Stock symbol in any format accepted by ``Symbol.from_any``.
            trade_date: Trade date to query. ``None`` uses today in Shanghai time
                (UTC+8); past dates query historical TDX auction series and 09:25 match.

        Returns:
            Chronologically ordered ``AuctionTick`` records for the requested date.

        Raises:
            UnsupportedProviderError: If ``symbol`` is a board code.
            ProviderError: If ``eltdx`` is unavailable or the TDX query fails.
            ValueError: If ``symbol`` cannot be parsed as a stock symbol.
        """
        if is_board_code(symbol):
            raise UnsupportedProviderError(f"eltdx does not support board auction data: {symbol}")

        sym = Symbol.from_any(symbol)
        tdx_code = sym.to_tencent()
        now_sh = datetime.now(tz=_SHANGHAI_TZ)
        today_sh = now_sh.date()
        eff_date = trade_date or today_sh
        is_historical = trade_date is not None and trade_date != today_sh

        await self.limiter.acquire()

        def _run() -> list[AuctionTick]:
            tdx = self._get_tdx_client()
            if is_historical:
                return self._fetch_historical_sync(tdx, sym, tdx_code, eff_date)
            return self._fetch_same_day_sync(
                tdx,
                sym,
                tdx_code,
                eff_date,
                now_sh,
                explicit_date=(trade_date is not None),
            )

        try:
            return await asyncio.to_thread(_run)
        except (ProviderError, ValueError):
            raise
        except Exception as exc:
            logger.error(
                "eltdx auction request failed for {} (trade_date={}): {!r}",
                sym.standard,
                eff_date,
                exc,
            )
            raise ProviderError(
                f"eltdx auction request failed for {sym.standard}: {exc}"
            ) from exc
