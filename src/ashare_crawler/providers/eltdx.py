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

from ashare_crawler.models.market import (
    AdjustType,
    AuctionTick,
    BoardMember,
    BoardType,
    ConceptBoard,
    IntradayBar,
    KlineBar,
    KlinePeriod,
)
from ashare_crawler.models.shortline import (
    LimitLadderRow,
    ShortlineMarketStat,
    ShortlineSnapshot,
    ThemeStrengthRow,
)
from ashare_crawler.models.symbol import Symbol, is_board_code, normalize_board_code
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
        boards=True,
        board_members=True,
        board_kline=True,
        intraday=True,
        auction=True,
        shortline=True,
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
    ) -> list[AuctionTick]:
        series = tdx.auctions.series(tdx_code, date=eff_date)
        points = list(getattr(series, "points", None) or [])

        # During active trading hours (09:15-15:05) on weekdays, if the server has not
        # yet indexed today's date under YYYYMMDD, fall back to date=None (live session).
        # Whether today's date was passed explicitly makes no difference: eff_date is the same.
        if (
            not points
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

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        """Fetch TDX concept/style board list via ``eltdx`` (cookie-free).

        Raises:
            ProviderError: If the TDX board quote request fails.
        """
        await self.limiter.acquire()
        categories: list[tuple[str, BoardType]] = []
        if board_type in (None, BoardType.CONCEPT):
            categories.append(("概念", BoardType.CONCEPT))
        if board_type in (None, BoardType.INDUSTRY):
            categories.append(("风格", BoardType.INDUSTRY))

        def _run() -> list[ConceptBoard]:
            tdx = self._get_tdx_client()
            boards: list[ConceptBoard] = []
            seen: set[str] = set()
            for cat, btype in categories:
                table = tdx.helpers.board_quotes(category=cat)
                for row in getattr(table, "rows", ()) or ():
                    raw_code = str(getattr(row, "board_code", "") or "").strip()
                    if len(raw_code) != 6 or not raw_code.isdigit():
                        continue
                    norm_code = f"tdx_{raw_code}"
                    if norm_code in seen:
                        continue
                    seen.add(norm_code)
                    name = str(getattr(row, "board_name", "") or "").strip() or norm_code
                    pct_raw = getattr(row, "change_pct", None)
                    pct = round(float(pct_raw), 2) if pct_raw is not None else None
                    boards.append(
                        ConceptBoard(
                            board_code=norm_code,
                            board_name=name,
                            board_type=btype,
                            pct_change=pct,
                            source=self.name,
                        )
                    )
            return boards

        try:
            return await asyncio.to_thread(_run)
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError(f"eltdx board list fetch failed: {exc}") from exc

    async def fetch_board_members(
        self,
        board_code: str,
        board_type: BoardType,
    ) -> list[BoardMember]:
        """Fetch constituent stocks for a TDX board (`tdx_88xxxx`) without cookies.

        Raises:
            UnsupportedProviderError: If ``board_code`` is not a supported ``tdx_*`` board code.
            ProviderError: If the TDX board member request fails.
        """
        if not is_board_code(board_code):
            raise UnsupportedProviderError(f"eltdx does not support board code: {board_code}")
        norm_code = normalize_board_code(board_code)
        if not norm_code.startswith("tdx_"):
            raise UnsupportedProviderError(
                f"eltdx only supports tdx_* board codes, got: {board_code}"
            )
        raw_code = norm_code[4:]
        await self.limiter.acquire()

        def _run() -> list[BoardMember]:
            tdx = self._get_tdx_client()
            table = tdx.helpers.board_members(raw_code)
            members: list[BoardMember] = []
            seen: set[str] = set()
            for row in getattr(table, "rows", ()) or ():
                full_code = str(getattr(row, "full_code", "") or getattr(row, "code", "") or "").strip()
                if not full_code:
                    continue
                try:
                    sym = Symbol.from_any(full_code)
                except ValueError:
                    continue
                if sym.standard in seen:
                    continue
                seen.add(sym.standard)
                members.append(
                    BoardMember(
                        board_code=norm_code,
                        board_type=board_type,
                        symbol=sym.standard,
                        stock_name=str(getattr(row, "name", "") or "").strip(),
                        source=self.name,
                    )
                )
            return members

        try:
            return await asyncio.to_thread(_run)
        except (ProviderError, UnsupportedProviderError):
            raise
        except Exception as exc:
            raise ProviderError(f"eltdx board members fetch failed for {norm_code}: {exc}") from exc

    async def fetch_board_kline(
        self,
        board_code: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        """Fetch daily/weekly/monthly K-lines for a TDX board (`tdx_88xxxx`).

        Raises:
            UnsupportedProviderError: If ``board_code`` is not a supported ``tdx_*`` board code
                or ``period`` is not a supported K-line period.
            ProviderError: If the TDX board K-line request fails.
        """
        if not is_board_code(board_code):
            raise UnsupportedProviderError(f"eltdx does not support board code: {board_code}")
        norm_code = normalize_board_code(board_code)
        if not norm_code.startswith("tdx_"):
            raise UnsupportedProviderError(
                f"eltdx only supports tdx_* board codes, got: {board_code}"
            )
        period_map = {
            KlinePeriod.DAILY: "day",
            KlinePeriod.WEEKLY: "week",
            KlinePeriod.MONTHLY: "month",
        }
        tdx_period = period_map.get(period)
        if tdx_period is None:
            raise UnsupportedProviderError(f"eltdx does not support board K-line period: {period}")

        raw_code = norm_code[4:]
        span_days = max(30, (end_date - start_date).days + 15)
        bar_count = min(800, max(60, span_days if period == KlinePeriod.DAILY else span_days // 5 + 30))
        await self.limiter.acquire()

        def _run() -> list[KlineBar]:
            tdx = self._get_tdx_client()
            series = tdx.bars.get(f"sh{raw_code}", period=tdx_period, count=bar_count)
            raw_bars = getattr(series, "bars", ()) or ()
            bars: list[KlineBar] = []
            prev_close: float | None = None
            for item in raw_bars:
                dt_val = getattr(item, "time", None)
                if isinstance(dt_val, datetime):
                    t_date = dt_val.date()
                elif isinstance(dt_val, date):
                    t_date = dt_val
                else:
                    continue
                open_p = _positive_float(getattr(item, "open", None))
                high_p = _positive_float(getattr(item, "high", None))
                low_p = _positive_float(getattr(item, "low", None))
                close_p = _positive_float(getattr(item, "close", None))
                if open_p is None or high_p is None or low_p is None or close_p is None:
                    continue
                vol_lots = float(getattr(item, "volume_lots", 0.0) or 0.0)
                amt = float(getattr(item, "amount", 0.0) or 0.0)
                chg = round(close_p - prev_close, 4) if prev_close else None
                pct = _calc_pct_change(close_p, prev_close)
                amp = round(((high_p - low_p) / prev_close) * 100.0, 2) if prev_close else None
                prev_close = close_p
                if start_date <= t_date <= end_date:
                    bars.append(
                        KlineBar(
                            symbol=norm_code,
                            period=period,
                            adjust=AdjustType.NONE,
                            trade_date=t_date,
                            open=round(open_p, 4),
                            high=round(high_p, 4),
                            low=round(low_p, 4),
                            close=round(close_p, 4),
                            volume=round(vol_lots * 100.0, 2),
                            amount=round(amt, 2),
                            amplitude=amp,
                            pct_change=pct,
                            change_amount=chg,
                            source=self.name,
                        )
                    )
            bars.sort(key=lambda b: b.trade_date)
            return bars

        try:
            return await asyncio.to_thread(_run)
        except (ProviderError, UnsupportedProviderError):
            raise
        except Exception as exc:
            raise ProviderError(f"eltdx board K-line fetch failed for {norm_code}: {exc}") from exc

    async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
        """Fetch latest trading-day 1-minute intraday bars for a TDX board (``tdx_88xxxx``).

        Uses TDX 1-minute K-line bars (``bars.get("sh88xxxx", period="1m", count=250)``)
        so both the exact trading date and the previous session's closing price are
        available in a single cookie-free TCP request.

        Raises:
            UnsupportedProviderError: If ``symbol`` is not a ``tdx_*`` board code.
            ProviderError: If the TDX intraday request fails.
        """
        if not is_board_code(symbol):
            raise UnsupportedProviderError(
                f"eltdx intraday only supports tdx_* board codes, got: {symbol}"
            )
        norm_code = normalize_board_code(symbol)
        if not norm_code.startswith("tdx_"):
            raise UnsupportedProviderError(
                f"eltdx intraday only supports tdx_* board codes, got: {symbol}"
            )

        raw_code = norm_code[4:]
        await self.limiter.acquire()

        def _run() -> list[IntradayBar]:
            tdx = self._get_tdx_client()
            series = tdx.bars.get(f"sh{raw_code}", period="1m", count=250)
            raw_bars = getattr(series, "bars", ()) or ()
            parsed: list[tuple[datetime, float, float | None, float]] = []
            for item in raw_bars:
                dt_val = getattr(item, "time", None)
                if not isinstance(dt_val, datetime):
                    continue
                close_p = _positive_float(getattr(item, "close", None))
                if close_p is None:
                    continue
                raw_lots = getattr(item, "volume_lots", None)
                vol_lots = float(raw_lots) if raw_lots is not None else None
                amt = float(getattr(item, "amount", 0.0) or 0.0)
                parsed.append((dt_val, close_p, vol_lots, amt))

            if not parsed:
                return []

            parsed.sort(key=lambda row: row[0])
            latest_date = parsed[-1][0].date()
            prev_rows = [row for row in parsed if row[0].date() < latest_date]
            prev_close = round(prev_rows[-1][1], 4) if prev_rows else None
            day_rows = [row for row in parsed if row[0].date() == latest_date]

            bars: list[IntradayBar] = []
            cum_amount = 0.0
            cum_weighted_price = 0.0
            cum_price_sum = 0.0
            for idx, (dt_val, close_p, vol_lots, amt) in enumerate(day_rows, start=1):
                price = round(close_p, 4)
                cum_price_sum += close_p
                if amt > 0:
                    cum_amount += amt
                    cum_weighted_price += close_p * amt
                avg_price = (
                    round(cum_weighted_price / cum_amount, 4)
                    if cum_amount > 0
                    else round(cum_price_sum / idx, 4)
                )
                bars.append(
                    IntradayBar(
                        symbol=norm_code,
                        trade_date=latest_date,
                        trade_time=dt_val.strftime("%H:%M"),
                        price=price,
                        avg_price=avg_price,
                        prev_close=prev_close,
                        volume=round(vol_lots * 100.0, 2) if vol_lots is not None else 0.0,
                        amount=round(amt, 2),
                        pct_change=_calc_pct_change(price, prev_close),
                        source=self.name,
                    )
                )
            return bars

        try:
            return await asyncio.to_thread(_run)
        except (ProviderError, UnsupportedProviderError):
            raise
        except Exception as exc:
            raise ProviderError(f"eltdx intraday fetch failed for {norm_code}: {exc}") from exc

    async def fetch_shortline_snapshot(
        self,
        *,
        include_touched: bool = True,
        theme_count: int = 30,
    ) -> ShortlineSnapshot:
        """Fetch market shortline stats, limit-up ladder, and theme strength rank via ``eltdx``.

        Raises:
            ProviderError: If the TDX shortline snapshot request fails.
        """
        await self.limiter.acquire()

        def _opt_float(val: Any, digits: int = 4) -> float | None:
            if val is None:
                return None
            try:
                f = float(val)
            except (TypeError, ValueError):
                return None
            return round(f, digits)

        def _norm_sym(raw: Any) -> str | None:
            text = str(raw or "").strip()
            if not text:
                return None
            try:
                return Symbol.from_any(text).standard
            except ValueError:
                return None

        def _coerce_date(val: Any) -> date | None:
            # datetime is a date subclass, so check it first to avoid leaking a datetime.
            if isinstance(val, datetime):
                return val.date()
            if isinstance(val, date):
                return val
            return None

        def _build_shortline_client() -> tuple[Any, bool]:
            """Return (client, should_close). Uses a dedicated client when not test-injected."""
            if not self._owns_client and self._tdx_client is not None:
                return self._tdx_client, False
            if self._tdx_client_factory is not None:
                return self._tdx_client_factory(), True
            try:
                from eltdx import TdxClient
            except ImportError as exc:
                raise ProviderError(
                    "eltdx package is not installed; install with `pip install eltdx`"
                ) from exc
            return TdxClient(timeout=self._timeout), True

        def _run() -> ShortlineSnapshot:
            tdx, should_close = _build_shortline_client()
            try:
                ms = tdx.helpers.market_stat()

                # Stage 1: pre-filter high-gainer candidates via realtime_rank (1 fast call)
                # so limit_ladder scans ~150 candidates instead of all 5,500+ A-shares.
                candidate_codes: list[str] | None = None
                if hasattr(tdx.helpers, "realtime_rank"):
                    limit_up_est = max(0, int(getattr(ms, "limit_up_count", 0) or 0))
                    rank_count = min(600, max(300, limit_up_est * 3))
                    try:
                        rank_table = tdx.helpers.realtime_rank(
                            category="沪深A股",
                            sort_by="涨幅",
                            count=rank_count,
                        )
                        rank_rows = getattr(rank_table, "rows", ()) or ()
                        filtered: list[str] = []
                        fallback: list[str] = []
                        for r in rank_rows:
                            code = str(getattr(r, "full_code", "") or "").strip()
                            if not code:
                                continue
                            if len(fallback) < 120:
                                fallback.append(code)
                            pct = getattr(r, "change_pct", None)
                            if pct is not None and float(pct) >= 3.0:
                                filtered.append(code)
                        if filtered:
                            candidate_codes = filtered if len(filtered) >= 80 else (
                                list(dict.fromkeys([*filtered, *fallback]))
                            )
                        elif fallback:
                            candidate_codes = fallback
                    except Exception as exc:
                        logger.warning(
                            "eltdx realtime_rank pre-filter failed, falling back to full scan: {}",
                            exc,
                        )

                if candidate_codes is not None:
                    ladder_table = tdx.helpers.limit_ladder(
                        codes=candidate_codes,
                        include_touched=include_touched,
                    )
                else:
                    ladder_table = tdx.helpers.limit_ladder(include_touched=include_touched)

                ladder_raw_rows = getattr(ladder_table, "rows", ()) or ()

                # Stage 2: pass the sealed limit-up stocks directly into theme_strength_rank
                # instead of rescanning the entire market a second time.
                sealed_codes = [
                    str(getattr(r, "full_code", "") or "").strip()
                    for r in ladder_raw_rows
                    if str(getattr(r, "limit_status", "") or "").lower() == "sealed"
                    and str(getattr(r, "full_code", "") or "").strip()
                ]
                if sealed_codes:
                    theme_table = tdx.helpers.theme_strength_rank(
                        codes=sealed_codes,
                        count=theme_count,
                    )
                elif candidate_codes:
                    theme_table = tdx.helpers.theme_strength_rank(
                        codes=candidate_codes[:50],
                        count=theme_count,
                    )
                else:
                    theme_table = tdx.helpers.theme_strength_rank(count=theme_count)
            finally:
                if should_close:
                    try:
                        tdx.close()
                    except Exception as exc:
                        logger.debug("Ignoring dedicated eltdx client close error: {}", exc)
            resolved_date = (
                _coerce_date(getattr(ladder_table, "trade_date", None))
                or _coerce_date(getattr(theme_table, "trade_date", None))
                or _coerce_date(getattr(ms, "trade_date", None))
            )
            if resolved_date is None:
                for row in ladder_raw_rows:
                    resolved_date = _coerce_date(
                        getattr(row, "target_trade_date", None)
                    ) or _coerce_date(getattr(row, "stats_date", None))
                    if resolved_date is not None:
                        break
            if resolved_date is None:
                raise ProviderError(
                    "eltdx shortline snapshot did not report a trade date; refusing to store undated data"
                )

            ladder_rows: list[LimitLadderRow] = []
            for row in ladder_raw_rows:
                sym = _norm_sym(getattr(row, "full_code", None) or getattr(row, "code", None))
                if not sym:
                    continue
                raw_status = str(getattr(row, "limit_status", "sealed") or "sealed").lower()
                status = raw_status if raw_status in ("sealed", "touched") else "other"
                ladder_rows.append(
                    LimitLadderRow(
                        trade_date=resolved_date,
                        symbol=sym,
                        stock_name=str(getattr(row, "name", "") or "").strip(),
                        ladder_level=max(0, int(getattr(row, "ladder_level", 0) or 0)),
                        limit_board_text=str(getattr(row, "limit_board_text", "") or "").strip(),
                        limit_status=status,  # type: ignore[arg-type]
                        limit_up_streak_days=max(0, int(getattr(row, "limit_up_streak_days", 0) or 0)),
                        year_limit_up_days=max(0, int(getattr(row, "year_limit_up_days", 0) or 0)),
                        pre_close=_opt_float(getattr(row, "pre_close", None)),
                        open_price=_opt_float(getattr(row, "open_price", None)),
                        open_change_pct=_opt_float(getattr(row, "open_change_pct", None), 2),
                        open_amount=_opt_float(getattr(row, "open_amount", None), 2),
                        opening_rush=_opt_float(getattr(row, "opening_rush", None), 2),
                        open_volume_ratio=_opt_float(getattr(row, "open_volume_ratio", None), 2),
                        seal_amount=_opt_float(getattr(row, "seal_amount", None), 2),
                        seal_to_amount_ratio=_opt_float(getattr(row, "seal_to_amount_ratio", None), 4),
                        seal_to_float_ratio=_opt_float(getattr(row, "seal_to_float_ratio", None), 4),
                        float_market_value=_opt_float(getattr(row, "float_market_value", None), 2),
                        pe_ttm=_opt_float(getattr(row, "pe_ttm", None), 2),
                        source=self.name,
                    )
                )

            # Align all ladder rows to resolved_date
            for lr in ladder_rows:
                lr.trade_date = resolved_date

            theme_rows: list[ThemeStrengthRow] = []
            for idx, row in enumerate(getattr(theme_table, "rows", ()) or (), start=1):
                topic_id = str(getattr(row, "topic_id", "") or "").strip()
                topic_name = str(getattr(row, "topic_name", "") or "").strip()
                if not topic_id or not topic_name:
                    continue
                theme_rows.append(
                    ThemeStrengthRow(
                        trade_date=resolved_date,
                        rank=int(getattr(row, "rank", idx) or idx),
                        topic_id=topic_id,
                        topic_name=topic_name,
                        limit_up_count=max(0, int(getattr(row, "limit_up_count", 0) or 0)),
                        highest_ladder_level=max(0, int(getattr(row, "highest_ladder_level", 0) or 0)),
                        lianban_count=max(0, int(getattr(row, "lianban_count", 0) or 0)),
                        total_seal_amount=round(float(getattr(row, "total_seal_amount", 0.0) or 0.0), 2),
                        leader_symbol=_norm_sym(getattr(row, "leader_code", None)),
                        leader_name=str(getattr(row, "leader_name", "") or "").strip(),
                        leader_ladder_level=max(0, int(getattr(row, "leader_ladder_level", 0) or 0)),
                        source=self.name,
                    )
                )

            sealed_rows = [r for r in ladder_rows if r.limit_status == "sealed"]
            touched_rows = [r for r in ladder_rows if r.limit_status == "touched"]
            lianban_rows = [r for r in sealed_rows if r.ladder_level >= 2]
            highest_ladder = max((r.ladder_level for r in sealed_rows), default=0)

            stat = ShortlineMarketStat(
                trade_date=resolved_date,
                up_count=int(getattr(ms, "up_count", 0) or 0),
                down_count=int(getattr(ms, "down_count", 0) or 0),
                neutral_count=int(getattr(ms, "neutral_count", 0) or 0),
                suspended_count=int(getattr(ms, "suspended_count", 0) or 0),
                total_count=int(getattr(ms, "total_count", 0) or 0),
                limit_up_count=int(getattr(ms, "limit_up_count", 0) or len(sealed_rows)),
                limit_down_count=int(getattr(ms, "limit_down_count", 0) or 0),
                touched_count=len(touched_rows),
                lianban_count=len(lianban_rows),
                highest_ladder=highest_ladder,
                total_amount=round(float(getattr(ms, "total_amount", 0.0) or 0.0), 2),
                total_volume=round(float(getattr(ms, "total_volume", 0.0) or 0.0), 2),
                total_market_cap=round(float(getattr(ms, "total_market_cap", 0.0) or 0.0), 2),
                source=self.name,
            )
            return ShortlineSnapshot(
                trade_date=resolved_date,
                market_stat=stat,
                limit_ladder=ladder_rows,
                theme_strength=theme_rows,
            )

        try:
            return await asyncio.to_thread(_run)
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError(f"eltdx shortline snapshot fetch failed: {exc}") from exc
