"""Tencent Finance (腾讯财经) data provider."""

import re
from datetime import date, datetime, timedelta
from typing import Any

from ashare_crawler.models.market import (
    AdjustType,
    IntradayBar,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
)
from ashare_crawler.models.symbol import Symbol, is_board_code, is_index_symbol
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    UnsupportedProviderError,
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
        intraday=True,
    )

    def __init__(
        self,
        client: AsyncHttpClient,
        rate_per_sec: float = 4.0,
        intraday_client: AsyncHttpClient | None = None,
    ) -> None:
        """Initialize the Tencent provider.

        Args:
            client: Default HTTP client for K-line and realtime requests.
            rate_per_sec: Token-bucket rate limit (requests per second).
            intraday_client: Optional HTTP client used only by ``fetch_intraday``;
                falls back to ``client`` when omitted.
        """
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._intraday_client = intraday_client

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
        eff_adjust = AdjustType.NONE if is_index_symbol(sym.standard) else adjust
        fq_flag = "" if eff_adjust == AdjustType.NONE else eff_adjust.value
        url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
        page_limit = 640

        by_date: dict[date, KlineBar] = {}
        cur_end = end_date

        # Tencent returns at most 640 bars per request; walk backwards for long windows
        for _ in range(25):
            if cur_end < start_date:
                break
            await self.limiter.acquire()
            params: dict[str, Any] = {
                "param": f"{tx_sym},{tx_period},{start_date.isoformat()},{cur_end.isoformat()},{page_limit},{fq_flag}"
            }
            resp = await self.client.get(url, params=params, headers=_TX_HEADERS)
            if resp.status_code == 429:
                raise RateLimitError("Tencent kline rate limited")
            resp.raise_for_status()
            payload = resp.json()

            stock_data = (payload.get("data") or {}).get(tx_sym)
            if not isinstance(stock_data, dict):
                if by_date:
                    break
                raise ProviderError(f"Tencent returned no data for {sym.standard}")

            key_candidates = [f"{fq_flag}{tx_period}", tx_period]
            raw_rows: list[Any] = []
            for k in key_candidates:
                if k in stock_data and isinstance(stock_data[k], list):
                    raw_rows = stock_data[k]
                    break

            if not raw_rows:
                break

            earliest_dt: date | None = None
            new_added = 0
            for row in raw_rows:
                if not isinstance(row, list) or len(row) < 6:
                    continue
                dt = date.fromisoformat(str(row[0])[:10])
                if earliest_dt is None or dt < earliest_dt:
                    earliest_dt = dt
                if dt < start_date or dt > cur_end:
                    continue
                turnover = _opt_float(str(row[7])) if len(row) > 7 and isinstance(row[7], (str, int, float)) else None
                amt_wan = _opt_float(str(row[8])) if len(row) > 8 and isinstance(row[8], (str, int, float)) else None
                if dt not in by_date:
                    new_added += 1
                by_date[dt] = KlineBar(
                    symbol=sym.standard,
                    period=period,
                    adjust=eff_adjust,
                    trade_date=dt,
                    open=float(row[1]),
                    close=float(row[2]),
                    high=float(row[3]),
                    low=float(row[4]),
                    volume=float(row[5]),
                    amount=(amt_wan * 10000.0) if amt_wan is not None else 0.0,
                    turnover_rate=turnover,
                    source=self.name,
                )

            if len(raw_rows) < page_limit or earliest_dt is None or earliest_dt <= start_date or new_added == 0:
                break
            cur_end = earliest_dt - timedelta(days=1)

        return [by_date[d] for d in sorted(by_date)]

    async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
        """Fetch latest trading-day 1-minute intraday bars from Tencent Finance (no cookie).

        Tencent returns cumulative volume and turnover per minute (09:30–15:30).
        Main/ChiNext boards report cumulative volume in lots (100 shares) while STAR
        (688/689) reports in shares; the multiplier is inferred from ``amount / volume``
        against the bar price and converted into per-minute deltas in shares.

        Raises:
            UnsupportedProviderError: If the symbol is a board code (ths_*).
            RateLimitError: If Tencent returns HTTP 429.
            ProviderError: If the payload is malformed or the trade date is invalid.
        """
        if is_board_code(symbol):
            raise UnsupportedProviderError(f"Tencent does not support board intraday: {symbol}")

        sym = Symbol.from_any(symbol)
        tx_sym = sym.to_tencent()
        http_client = self._intraday_client or self.client
        await self.limiter.acquire()
        resp = await http_client.get(
            "https://web.ifzq.gtimg.cn/appstock/app/minute/query",
            params={"code": tx_sym},
            headers=_TX_HEADERS,
        )
        if resp.status_code in (429, 501):
            raise RateLimitError(f"Tencent intraday rate limited ({resp.status_code})")
        resp.raise_for_status()

        payload = resp.json()
        if not isinstance(payload, dict):
            raise ProviderError("Unexpected non-dict JSON from Tencent intraday")

        stock_block = (payload.get("data") or {}).get(tx_sym)
        if not isinstance(stock_block, dict):
            return []

        mdata = stock_block.get("data") or {}
        raw_date = str(mdata.get("date") or "").strip()
        if len(raw_date) != 8 or not raw_date.isdigit():
            return []
        try:
            trade_dt = datetime.strptime(raw_date, "%Y%m%d").date()
        except ValueError as exc:
            raise ProviderError(f"Tencent intraday invalid date {raw_date!r} for {sym.standard}") from exc

        qt_fields = (stock_block.get("qt") or {}).get(tx_sym)
        prev_close: float | None = None
        if isinstance(qt_fields, list) and len(qt_fields) > 4:
            prev_close = _opt_float(str(qt_fields[4]))

        raw_lines = mdata.get("data") or []
        if not isinstance(raw_lines, list) or not raw_lines:
            return []

        # Parse valid 09:30..15:00 lines first to infer lot-vs-share unit accurately
        parsed_rows: list[tuple[str, float, float, float | None]] = []
        for entry in raw_lines:
            if not isinstance(entry, str):
                continue
            parts = entry.split()
            if len(parts) < 3:
                continue
            hhmm = parts[0].strip()
            if len(hhmm) != 4 or not hhmm.isdigit():
                continue
            if not ("0930" <= hhmm <= "1500"):
                continue
            price = _opt_float(parts[1])
            cum_vol = _opt_float(parts[2])
            cum_amt = _opt_float(parts[3]) if len(parts) >= 4 else None
            if price is None or price <= 0 or cum_vol is None or cum_vol < 0:
                continue
            parsed_rows.append((f"{hhmm[:2]}:{hhmm[2:]}", price, cum_vol, cum_amt))

        if not parsed_rows:
            return []

        # Infer whether cumulative volume is reported in shares (1) or lots (100)
        index_mode = is_index_symbol(sym.standard)
        shares_per_unit = 1.0 if sym.code.startswith(("688", "689")) else 100.0
        if not index_mode:
            for _, p, cv, ca in reversed(parsed_rows):
                if cv > 0 and ca is not None and ca > 0 and p > 0:
                    ratio_1 = abs((ca / cv) / p - 1.0)
                    ratio_100 = abs((ca / (cv * 100.0)) / p - 1.0)
                    shares_per_unit = 1.0 if ratio_1 < ratio_100 else 100.0
                    break

        bars_by_time: dict[str, IntradayBar] = {}
        prev_cum_shares = 0.0
        prev_cum_amt = 0.0
        price_sum = 0.0
        price_cnt = 0
        for trade_time, price, cum_vol_raw, cum_amt_raw in parsed_rows:
            cum_shares = cum_vol_raw * shares_per_unit
            delta_shares = max(0.0, cum_shares - prev_cum_shares)
            if cum_amt_raw is not None and cum_amt_raw >= 0:
                cum_amt = cum_amt_raw
                delta_amt = max(0.0, cum_amt - prev_cum_amt)
            else:
                delta_amt = delta_shares * price
                cum_amt = prev_cum_amt + delta_amt

            price_sum += price
            price_cnt += 1
            if index_mode:
                avg_price: float | None = round(price_sum / price_cnt, 4)
            else:
                avg_price = (
                    round(cum_amt / cum_shares, 4) if cum_shares > 0 and cum_amt > 0 else price
                )
            pct_change: float | None = (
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
                volume=round(delta_shares, 2),
                amount=round(delta_amt, 2),
                pct_change=pct_change,
                source=self.name,
            )
            prev_cum_shares = max(prev_cum_shares, cum_shares)
            prev_cum_amt = max(prev_cum_amt, cum_amt)

        return [bars_by_time[t] for t in sorted(bars_by_time.keys())]
