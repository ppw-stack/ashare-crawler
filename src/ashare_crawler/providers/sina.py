"""Sina Finance (新浪财经) data provider."""

from datetime import date, datetime
import json
import re
from typing import Any

from ashare_crawler.models.market import (
    AdjustType,
    BoardType,
    ConceptBoard,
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

_SINA_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}

_HQ_LINE_RE = re.compile(r'var hq_str_(\w+)="(.*?)";')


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


class SinaProvider(BaseProvider):
    """Sina Finance adapter for fast batch realtime quotes and daily/weekly/monthly fallback."""

    name = "sina"
    capabilities = ProviderCapabilities(
        kline=True,
        realtime=True,
        boards=True,
    )

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        if not symbols:
            return []
        parsed = [Symbol.from_any(s) for s in symbols]
        quotes: list[RealtimeQuote] = []

        for i in range(0, len(parsed), 80):
            batch = parsed[i : i + 80]
            list_param = ",".join(s.to_sina() for s in batch)
            await self.limiter.acquire()
            resp = await self.client.get(
                f"https://hq.sinajs.cn/list={list_param}",
                headers=_SINA_HEADERS,
            )
            if resp.status_code == 429:
                raise RateLimitError("Sina rate limited (429)")
            if resp.status_code == 403:
                raise ProviderError("Sina rejected request (403)")
            resp.raise_for_status()

            text = resp.content.decode("gbk", errors="replace")
            for match in _HQ_LINE_RE.finditer(text):
                raw_sym, payload = match.groups()
                if not payload:
                    continue
                fields = payload.split(",")
                if len(fields) < 32:
                    continue
                sym = Symbol.from_any(raw_sym)
                price = float(fields[3])
                prev_close = float(fields[2]) if fields[2] else None
                pct = (
                    round((price - prev_close) / prev_close * 100, 2)
                    if prev_close and prev_close > 0
                    else None
                )
                dt_str = f"{fields[30]} {fields[31]}".strip()
                try:
                    q_time = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    q_time = datetime.now()

                quotes.append(
                    RealtimeQuote(
                        symbol=sym.standard,
                        name=fields[0].strip(),
                        open=float(fields[1]) if fields[1] else None,
                        prev_close=prev_close,
                        price=price,
                        high=float(fields[4]) if fields[4] else None,
                        low=float(fields[5]) if fields[5] else None,
                        volume=float(fields[8]) / 100.0 if fields[8] else 0.0,  # shares -> lots
                        amount=float(fields[9]) if fields[9] else 0.0,
                        pct_change=pct,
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
        # Sina CN_MarketData.getKLineData serves unadjusted daily bars; resample for 1w/1M
        sym = Symbol.from_any(symbol)
        days_needed = max((end_date - start_date).days + 30, 120)
        datalen = min(days_needed, 2000)

        await self.limiter.acquire()
        url = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
        params: dict[str, Any] = {
            "symbol": sym.to_sina(),
            "scale": 240,
            "ma": "no",
            "datalen": datalen,
        }
        resp = await self.client.get(url, params=params, headers=_SINA_HEADERS)
        if resp.status_code == 429:
            raise RateLimitError("Sina kline rate limited")
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list):
            try:
                rows = json.loads(resp.text)
            except Exception as exc:
                raise ProviderError(f"Invalid Sina kline payload: {exc}") from exc

        daily_bars: list[KlineBar] = []
        for item in rows:
            dt = date.fromisoformat(str(item["day"])[:10])
            if dt < start_date or dt > end_date:
                continue
            daily_bars.append(
                KlineBar(
                    symbol=sym.standard,
                    period=KlinePeriod.DAILY,
                    adjust=adjust,
                    trade_date=dt,
                    open=float(item["open"]),
                    high=float(item["high"]),
                    low=float(item["low"]),
                    close=float(item["close"]),
                    volume=float(item.get("volume") or 0.0) / 100.0,
                    source=self.name,
                )
            )
        return resample_daily_bars(daily_bars, period)

    async def _fetch_sina_board_map(self, url: str, btype: BoardType) -> list[ConceptBoard]:
        await self.limiter.acquire()
        resp = await self.client.get(url, headers=_SINA_HEADERS)
        if resp.status_code == 429:
            raise RateLimitError("Sina boards rate limited (429)")
        resp.raise_for_status()
        text = resp.content.decode("gbk", errors="replace")
        start = text.find("{")
        end = text.rfind("}")
        if start == -1 or end == -1 or end <= start:
            return []
        try:
            mapping = json.loads(text[start : end + 1])
        except json.JSONDecodeError:
            return []

        boards: list[ConceptBoard] = []
        for raw_key, raw_val in mapping.items():
            if not isinstance(raw_val, str):
                continue
            parts = raw_val.split(",")
            if len(parts) < 13:
                continue
            code = str(parts[0] or raw_key).strip()
            name = str(parts[1]).strip()
            if not code or not name:
                continue
            try:
                stock_cnt = int(parts[2])
            except ValueError:
                stock_cnt = None
            try:
                pct = float(parts[5])
            except ValueError:
                pct = None
            try:
                lead_pct = float(parts[9])
            except ValueError:
                lead_pct = None
            lead_name = str(parts[12]).strip() if len(parts) > 12 and parts[12] else None
            boards.append(
                ConceptBoard(
                    board_code=f"sina_{code}",
                    board_name=name,
                    board_type=btype,
                    pct_change=pct,
                    leading_stock=lead_name,
                    leading_pct_change=lead_pct,
                    stock_count=stock_cnt,
                    source=self.name,
                )
            )
        return boards

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        targets = [board_type] if board_type is not None else [BoardType.INDUSTRY, BoardType.CONCEPT]
        boards: list[ConceptBoard] = []
        for btype in targets:
            url = (
                "https://vip.stock.finance.sina.com.cn/q/view/newSinaHy.php"
                if btype == BoardType.INDUSTRY
                else "https://vip.stock.finance.sina.com.cn/q/view/newFLJK.php?param=class"
            )
            boards.extend(await self._fetch_sina_board_map(url, btype))
        if not boards:
            raise ProviderError("Sina returned empty board list")
        return boards
