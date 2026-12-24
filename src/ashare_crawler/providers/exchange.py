"""Official Shanghai & Shenzhen Stock Exchange (上交所/深交所) stock list provider."""

import asyncio
import io
import re
import xml.etree.ElementTree as ET
import zipfile
from datetime import date, datetime, timedelta
from typing import Any

import httpx

from ashare_crawler.models.market import (
    AdjustType,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
    StockInfo,
)
from ashare_crawler.models.symbol import Market, Symbol
from ashare_crawler.providers.base import (
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    UnsupportedProviderError,
    resample_daily_bars,
)

_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)
_SSE_HEADERS = {"User-Agent": _UA, "Referer": "https://www.sse.com.cn/"}
_SZSE_HEADERS = {
    "User-Agent": _UA,
    "Referer": "https://www.szse.cn/market/product/stock/list/index.html",
}

_XLSX_NS = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
_CELL_COL_RE = re.compile(r"^([A-Z]+)")
_SZSE_CYCLE_MAP = {
    KlinePeriod.DAILY: "32",
    KlinePeriod.WEEKLY: "33",
    KlinePeriod.MONTHLY: "34",
}
# SZSE getHistoryData always returns the latest 201 bars, ignoring date params.
_SZSE_HISTORY_ROW_CAP = 201
_SZSE_PERIOD_TOLERANCE_DAYS = {
    KlinePeriod.DAILY: 14,  # covers consecutive exchange holidays
    KlinePeriod.WEEKLY: 7,
    KlinePeriod.MONTHLY: 31,
}
_SSE_SNAP_SELECT = "name,prev_close,open,high,low,last,change,chg_rate,volume,amount"
_HTTP_TIMEOUT = 10.0
_XLSX_MAX_ENTRY_SIZE = 20 * 1024 * 1024


def _opt_float(val: Any) -> float | None:
    if val is None or val == "" or val == "-":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _read_xlsx_xml(zf: zipfile.ZipFile, name: str) -> bytes:
    """Read a bounded XLSX XML entry and convert archive errors to ProviderError."""
    try:
        info = zf.getinfo(name)
        if info.file_size > _XLSX_MAX_ENTRY_SIZE:
            raise ProviderError(f"SZSE xlsx entry exceeds size limit: {name}")
        data = zf.read(name)
    except (KeyError, OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise ProviderError(f"SZSE xlsx entry could not be read: {name}") from exc
    if len(data) > _XLSX_MAX_ENTRY_SIZE:
        raise ProviderError(f"SZSE xlsx entry exceeds size limit: {name}")
    return data


def _parse_xlsx_xml(data: bytes, name: str) -> ET.Element:
    """Parse an XLSX XML entry with a domain-specific error on malformed input."""
    try:
        return ET.fromstring(data)
    except ET.ParseError as exc:
        raise ProviderError(f"SZSE xlsx XML parse failed: {name}") from exc


def _parse_xlsx_rows(raw_bytes: bytes) -> list[list[str]]:
    """Parse the first worksheet of an .xlsx file using only Python stdlib."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw_bytes))
    except (OSError, zipfile.BadZipFile) as exc:
        raise ProviderError("SZSE returned invalid xlsx payload") from exc

    with zf:
        names = set(zf.namelist())
        shared: list[str] = []
        if "xl/sharedStrings.xml" in names:
            ss_root = _parse_xlsx_xml(_read_xlsx_xml(zf, "xl/sharedStrings.xml"), "xl/sharedStrings.xml")
            for si in ss_root.findall("s:si", _XLSX_NS):
                shared.append("".join(t.text or "" for t in si.findall(".//s:t", _XLSX_NS)))

        sheet_path = "xl/worksheets/sheet1.xml"
        if sheet_path not in names:
            raise ProviderError("SZSE xlsx missing sheet1.xml")
        sheet_root = _parse_xlsx_xml(_read_xlsx_xml(zf, sheet_path), sheet_path)

        rows: list[list[str]] = []
        for row_el in sheet_root.findall(".//s:sheetData/s:row", _XLSX_NS):
            row_map: dict[int, str] = {}
            max_col = -1
            for seq_idx, cell in enumerate(row_el.findall("s:c", _XLSX_NS)):
                ref = cell.attrib.get("r", "")
                match = _CELL_COL_RE.match(ref)
                col_idx = _col_letters_to_index(match.group(1)) if match else seq_idx
                ctype = cell.attrib.get("t")
                v_el = cell.find("s:v", _XLSX_NS)
                if ctype == "s" and v_el is not None and v_el.text is not None:
                    s_idx = int(v_el.text)
                    val = shared[s_idx] if 0 <= s_idx < len(shared) else ""
                elif ctype == "inlineStr":
                    val = "".join(t.text or "" for t in cell.findall(".//s:t", _XLSX_NS))
                else:
                    val = v_el.text if v_el is not None and v_el.text is not None else ""
                row_map[col_idx] = val
                if col_idx > max_col:
                    max_col = col_idx
            if max_col >= 0:
                rows.append([row_map.get(i, "") for i in range(max_col + 1)])
        return rows


def _parse_date(raw: Any) -> date | None:
    if not raw:
        return None
    text = str(raw).strip()
    if not text or text == "-":
        return None
    if len(text) == 8 and text.isdigit():
        try:
            return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
        except ValueError:
            return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


class ExchangeProvider(BaseProvider):
    """Official SSE + SZSE adapter for stock list, realtime snapshots, and unadjusted K-lines."""

    name = "exchange"
    capabilities = ProviderCapabilities(
        stock_list=True,
        kline=True,
        realtime=True,
    )

    async def _fetch_sse_stocks(self) -> list[StockInfo]:
        url = "https://query.sse.com.cn/sseQuery/commonQuery.do"
        page = 1
        page_size = 1000
        stocks: list[StockInfo] = []
        seen: set[str] = set()

        while page <= 20:
            await self.limiter.acquire()
            params = {
                "sqlId": "COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L",
                "isPagination": "true",
                "stockCode": "",
                "csrcCode": "",
                "areaName": "",
                "stockType": "1",
                "pageHelp.cacheSize": "1",
                "pageHelp.beginPage": str(page),
                "pageHelp.pageSize": str(page_size),
                "pageHelp.pageNo": str(page),
                "pageHelp.endPage": str(page),
            }
            try:
                resp = await self.client.get(url, params=params, headers=_SSE_HEADERS, timeout=_HTTP_TIMEOUT)
            except httpx.HTTPError as exc:
                raise ProviderError(f"SSE stock list request failed: {exc}") from exc
            if resp.status_code == 429:
                raise RateLimitError("SSE rate limited (429)")
            resp.raise_for_status()
            payload = resp.json()
            page_help = payload.get("pageHelp") or {}
            rows = page_help.get("data") or []
            if not rows:
                break

            for item in rows:
                delist_dt = _parse_date(item.get("DELIST_DATE"))
                state_code = str(item.get("STATE_CODE") or "").strip()
                stock_state = str(item.get("STATE_CODE_STOCK") or "").strip()
                if (
                    (delist_dt is not None and delist_dt <= date.today())
                    or state_code == "3"
                    or stock_state == "6"
                ):
                    continue
                code = str(item.get("A_STOCK_CODE") or "").strip()
                if len(code) != 6 or not code.isdigit():
                    continue
                try:
                    sym = Symbol.from_any(code)
                except ValueError:
                    continue
                if sym.market != Market.SH or sym.standard in seen:
                    continue
                sec_name = str(item.get("SEC_NAME_CN") or "").strip()
                if sec_name == "-":
                    continue
                name = sec_name or str(item.get("COMPANY_ABBR") or "").strip()
                if not name or name == "-":
                    continue
                seen.add(sym.standard)
                industry_raw = str(item.get("CSRC_CODE_DESC") or "").strip()
                stocks.append(
                    StockInfo(
                        symbol=sym.standard,
                        code=sym.code,
                        name=name,
                        market=sym.market.value,
                        industry=industry_raw if industry_raw and industry_raw != "-" else None,
                        list_date=_parse_date(item.get("LIST_DATE")),
                        status="listed",
                        source=self.name,
                    )
                )

            total = int(page_help.get("total") or 0)
            if total > 0 and page * page_size >= total:
                break
            page += 1

        if not stocks:
            raise ProviderError("SSE returned empty stock list")
        return stocks

    async def _fetch_szse_stocks(self) -> list[StockInfo]:
        await self.limiter.acquire()
        try:
            resp = await self.client.get(
                "https://www.szse.cn/api/report/ShowReport",
                params={"SHOWTYPE": "xlsx", "CATALOGID": "1110", "TABKEY": "tab1"},
                headers=_SZSE_HEADERS,
                timeout=_HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"SZSE stock list request failed: {exc}") from exc
        if resp.status_code == 429:
            raise RateLimitError("SZSE rate limited (429)")
        resp.raise_for_status()

        rows = _parse_xlsx_rows(resp.content)
        if len(rows) < 2:
            raise ProviderError("SZSE returned empty stock list")

        header = [h.strip() for h in rows[0]]
        col_map = {name: idx for idx, name in enumerate(header)}
        code_idx = col_map.get("A股代码")
        name_idx = col_map.get("A股简称")
        date_idx = col_map.get("A股上市日期")
        ind_idx = col_map.get("所属行业")
        if code_idx is None or name_idx is None:
            raise ProviderError(f"SZSE xlsx missing required columns: {header[:10]}")

        stocks: list[StockInfo] = []
        seen: set[str] = set()
        for row in rows[1:]:
            if code_idx >= len(row):
                continue
            code = row[code_idx].strip()
            if len(code) != 6 or not code.isdigit():
                continue
            try:
                sym = Symbol.from_any(code)
            except ValueError:
                continue
            if sym.market != Market.SZ or sym.standard in seen:
                continue
            seen.add(sym.standard)
            name = row[name_idx].strip() if name_idx < len(row) else ""
            list_dt = _parse_date(row[date_idx]) if date_idx is not None and date_idx < len(row) else None
            ind_raw = row[ind_idx].strip() if ind_idx is not None and ind_idx < len(row) else ""
            stocks.append(
                StockInfo(
                    symbol=sym.standard,
                    code=sym.code,
                    name=name,
                    market=sym.market.value,
                    industry=ind_raw if ind_raw and ind_raw != "-" else None,
                    list_date=list_dt,
                    status="listed",
                    source=self.name,
                )
            )

        if not stocks:
            raise ProviderError("SZSE returned empty stock list")
        return stocks

    async def fetch_stock_list(self) -> list[StockInfo]:
        """Fetch listed SH/SZ stocks from the official exchange endpoints.

        Raises:
            ProviderError: If an exchange request fails or returns invalid or empty data.
            RateLimitError: If an exchange responds with HTTP 429.
        """
        sse_stocks = await self._fetch_sse_stocks()
        szse_stocks = await self._fetch_szse_stocks()
        return sse_stocks + szse_stocks

    async def _fetch_sse_realtime(self, sym: Symbol) -> RealtimeQuote | None:
        await self.limiter.acquire()
        try:
            resp = await self.client.get(
                f"https://yunhq.sse.com.cn:32042/v1/sh1/snap/{sym.code}",
                params={"select": _SSE_SNAP_SELECT},
                headers=_SSE_HEADERS,
                timeout=_HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"SSE realtime request failed for {sym.standard}: {exc}") from exc
        if resp.status_code == 429:
            raise RateLimitError("SSE snap rate limited (429)")
        resp.raise_for_status()
        payload = resp.json()
        snap = payload.get("snap") or []
        if len(snap) < 10:
            return None
        price = _opt_float(snap[5])
        if price is None:
            return None

        raw_date = str(payload.get("date") or "").strip()
        raw_time = str(payload.get("time") or "").strip().zfill(6)
        try:
            q_time = datetime.strptime(f"{raw_date}{raw_time}", "%Y%m%d%H%M%S")
        except ValueError:
            q_time = datetime.now()

        vol_shares = _opt_float(snap[8]) or 0.0
        return RealtimeQuote(
            symbol=sym.standard,
            name=str(snap[0] or "").strip(),
            prev_close=_opt_float(snap[1]),
            open=_opt_float(snap[2]),
            high=_opt_float(snap[3]),
            low=_opt_float(snap[4]),
            price=price,
            pct_change=_opt_float(snap[7]),
            volume=vol_shares / 100.0,  # shares -> lots
            amount=_opt_float(snap[9]) or 0.0,
            quote_time=q_time,
            source=self.name,
        )

    async def _fetch_szse_realtime(self, sym: Symbol) -> RealtimeQuote | None:
        await self.limiter.acquire()
        try:
            resp = await self.client.get(
                "https://www.szse.cn/api/market/ssjjhq/getTimeData",
                params={"marketId": "1", "code": sym.code},
                headers=_SZSE_HEADERS,
                timeout=_HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"SZSE realtime request failed for {sym.standard}: {exc}") from exc
        if resp.status_code == 429:
            raise RateLimitError("SZSE snap rate limited (429)")
        resp.raise_for_status()
        data = resp.json().get("data") or {}
        price = _opt_float(data.get("now"))
        if price is None:
            return None

        raw_time = str(data.get("marketTime") or "").strip()
        try:
            q_time = datetime.strptime(raw_time, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            q_time = datetime.now()

        return RealtimeQuote(
            symbol=sym.standard,
            name=str(data.get("name") or "").strip(),
            open=_opt_float(data.get("open")),
            prev_close=_opt_float(data.get("close")),
            price=price,
            high=_opt_float(data.get("high")),
            low=_opt_float(data.get("low")),
            pct_change=_opt_float(data.get("deltaPercent")),
            volume=_opt_float(data.get("volume")) or 0.0,  # already in lots
            amount=_opt_float(data.get("amount")) or 0.0,
            quote_time=q_time,
            source=self.name,
        )

    async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
        """Fetch realtime snapshots for SH/SZ symbols, preserving input order.

        Raises:
            UnsupportedProviderError: If any BJ symbol is supplied.
            ProviderError: If an exchange request fails or returns invalid data.
            RateLimitError: If an exchange responds with HTTP 429.
        """
        if not symbols:
            return []
        parsed = [Symbol.from_any(s) for s in symbols]
        unsupported = [s for s in parsed if s.market not in (Market.SH, Market.SZ)]
        if unsupported:
            codes = ", ".join(s.standard for s in unsupported)
            raise UnsupportedProviderError(
                f"Exchange provider only supports SH and SZ symbols: {codes}"
            )
        supported = parsed

        quotes = await asyncio.gather(
            *(
                self._fetch_sse_realtime(sym)
                if sym.market == Market.SH
                else self._fetch_szse_realtime(sym)
                for sym in supported
            )
        )
        return [quote for quote in quotes if quote is not None]

    async def _fetch_sse_kline(
        self,
        sym: Symbol,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        days_needed = max((date.today() - start_date).days + 30, 120)
        begin = -min(days_needed, 10000)
        await self.limiter.acquire()
        try:
            resp = await self.client.get(
                f"https://yunhq.sse.com.cn:32042/v1/sh1/dayk/{sym.code}",
                params={"begin": str(begin), "end": "-1"},
                headers=_SSE_HEADERS,
                timeout=_HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"SSE K-line request failed for {sym.standard}: {exc}") from exc
        if resp.status_code == 429:
            raise RateLimitError("SSE dayk rate limited (429)")
        resp.raise_for_status()
        rows = resp.json().get("kline") or []

        daily_bars: list[KlineBar] = []
        for row in rows:
            if not isinstance(row, list) or len(row) < 7:
                continue
            dt = _parse_date(row[0])
            if dt is None or dt < start_date or dt > end_date:
                continue
            open_p = _opt_float(row[1])
            high_p = _opt_float(row[2])
            low_p = _opt_float(row[3])
            close_p = _opt_float(row[4])
            if open_p is None or high_p is None or low_p is None or close_p is None:
                continue
            daily_bars.append(
                KlineBar(
                    symbol=sym.standard,
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.NONE,
                    trade_date=dt,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    volume=(_opt_float(row[5]) or 0.0) / 100.0,  # shares -> lots
                    amount=_opt_float(row[6]) or 0.0,
                    source=self.name,
                )
            )
        return resample_daily_bars(daily_bars, period)

    async def _fetch_szse_kline(
        self,
        sym: Symbol,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        await self.limiter.acquire()
        try:
            resp = await self.client.get(
                "https://www.szse.cn/api/market/ssjjhq/getHistoryData",
                params={"cycleType": _SZSE_CYCLE_MAP[period], "marketId": "1", "code": sym.code},
                headers=_SZSE_HEADERS,
                timeout=_HTTP_TIMEOUT,
            )
        except httpx.HTTPError as exc:
            raise ProviderError(f"SZSE K-line request failed for {sym.standard}: {exc}") from exc
        if resp.status_code == 429:
            raise RateLimitError("SZSE kline rate limited (429)")
        resp.raise_for_status()
        rows = (resp.json().get("data") or {}).get("picupdata") or []
        available_dates = [
            dt
            for row in rows
            if isinstance(row, list) and row and (dt := _parse_date(row[0])) is not None
        ]
        if available_dates:
            earliest = min(available_dates)
            tolerance = timedelta(days=_SZSE_PERIOD_TOLERANCE_DAYS[period])
            if len(available_dates) >= _SZSE_HISTORY_ROW_CAP and earliest > start_date + tolerance:
                raise ProviderError(
                    f"SZSE history for {sym.standard} starts at {earliest}, "
                    f"later than requested start date {start_date}"
                )

        bars: list[KlineBar] = []
        for row in rows:
            if not isinstance(row, list) or len(row) < 9:
                continue
            dt = _parse_date(row[0])
            if dt is None or dt < start_date or dt > end_date:
                continue
            open_p = _opt_float(row[1])
            close_p = _opt_float(row[2])
            low_p = _opt_float(row[3])
            high_p = _opt_float(row[4])
            if open_p is None or high_p is None or low_p is None or close_p is None:
                continue
            bars.append(
                KlineBar(
                    symbol=sym.standard,
                    period=period,
                    adjust=AdjustType.NONE,
                    trade_date=dt,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    change_amount=_opt_float(row[5]),
                    pct_change=_opt_float(row[6]),
                    volume=_opt_float(row[7]) or 0.0,  # already in lots
                    amount=_opt_float(row[8]) or 0.0,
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
        """Fetch unadjusted K-line bars for a SH/SZ symbol.

        SZSE responses are rejected only when the API's fixed row cap truncates
        history before ``start_date``; shorter histories are returned as-is.

        Raises:
            UnsupportedProviderError: If ``adjust`` is not NONE or the symbol is a BJ symbol.
            ProviderError: If an exchange request fails or SZSE history is truncated before the request.
            RateLimitError: If an exchange responds with HTTP 429.
        """
        if adjust != AdjustType.NONE:
            raise UnsupportedProviderError(
                f"Exchange official K-line only supports unadjusted (none) prices, got: {adjust.value}"
            )
        sym = Symbol.from_any(symbol)
        if sym.market == Market.BJ:
            raise UnsupportedProviderError(f"Exchange provider does not support BJ symbol: {sym.standard}")
        if sym.market == Market.SH:
            return await self._fetch_sse_kline(sym, period, start_date, end_date)
        return await self._fetch_szse_kline(sym, period, start_date, end_date)
