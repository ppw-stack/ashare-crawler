"""Public index valuation provider (Danjuan / CSIndex, cookie-free)."""

import struct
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


def _parse_ole2_workbook(data: bytes) -> bytes:
    """Extract the 'Workbook'/'Book' stream from an OLE2 compound document (zero-dependency)."""
    if len(data) < 512 or data[:8] != b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
        raise ValueError("Not a valid OLE2 .xls document")
    sec_shift = struct.unpack_from("<H", data, 30)[0]
    if not (9 <= sec_shift <= 12):
        raise ValueError(f"Unsupported OLE2 sector shift: {sec_shift}")
    sec_size = 1 << sec_shift
    dir_start = struct.unpack_from("<I", data, 48)[0]
    difat = struct.unpack_from("<109I", data, 76)
    fat: list[int] = []
    for s in difat:
        if s >= 0xFFFFFFFE:
            break
        off = (s + 1) * sec_size
        if off + sec_size > len(data):
            break
        fat.extend(struct.unpack_from(f"<{sec_size // 4}I", data, off))

    def _read_chain(start: int) -> bytes:
        out = bytearray()
        cur = start
        seen: set[int] = set()
        while cur < 0xFFFFFFFE and cur < len(fat) and cur not in seen:
            seen.add(cur)
            off = (cur + 1) * sec_size
            if off + sec_size > len(data):
                break
            out.extend(data[off : off + sec_size])
            cur = fat[cur]
        return bytes(out)

    dir_bytes = _read_chain(dir_start)
    for i in range(0, len(dir_bytes) - 127, 128):
        entry = dir_bytes[i : i + 128]
        name_len = struct.unpack_from("<H", entry, 64)[0]
        if name_len < 2 or name_len > 64:
            continue
        name = entry[: name_len - 2].decode("utf-16le", errors="ignore")
        if name in ("Workbook", "Book"):
            start_sec = struct.unpack_from("<I", entry, 116)[0]
            size = struct.unpack_from("<I", entry, 120)[0]
            return _read_chain(start_sec)[:size]
    raise ValueError("Workbook stream not found in OLE2 .xls document")


def _parse_biff8_xls_rows(data: bytes) -> list[list[Any]]:
    """Parse cell rows from a BIFF8 .xls byte payload (SST/LABELSST/LABEL/NUMBER/RK)."""
    wb = _parse_ole2_workbook(data)
    pos = 0
    sst: list[str] = []
    cells: dict[tuple[int, int], Any] = {}

    while pos + 4 <= len(wb):
        rec_id, rec_len = struct.unpack_from("<HH", wb, pos)
        payload = wb[pos + 4 : pos + 4 + rec_len]
        pos += 4 + rec_len
        if len(payload) < rec_len:
            break
        if rec_id == 0x00FC and len(payload) >= 8:  # SST
            chunks = [payload]
            while pos + 4 <= len(wb) and struct.unpack_from("<H", wb, pos)[0] == 0x003C:
                clen = struct.unpack_from("<H", wb, pos + 2)[0]
                chunks.append(wb[pos + 4 : pos + 4 + clen])
                pos += 4 + clen
            buf = b"".join(chunks)
            total_unique = struct.unpack_from("<I", buf, 4)[0]
            off = 8
            for _ in range(total_unique):
                if off + 3 > len(buf):
                    break
                cch, flags = struct.unpack_from("<HB", buf, off)
                off += 3
                is_u16 = bool(flags & 0x01)
                has_ext = bool(flags & 0x04)
                has_rt = bool(flags & 0x08)
                rt_runs = 0
                if has_rt:
                    if off + 2 > len(buf):
                        break
                    rt_runs = struct.unpack_from("<H", buf, off)[0]
                    off += 2
                ext_len = 0
                if has_ext:
                    if off + 4 > len(buf):
                        break
                    ext_len = struct.unpack_from("<I", buf, off)[0]
                    off += 4
                byte_len = cch * 2 if is_u16 else cch
                if off + byte_len > len(buf):
                    break
                text = buf[off : off + byte_len].decode("utf-16le" if is_u16 else "latin1", errors="ignore")
                off += byte_len + rt_runs * 4 + ext_len
                sst.append(text)
        elif rec_id == 0x00FD and len(payload) >= 10:  # LABELSST
            r, c, _, idx = struct.unpack_from("<HHHI", payload, 0)
            cells[(r, c)] = sst[idx] if idx < len(sst) else ""
        elif rec_id == 0x0204 and len(payload) >= 9:  # LABEL
            r, c, _, cch = struct.unpack_from("<HHHH", payload, 0)
            is_u16 = bool(payload[8] & 0x01)
            byte_len = cch * 2 if is_u16 else cch
            cells[(r, c)] = payload[9 : 9 + byte_len].decode("utf-16le" if is_u16 else "latin1", errors="ignore")
        elif rec_id == 0x0203 and len(payload) >= 14:  # NUMBER
            r, c, _ = struct.unpack_from("<HHH", payload, 0)
            cells[(r, c)] = struct.unpack_from("<d", payload, 6)[0]
        elif rec_id == 0x027E and len(payload) >= 10:  # RK
            r, c, _, rk = struct.unpack_from("<HHHI", payload, 0)
            if rk & 0x02:
                val = float(struct.unpack("<i", struct.pack("<I", rk))[0] >> 2)
            else:
                val = struct.unpack("<d", struct.pack("<II", 0, rk & 0xFFFFFFFC))[0]
            if rk & 0x01:
                val /= 100.0
            cells[(r, c)] = val

    if not cells:
        return []
    max_r = max(r for r, _ in cells)
    max_c = max(c for _, c in cells)
    return [[cells.get((r, c), "") for c in range(max_c + 1)] for r in range(max_r + 1)]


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

    async def _fetch_csindex_indicator_dividends(self, sym: Symbol) -> dict[date, float]:
        """Fetch recent (~20 trading days) official dividend yield from CSIndex indicator.xls."""
        url = (
            "https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/"
            f"autofile/indicator/{sym.code}indicator.xls"
        )
        try:
            await self.limiter.acquire()
            resp = await self.client.get(url, headers=_CSI_HEADERS)
            if resp.status_code != 200:
                return {}
            rows = _parse_biff8_xls_rows(resp.content)
        except _FETCH_ERRORS as exc:
            logger.debug("CSIndex indicator.xls unavailable for {}: {}", sym.standard, exc)
            return {}

        if len(rows) < 2:
            return {}

        header = [str(h or "") for h in rows[0]]
        dp2_idx = next((i for i, h in enumerate(header) if "D/P2" in h or "股息率2" in h), None)
        dp1_idx = next((i for i, h in enumerate(header) if "D/P1" in h or "股息率1" in h), None)
        if dp2_idx is None and dp1_idx is None:
            return {}

        dividends: dict[date, float] = {}
        for row in rows[1:]:
            if not row:
                continue
            dt = _parse_ts_date(row[0])
            if dt is None:
                continue
            raw_dp = (
                row[dp2_idx] if dp2_idx is not None and dp2_idx < len(row) else None
            )
            dp = _safe_float(raw_dp)
            if dp is None and dp1_idx is not None and dp1_idx < len(row):
                dp = _safe_float(row[dp1_idx])
            if dp is not None and dp >= 0:
                dividends[dt] = round(dp, 2)
        return dividends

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

        div_map = await self._fetch_csindex_indicator_dividends(sym)

        results: list[IndexValuationDaily] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            # CSIndex includes non-trading boundary dates (e.g. Jan 1) with null OHLC.
            if row.get("open") is None and row.get("high") is None and row.get("low") is None:
                continue
            dt = _parse_ts_date(row.get("tradeDate"))
            if dt is None:
                continue
            pe = _safe_float(row.get("peg") or row.get("pe2") or row.get("pe1"))
            pb = _safe_float(row.get("pb"))
            div_y = _safe_float(row.get("dp2") or row.get("dp1"))
            if div_y is None:
                div_y = div_map.get(dt)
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
