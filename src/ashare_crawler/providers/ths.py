"""Tonghuashun (同花顺) industry & concept board and board K-line provider."""

import asyncio
import json
import os
import re
import threading
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

import httpx
from loguru import logger

from ashare_crawler.models.market import (
    AdjustType,
    BoardMember,
    BoardType,
    ConceptBoard,
    IntradayBar,
    KlineBar,
    KlinePeriod,
)
from ashare_crawler.models.symbol import Symbol, is_board_code, normalize_board_code
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    UnsupportedProviderError,
)
from ashare_crawler.providers.cookie_store import CookieStore, extract_cookie_keys, mask_cookie

_CONCEPT_BOARD_RE = re.compile(
    r'href="https?://q\.10jqka\.com\.cn/gn/detail/code/(\d+)/"[^>]*>([^<]+)</a>',
    re.IGNORECASE,
)
_INDUSTRY_BOARD_RE = re.compile(
    r'href="https?://q\.10jqka\.com\.cn/thshy/detail/code/(\d+)/"[^>]*>([^<]+)</a>',
    re.IGNORECASE,
)
_CLID_INPUT_RE = re.compile(r'id="clid"\s+value=["\'](\d{6})["\']', re.IGNORECASE)
_CLID_HEADER_RE = re.compile(r"<h3>[^<]*<span>(88\d{4})</span></h3>", re.IGNORECASE)
_JSONP_RE = re.compile(r"\((\{.*\})\)\s*$", re.DOTALL)

_HTTP_TIMEOUT = 10.0
_RETRYABLE_STATUS_CODES = frozenset({502, 503, 504})
_DEFAULT_MAX_RETRIES = 3
_DEFAULT_RETRY_BACKOFF = 0.5

_THS_PERIOD_MAP: dict[KlinePeriod, str] = {
    KlinePeriod.DAILY: "01",
    KlinePeriod.WEEKLY: "11",
    KlinePeriod.MONTHLY: "21",
}


def _parse_jsonp_payload(text: str) -> dict[str, Any]:
    """Parse a THS JSONP board K-line payload.

    Raises:
        ProviderError: If the payload is not valid JSONP or not a JSON object.
    """
    match = _JSONP_RE.search(text.strip())
    if not match:
        raise ProviderError("THS returned non-JSONP payload for board K-line")
    try:
        payload = json.loads(match.group(1))
    except json.JSONDecodeError as exc:
        raise ProviderError(f"THS returned invalid JSONP payload: {exc}") from exc
    if not isinstance(payload, dict):
        raise ProviderError("THS JSONP payload is not a JSON object")
    return payload


def _parse_ths_bars(
    data_str: str,
    symbol: str,
    period: KlinePeriod,
    source: str,
) -> list[KlineBar]:
    bars: list[KlineBar] = []
    if not data_str:
        return bars
    for item in data_str.split(";"):
        if not item:
            continue
        parts = item.split(",")
        if len(parts) < 6:
            continue
        try:
            trade_dt = datetime.strptime(parts[0].strip(), "%Y%m%d").date()
            open_p = float(parts[1])
            high_p = float(parts[2])
            low_p = float(parts[3])
            close_p = float(parts[4])
            vol = float(parts[5]) if parts[5] else 0.0
            amt = float(parts[6]) if len(parts) > 6 and parts[6] else 0.0
        except (ValueError, IndexError):
            continue
        if close_p <= 0 or open_p <= 0 or high_p <= 0 or low_p <= 0:
            continue
        bars.append(
            KlineBar(
                symbol=symbol,
                period=period,
                adjust=AdjustType.NONE,
                trade_date=trade_dt,
                open=open_p,
                high=high_p,
                low=low_p,
                close=close_p,
                volume=vol,
                amount=amt,
                source=source,
            )
        )
    return bars


def _parse_ths_intraday(
    payload: dict[str, Any],
    data_key: str,
    symbol: str,
    source: str,
) -> list[IntradayBar]:
    """Parse a THS JSONP intraday payload (`v6/time` or `v4/time`).

    Raises:
        ProviderError: If the payload has no data object, or its trade date is not `YYYYMMDD`.
    """
    body = payload.get(data_key)
    if not isinstance(body, dict):
        # Fallback if THS returns a slightly different wrapper key
        for val in payload.values():
            if isinstance(val, dict) and "data" in val:
                body = val
                break
    if not isinstance(body, dict):
        raise ProviderError(f"THS intraday payload missing data object for {symbol}")

    raw_date = str(body.get("date") or "").strip()
    if not raw_date:
        return []
    try:
        trade_dt = datetime.strptime(raw_date, "%Y%m%d").date()
    except ValueError as exc:
        raise ProviderError(f"THS intraday invalid trade date {raw_date!r} for {symbol}") from exc

    pre_raw = body.get("pre")
    prev_close: float | None = None
    if pre_raw not in (None, ""):
        try:
            pre_val = float(pre_raw)
            if pre_val > 0:
                prev_close = pre_val
        except (TypeError, ValueError):
            prev_close = None

    data_str = str(body.get("data") or "")
    if not data_str:
        return []

    bars_by_time: dict[str, IntradayBar] = {}
    for item in data_str.split(";"):
        if not item:
            continue
        parts = item.split(",")
        if len(parts) < 2:
            continue
        hhmm = parts[0].strip()
        if len(hhmm) != 4 or not hhmm.isdigit():
            continue
        trade_time = f"{hhmm[:2]}:{hhmm[2:]}"
        try:
            price = float(parts[1])
        except ValueError:
            continue
        if price <= 0:
            continue

        amount = 0.0
        if len(parts) > 2 and parts[2].strip():
            try:
                amount = float(parts[2])
            except ValueError:
                amount = 0.0

        avg_price: float | None = None
        if len(parts) > 3 and parts[3].strip():
            try:
                avg_val = float(parts[3])
                if avg_val > 0:
                    avg_price = avg_val
            except ValueError:
                avg_price = None

        volume = 0.0
        if len(parts) > 4 and parts[4].strip():
            try:
                volume = float(parts[4])
            except ValueError:
                volume = 0.0

        pct_change: float | None = None
        if prev_close is not None and prev_close > 0:
            pct_change = round((price - prev_close) / prev_close * 100.0, 2)

        bars_by_time[trade_time] = IntradayBar(
            symbol=symbol,
            trade_date=trade_dt,
            trade_time=trade_time,
            price=price,
            avg_price=avg_price,
            prev_close=prev_close,
            volume=volume,
            amount=amount,
            pct_change=pct_change,
            source=source,
        )

    return [bars_by_time[t] for t in sorted(bars_by_time.keys())]


class THSProvider(BaseProvider):
    """Provider for Tonghuashun boards, board K-lines, and stock/board intraday data."""

    name = "ths"
    capabilities = ProviderCapabilities(
        boards=True,
        board_members=True,
        board_kline=True,
        intraday=True,
    )

    def __init__(
        self,
        client: AsyncHttpClient,
        cookie: str | None = None,
        cookie_store: CookieStore | None = None,
        rate_per_sec: float = 4.0,
        max_retries: int = _DEFAULT_MAX_RETRIES,
        retry_backoff: float = _DEFAULT_RETRY_BACKOFF,
        intraday_client: AsyncHttpClient | None = None,
        clid_cache_path: Path | None = None,
        clid_cache_flush_interval: float = 5.0,
    ) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._cookie_store = cookie_store
        self._cookie = cookie
        self._intraday_client = intraday_client
        self.max_retries = max(0, max_retries)
        self.retry_backoff = max(0.0, retry_backoff)
        self._clid_cache_path = clid_cache_path
        self._clid_cache_lock = threading.Lock()
        self._clid_cache: dict[str, str] = self._load_clid_cache()
        self._clid_cache_flush_interval = max(0.0, clid_cache_flush_interval)
        self._clid_cache_saved_at = float("-inf")
        self._clid_cache_flush_timer: threading.Timer | None = None

    def _load_clid_cache(self) -> dict[str, str]:
        """Load persisted concept-code -> 88xxxx clid mappings from disk if available."""
        path = self._clid_cache_path
        if path is None or not path.exists():
            return {}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("Failed to load THS clid cache from {}: {}", path, exc)
            return {}
        if not isinstance(raw, dict):
            return {}
        loaded = {
            str(k).strip(): str(v).strip()
            for k, v in raw.items()
            if isinstance(k, str) and isinstance(v, str) and k.strip() and v.strip()
        }
        if loaded:
            logger.info("Loaded {} THS concept clid mappings from {}", len(loaded), path)
        return loaded

    def _save_clid_cache(self) -> None:
        """Atomically persist the in-memory clid cache to disk when a cache path is configured."""
        path = self._clid_cache_path
        if path is None:
            return
        with self._clid_cache_lock:
            snapshot = dict(self._clid_cache)
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = path.with_suffix(f"{path.suffix}.tmp")
                tmp_path.write_text(
                    json.dumps(snapshot, ensure_ascii=False, sort_keys=True),
                    encoding="utf-8",
                )
                os.replace(tmp_path, path)
            except OSError as exc:
                logger.warning("Failed to persist THS clid cache to {}: {}", path, exc)

    def _schedule_clid_cache_save(self) -> None:
        """Queue a clid cache write, coalescing a burst of resolutions into one write.

        A mapping resolved after a quiet period is written immediately. Resolutions that
        follow within ``clid_cache_flush_interval`` of a write share one trailing write,
        so resolving N new concepts no longer rewrites the whole file N times. While that
        trailing write is pending nothing is written to disk.
        """
        if self._clid_cache_path is None:
            return
        with self._clid_cache_lock:
            if self._clid_cache_flush_timer is not None:
                return
            wait = self._clid_cache_flush_interval - (time.monotonic() - self._clid_cache_saved_at)
            if wait <= 0:
                self._clid_cache_saved_at = time.monotonic()
                write_now = True
            else:
                timer = threading.Timer(wait, self._flush_clid_cache)
                timer.daemon = True
                self._clid_cache_flush_timer = timer
                write_now = False
        if write_now:
            self._save_clid_cache()
        else:
            timer.start()

    def _flush_clid_cache(self) -> None:
        """Write mappings resolved since the last cache write (trailing timer callback)."""
        with self._clid_cache_lock:
            self._clid_cache_flush_timer = None
            self._clid_cache_saved_at = time.monotonic()
        self._save_clid_cache()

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
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Referer": "https://q.10jqka.com.cn/",
        }
        active_cookie = self.cookie
        if active_cookie:
            headers["Cookie"] = active_cookie
        return headers

    async def _get(
        self,
        url: str,
        *,
        client: AsyncHttpClient | None = None,
    ) -> httpx.Response:
        """GET a THS URL with timeout and bounded retries on transient gateway/transport errors.

        Retries only HTTP 502/503/504, timeouts, and transport failures (never 401/403/404).

        Args:
            url: Absolute THS request URL.
            client: Optional HTTP client override; defaults to ``self.client``.

        Raises:
            ProviderError: On timeout or transport-level failure after retries are exhausted.
        """
        http_client = client or self.client
        for attempt in range(self.max_retries + 1):
            await self.limiter.acquire()
            backoff = self.retry_backoff * (2**attempt)
            try:
                resp = await http_client.get(url, headers=self._headers(), timeout=_HTTP_TIMEOUT)
            except httpx.TimeoutException as exc:
                if attempt < self.max_retries:
                    logger.warning(
                        f"THS request timeout, retrying (retry {attempt + 1}/{self.max_retries}, "
                        f"backoff={backoff:.1f}s): {url}"
                    )
                    await asyncio.sleep(backoff)
                    continue
                logger.exception(f"THS request timeout, retries exhausted ({self.max_retries}): {url}")
                raise ProviderError(f"THS request timeout: {url}") from exc
            except httpx.TransportError as exc:
                error_text = f"{type(exc).__name__}: {exc}"
                if attempt < self.max_retries:
                    logger.warning(
                        f"THS transport error, retrying (retry {attempt + 1}/{self.max_retries}, "
                        f"backoff={backoff:.1f}s): {url}: {error_text}"
                    )
                    await asyncio.sleep(backoff)
                    continue
                logger.exception(
                    f"THS transport error, retries exhausted ({self.max_retries}): {url}: {error_text}"
                )
                raise ProviderError(f"THS request failed: {url}: {exc}") from exc

            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                logger.warning(
                    f"THS request got {resp.status_code}, retrying "
                    f"(retry {attempt + 1}/{self.max_retries}, backoff={backoff:.1f}s): {url}"
                )
                await asyncio.sleep(backoff)
                continue
            if resp.status_code in _RETRYABLE_STATUS_CODES:
                logger.exception(
                    f"THS request got {resp.status_code}, retries exhausted ({self.max_retries}): {url}"
                )
            return resp

        # Unreachable at runtime: every branch above returns or raises on the last attempt.
        # Kept so the type checker can prove the function always returns.
        raise ProviderError(f"THS request failed: {url}")

    @staticmethod
    def _ensure_ok(resp: httpx.Response, url: str) -> None:
        """Raise ProviderError for a non-2xx HTTP status not handled by the caller.

        Raises:
            ProviderError: If the response status indicates an HTTP error.
        """
        try:
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise ProviderError(f"THS request failed: {url} ({resp.status_code})") from exc

    async def _fetch_page(self, url: str, pattern: re.Pattern[str], btype: BoardType) -> list[ConceptBoard]:
        resp = await self._get(url)
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked request ({resp.status_code}); set ASHARE_THS_COOKIE")
        self._ensure_ok(resp, url)

        html = resp.content.decode("gbk", errors="replace")
        seen: set[str] = set()
        boards: list[ConceptBoard] = []
        for code, name in pattern.findall(html):
            if code in seen:
                continue
            seen.add(code)
            boards.append(
                ConceptBoard(
                    board_code=f"ths_{code}",
                    board_name=name.strip(),
                    board_type=btype,
                    source=self.name,
                )
            )
        return boards

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        targets = [board_type] if board_type is not None else [BoardType.INDUSTRY, BoardType.CONCEPT]
        boards: list[ConceptBoard] = []
        for btype in targets:
            if btype == BoardType.INDUSTRY:
                boards.extend(
                    await self._fetch_page("https://q.10jqka.com.cn/thshy/", _INDUSTRY_BOARD_RE, btype)
                )
            else:
                boards.extend(
                    await self._fetch_page("https://q.10jqka.com.cn/gn/", _CONCEPT_BOARD_RE, btype)
                )
        if not boards:
            raise ProviderError("THS returned no parsable boards (possible anti-bot page)")
        return boards

    def flush_clid_cache(self) -> None:
        """Persist any pending clid cache write now (e.g. on application shutdown)."""
        timer: threading.Timer | None = None
        with self._clid_cache_lock:
            timer, self._clid_cache_flush_timer = self._clid_cache_flush_timer, None
            self._clid_cache_saved_at = time.monotonic()
        if timer is not None:
            timer.cancel()
        self._save_clid_cache()

    async def fetch_board_members(
        self,
        board_code: str,
        board_type: BoardType = BoardType.CONCEPT,
    ) -> list[BoardMember]:
        """Fetch constituent stocks for a THS industry or concept board (`ths_<code>`).

        Uses THS's blockrank JSONP endpoint (`d2000.js`) so all constituents are
        fetched in a single request without HTML pagination tokens.

        Raises:
            UnsupportedProviderError: If ``board_code`` is not a ``ths_*`` board code.
            AuthRequiredError: If THS blocks the request (401/403).
            ProviderError: On timeout, transport failure, HTTP error, or invalid payload.
        """
        if not is_board_code(board_code):
            raise UnsupportedProviderError(f"THS does not support board code: {board_code}")
        norm_code = normalize_board_code(board_code)
        if not norm_code.startswith("ths_"):
            raise UnsupportedProviderError(f"THS only supports ths_* board codes, got: {board_code}")

        clid = await self._resolve_ths_clid(norm_code[4:])
        url = f"https://d.10jqka.com.cn/v2/blockrank/{clid}/199112/d2000.js"
        resp = await self._get(url)
        if resp.status_code == 404:
            return []
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked board members ({resp.status_code})")
        self._ensure_ok(resp, url)

        payload = _parse_jsonp_payload(resp.text)
        raw_items = payload.get("items")
        if not isinstance(raw_items, list):
            return []

        members: list[BoardMember] = []
        seen: set[str] = set()
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            raw_stock = str(item.get("5") or "").strip()
            if len(raw_stock) != 6 or not raw_stock.isdigit():
                continue
            try:
                sym = Symbol.from_any(raw_stock)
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
                    stock_name=str(item.get("55") or "").strip(),
                    source=self.name,
                )
            )
        return members

    async def _resolve_ths_clid(
        self, raw_code: str, *, client: AsyncHttpClient | None = None
    ) -> str:
        """Resolve a THS board page ID (e.g. `309121`) to its 88xxxx index code (`886071`).

        Args:
            raw_code: THS board page code.
            client: Optional HTTP client override for the detail page request; defaults to
                ``self.client``.

        Raises:
            AuthRequiredError: If THS blocks the concept detail page (401/403).
            ProviderError: If the page is missing, unreachable, or has no resolvable clid.
        """
        if raw_code.startswith("88"):
            return raw_code
        cached = self._clid_cache.get(raw_code)
        if cached:
            return cached

        url = f"https://q.10jqka.com.cn/gn/detail/code/{raw_code}/"
        resp = await self._get(url, client=client)
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked concept detail ({resp.status_code}); set ASHARE_THS_COOKIE")
        if resp.status_code == 404:
            raise ProviderError(f"THS concept detail not found for code {raw_code}")
        self._ensure_ok(resp, url)

        html = resp.content.decode("gbk", errors="replace")
        match = _CLID_INPUT_RE.search(html) or _CLID_HEADER_RE.search(html)
        if not match:
            raise ProviderError(f"Could not resolve THS index code (clid) for concept {raw_code}")
        clid = match.group(1)
        self._clid_cache[raw_code] = clid
        self._schedule_clid_cache_save()
        return clid

    async def _fetch_kline_js(self, clid: str, period_code: str, suffix: str) -> dict[str, Any] | None:
        """Fetch one THS board K-line JS payload (`last` or a year), or None if missing.

        Raises:
            AuthRequiredError: If THS blocks the K-line endpoint (401/403).
            ProviderError: On timeout, transport failure, HTTP error, or invalid JSONP.
        """
        url = f"https://d.10jqka.com.cn/v4/line/bk_{clid}/{period_code}/{suffix}.js"
        resp = await self._get(url)
        if resp.status_code == 404:
            return None
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked board K-line ({resp.status_code})")
        self._ensure_ok(resp, url)
        return _parse_jsonp_payload(resp.text)

    async def fetch_board_kline(
        self,
        board_code: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
    ) -> list[KlineBar]:
        """Fetch unadjusted daily/weekly/monthly K-lines for a THS board (`ths_<code>`).

        Raises:
            UnsupportedProviderError: If ``board_code`` is not a THS board code or ``period`` is unsupported.
            AuthRequiredError: If THS blocks the request (401/403).
            ProviderError: On timeout, transport failure, invalid payload, or missing clid/K-line data.
        """
        if not is_board_code(board_code):
            raise UnsupportedProviderError(f"THS does not support board code: {board_code}")
        norm_code = normalize_board_code(board_code)
        if not norm_code.startswith("ths_"):
            raise UnsupportedProviderError(f"THS only supports ths_* board codes, got: {board_code}")

        period_code = _THS_PERIOD_MAP.get(period)
        if period_code is None:
            raise UnsupportedProviderError(f"THS does not support period: {period}")
        clid = await self._resolve_ths_clid(norm_code[4:])

        last_payload = await self._fetch_kline_js(clid, period_code, "last")
        if last_payload is None:
            raise ProviderError(f"THS board K-line not found for {norm_code} (bk_{clid})")

        by_date: dict[date, KlineBar] = {}
        last_bars = _parse_ths_bars(str(last_payload.get("data") or ""), norm_code, period, self.name)
        for bar in last_bars:
            by_date[bar.trade_date] = bar

        earliest_in_last = min(by_date.keys()) if by_date else None
        total_raw = last_payload.get("total")
        try:
            total_count = int(total_raw) if total_raw is not None else None
        except (TypeError, ValueError):
            total_count = None
        has_all_history = total_count is not None and len(by_date) >= total_count

        if not has_all_history and (earliest_in_last is None or earliest_in_last > start_date):
            year_map = last_payload.get("year")
            if isinstance(year_map, dict) and year_map:
                max_year_needed = earliest_in_last.year if earliest_in_last else end_date.year
                candidate_years = sorted(
                    int(yr)
                    for yr in year_map
                    if str(yr).isdigit() and start_date.year <= int(yr) <= max_year_needed
                )
            else:
                candidate_years = list(range(start_date.year, end_date.year + 1))

            for yr in candidate_years:
                yr_payload = await self._fetch_kline_js(clid, period_code, str(yr))
                if not yr_payload:
                    continue
                for bar in _parse_ths_bars(str(yr_payload.get("data") or ""), norm_code, period, self.name):
                    by_date.setdefault(bar.trade_date, bar)

        result = [b for d, b in by_date.items() if start_date <= d <= end_date]
        result.sort(key=lambda b: b.trade_date)
        return result

    async def fetch_kline(
        self,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        """Fetch K-lines for a THS board code; stock symbols are unsupported.

        Raises:
            UnsupportedProviderError: If ``symbol`` is not a THS board code or ``period`` is unsupported.
            AuthRequiredError: If THS blocks the request (401/403).
            ProviderError: On upstream THS request or payload failures.
        """
        if is_board_code(symbol):
            return await self.fetch_board_kline(symbol, period, start_date, end_date)
        raise UnsupportedProviderError(f"THS does not support stock K-line: {symbol}")

    async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
        """Fetch latest trading-day 1-minute intraday bars for a stock or THS board.

        Raises:
            UnsupportedProviderError: If ``symbol`` is an unsupported board code, an invalid
                symbol, or a symbol whose market suffix disagrees with its 6-digit code.
            AuthRequiredError: If THS blocks the request (401/403).
            ProviderError: On timeout, transport failure, HTTP error, or invalid payload.
        """
        if is_board_code(symbol):
            norm_symbol = normalize_board_code(symbol)
            if not norm_symbol.startswith("ths_"):
                raise UnsupportedProviderError(
                    f"THS intraday only supports stock symbols or ths_* board codes, got: {symbol}"
                )
            clid = await self._resolve_ths_clid(norm_symbol[4:], client=self._intraday_client)
            data_key = f"bk_{clid}"
            url = f"https://d.10jqka.com.cn/v4/time/{data_key}/last.js"
        else:
            try:
                sym = Symbol.from_any(symbol)
                inferred = Symbol.infer_market(sym.code)
            except ValueError as exc:
                raise UnsupportedProviderError(f"Invalid symbol for THS intraday: {symbol}") from exc
            # THS routes by the 6-digit code only, so a caller-supplied market suffix that
            # disagrees with the code would store one security's bars under another symbol.
            if sym.market != inferred:
                raise UnsupportedProviderError(
                    f"Symbol market suffix does not match code for THS intraday: {symbol}"
                )
            norm_symbol = sym.standard
            data_key = f"hs_{sym.code}"
            url = f"https://d.10jqka.com.cn/v6/time/{data_key}/last.js"

        resp = await self._get(url, client=self._intraday_client)
        if resp.status_code == 404:
            return []
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked intraday request ({resp.status_code})")
        self._ensure_ok(resp, url)
        payload = _parse_jsonp_payload(resp.text)
        return _parse_ths_intraday(payload, data_key, norm_symbol, self.name)
