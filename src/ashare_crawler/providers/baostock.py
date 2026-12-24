"""BaoStock (证券宝) open-source historical data provider."""

import asyncio
import socket
import threading
import zlib
from datetime import UTC, date, datetime
from typing import Any

from loguru import logger

from ashare_crawler.models.market import (
    AdjFactor,
    AdjustType,
    KlineBar,
    KlinePeriod,
    StockInfo,
)
from ashare_crawler.models.symbol import Market, Symbol
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    UnsupportedProviderError,
)

_BS_PERIOD_MAP = {
    KlinePeriod.DAILY: "d",
    KlinePeriod.WEEKLY: "w",
    KlinePeriod.MONTHLY: "m",
}

# BaoStock adjustflag: 1=后复权(HFQ), 2=前复权(QFQ), 3=不复权(NONE)
_BS_ADJUST_MAP = {
    AdjustType.HFQ: "1",
    AdjustType.QFQ: "2",
    AdjustType.NONE: "3",
}

# BaoStock uses a process-global socket connection; serialize all calls across threads.
_BS_LOCK = threading.Lock()
_SOCKET_PATCH_INSTALLED = False
_SOCKET_TIMEOUT_SEC = 15.0
_EOF_MARKER = b"<![CDATA[]]>\n"


def _close_baostock_socket() -> None:
    """Close and clear BaoStock's process-global socket if present."""
    try:
        import baostock.common.context as bs_context
    except ImportError:
        return
    sock = getattr(bs_context, "default_socket", None)
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass
        bs_context.default_socket = None


def _install_safe_socket_patch(timeout: float) -> None:
    """Patch baostock.util.socketutil to enforce socket timeouts and handle EOF safely.

    Upstream baostock creates blocking TCP sockets with no timeout and loops forever
    on empty ``recv()`` (EOF) in ``send_msg()``, spinning at 100% CPU while holding
    ``_BS_LOCK``. This patch fixes both issues and resets the broken socket so the
    next call reconnects cleanly.
    """
    global _SOCKET_PATCH_INSTALLED, _SOCKET_TIMEOUT_SEC
    _SOCKET_TIMEOUT_SEC = max(1.0, float(timeout))
    if _SOCKET_PATCH_INSTALLED:
        return

    import baostock.common.contants as cons
    import baostock.common.context as bs_context
    import baostock.util.socketutil as socketutil

    def _safe_connect(self: Any = None, api_key: str | None = None) -> None:
        # Upstream baostock 0.9.4 calls SocketUtil().connect(api_key) on an
        # instance; also accept a class-level SocketUtil.connect(api_key) call
        # where the API key arrives as the first positional argument.
        if api_key is None and isinstance(self, str):
            api_key = self
        if not isinstance(api_key, str):
            raise TypeError("BaoStock SocketUtil.connect() requires an api_key string")
        _close_baostock_socket()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(_SOCKET_TIMEOUT_SEC)
        try:
            host = cons.BAOSTOCK_VIP_SERVER_IP if api_key.startswith("bs-") else cons.BAOSTOCK_SERVER_IP
            sock.connect((host, cons.BAOSTOCK_SERVER_PORT))
        except OSError as exc:
            try:
                sock.close()
            except OSError:
                pass
            bs_context.default_socket = None
            logger.warning(f"BaoStock socket connect failed: {exc}")
            raise ProviderError(f"BaoStock socket connect failed: {exc}") from exc
        bs_context.default_socket = sock

    def _safe_send_msg(msg: str) -> str | None:
        default_socket = getattr(bs_context, "default_socket", None)
        if default_socket is None:
            return None
        try:
            default_socket.settimeout(_SOCKET_TIMEOUT_SEC)
            default_socket.sendall((msg + "\n").encode("utf-8"))

            chunks: list[bytes] = []
            tail = b""
            while True:
                # Reset the timeout per recv so slow but progressing responses can finish.
                default_socket.settimeout(_SOCKET_TIMEOUT_SEC)
                recv = default_socket.recv(8192)
                if not recv:
                    raise ConnectionError("BaoStock server closed connection (EOF)")
                chunks.append(recv)
                tail = (tail + recv)[-len(_EOF_MARKER) :]
                if tail == _EOF_MARKER:
                    break

            receive = b"".join(chunks)
            head_bytes = receive[: cons.MESSAGE_HEADER_LENGTH]
            head_str = head_bytes.decode("utf-8")
            head_arr = head_str.split(cons.MESSAGE_SPLIT)
            if head_arr[1] in cons.COMPRESSED_MESSAGE_TYPE_TUPLE:
                head_inner_length = int(head_arr[2])
                body_str = zlib.decompress(
                    receive[cons.MESSAGE_HEADER_LENGTH : cons.MESSAGE_HEADER_LENGTH + head_inner_length]
                ).decode("utf-8")
                return head_str + body_str
            return receive.decode("utf-8")
        except (OSError, ValueError, IndexError, zlib.error) as exc:
            logger.warning(f"BaoStock socket send/recv failed, resetting connection: {exc}")
            _close_baostock_socket()
            return None

    socketutil.SocketUtil.connect = _safe_connect
    socketutil.send_msg = _safe_send_msg
    _SOCKET_PATCH_INSTALLED = True


def _opt_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _opt_date(val: Any) -> date | None:
    if not val:
        return None
    text = str(val).strip()[:10]
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


class BaoStockProvider(BaseProvider):
    """BaoStock adapter for stock list, historical K-lines, and adjustment factors."""

    name = "baostock"
    capabilities = ProviderCapabilities(
        stock_list=True,
        kline=True,
        adj_factor=True,
    )

    def __init__(
        self,
        client: AsyncHttpClient,
        rate_per_sec: float = 4.0,
        timeout: float = 15.0,
        bs_module: Any | None = None,
    ) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self._timeout = timeout
        self._bs = bs_module
        self._is_real_bs = bs_module is None
        self._logged_in = False

    def _get_bs(self) -> Any:
        if self._bs is None:
            try:
                import baostock as bs
            except ImportError as exc:
                raise ProviderError("baostock package is not installed") from exc
            _install_safe_socket_patch(self._timeout)
            self._bs = bs
        return self._bs

    def _reset_session_sync(self) -> None:
        self._logged_in = False
        if self._is_real_bs:
            _close_baostock_socket()

    def _ensure_login_sync(self, bs: Any, force: bool = False) -> None:
        if self._logged_in and not force:
            return
        if force:
            self._reset_session_sync()
        res = bs.login()
        if str(getattr(res, "error_code", "")) != "0":
            self._reset_session_sync()
            raise ProviderError(
                f"BaoStock login failed ({getattr(res, 'error_code', '')}): {getattr(res, 'error_msg', '')}"
            )
        self._logged_in = True

    def _run_query_once_sync(self, bs: Any, query_fn: Any) -> list[dict[str, str]]:
        rs = query_fn(bs)
        if str(getattr(rs, "error_code", "")) != "0":
            raise ProviderError(
                f"BaoStock query failed ({getattr(rs, 'error_code', '')}): {getattr(rs, 'error_msg', '')}"
            )
        fields: list[str] = list(getattr(rs, "fields", []) or [])
        rows: list[dict[str, str]] = []
        while rs.next():
            row_vals = rs.get_row_data()
            rows.append(dict(zip(fields, row_vals, strict=False)))
        if str(getattr(rs, "error_code", "0")) != "0":
            raise ProviderError(
                f"BaoStock pagination failed ({getattr(rs, 'error_code', '')}): {getattr(rs, 'error_msg', '')}"
            )
        return rows

    def _collect_result_sync(self, query_fn: Any) -> list[dict[str, str]]:
        """Execute a synchronous BaoStock query under the global lock with auto-relogin."""
        bs = self._get_bs()
        with _BS_LOCK:
            try:
                self._ensure_login_sync(bs)
                return self._run_query_once_sync(bs, query_fn)
            except (ProviderError, OSError, ValueError, IndexError, zlib.error):
                # Session/socket may have dropped or connect may have failed; reset and retry once.
                try:
                    self._ensure_login_sync(bs, force=True)
                    return self._run_query_once_sync(bs, query_fn)
                except ProviderError:
                    self._reset_session_sync()
                    raise
                except (OSError, ValueError, IndexError, zlib.error) as exc:
                    self._reset_session_sync()
                    raise ProviderError(f"BaoStock query failed after reconnect: {exc}") from exc

    def close(self) -> None:
        """Logout from BaoStock if currently logged in."""
        if not self._logged_in or self._bs is None:
            return
        with _BS_LOCK:
            try:
                self._bs.logout()
            finally:
                self._reset_session_sync()

    async def fetch_stock_list(self) -> list[StockInfo]:
        await self.limiter.acquire()
        rows = await asyncio.to_thread(
            self._collect_result_sync,
            lambda bs: bs.query_stock_basic(),
        )
        stocks: list[StockInfo] = []
        seen: set[str] = set()
        for item in rows:
            # type == "1": equity stock; status == "1": currently listed
            if str(item.get("type", "")).strip() != "1":
                continue
            if str(item.get("status", "")).strip() != "1":
                continue
            out_dt = _opt_date(item.get("outDate"))
            if out_dt is not None and out_dt <= datetime.now(UTC).date():
                continue
            raw_code = str(item.get("code", "")).strip()
            if not raw_code:
                continue
            try:
                sym = Symbol.from_any(raw_code)
            except ValueError:
                continue
            if sym.standard in seen:
                continue
            seen.add(sym.standard)
            stocks.append(
                StockInfo(
                    symbol=sym.standard,
                    code=sym.code,
                    name=str(item.get("code_name", "")).strip(),
                    market=sym.market.value,
                    list_date=_opt_date(item.get("ipoDate")),
                    status="listed",
                    source=self.name,
                )
            )
        if not stocks:
            raise ProviderError("BaoStock returned empty stock list")
        return stocks

    async def fetch_kline(
        self,
        symbol: str,
        period: KlinePeriod,
        start_date: date,
        end_date: date,
        adjust: AdjustType = AdjustType.QFQ,
    ) -> list[KlineBar]:
        sym = Symbol.from_any(symbol)
        if sym.market == Market.BJ:
            raise UnsupportedProviderError(f"BaoStock does not support BJ symbol: {sym.standard}")

        freq = _BS_PERIOD_MAP[period]
        adjustflag = _BS_ADJUST_MAP[adjust]
        fields = (
            "date,open,high,low,close,volume,amount,turn,pctChg"
            if period == KlinePeriod.DAILY
            else "date,open,high,low,close,volume,amount,turn"
        )

        await self.limiter.acquire()
        rows = await asyncio.to_thread(
            self._collect_result_sync,
            lambda bs: bs.query_history_k_data_plus(
                code=sym.to_baostock(),
                fields=fields,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                frequency=freq,
                adjustflag=adjustflag,
            ),
        )

        bars: list[KlineBar] = []
        for item in rows:
            dt = _opt_date(item.get("date"))
            open_p = _opt_float(item.get("open"))
            high_p = _opt_float(item.get("high"))
            low_p = _opt_float(item.get("low"))
            close_p = _opt_float(item.get("close"))
            if dt is None or open_p is None or high_p is None or low_p is None or close_p is None:
                continue
            raw_vol = _opt_float(item.get("volume")) or 0.0
            bars.append(
                KlineBar(
                    symbol=sym.standard,
                    period=period,
                    adjust=adjust,
                    trade_date=dt,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    volume=raw_vol / 100.0,  # shares -> lots
                    amount=_opt_float(item.get("amount")) or 0.0,
                    pct_change=_opt_float(item.get("pctChg")),
                    turnover_rate=_opt_float(item.get("turn")),
                    source=self.name,
                )
            )
        return bars

    async def fetch_adj_factor(self, symbol: str) -> list[AdjFactor]:
        sym = Symbol.from_any(symbol)
        if sym.market == Market.BJ:
            raise UnsupportedProviderError(f"BaoStock does not support BJ symbol: {sym.standard}")

        await self.limiter.acquire()
        rows = await asyncio.to_thread(
            self._collect_result_sync,
            lambda bs: bs.query_adjust_factor(
                code=sym.to_baostock(),
                start_date="1990-01-01",
                end_date=date.today().isoformat(),
            ),
        )

        factors: list[AdjFactor] = []
        for item in rows:
            ex_dt = _opt_date(item.get("dividOperateDate"))
            if ex_dt is None:
                continue
            qfq = _opt_float(item.get("foreAdjustFactor"))
            hfq = _opt_float(item.get("backAdjustFactor"))
            factors.append(
                AdjFactor(
                    symbol=sym.standard,
                    ex_date=ex_dt,
                    qfq_factor=round(qfq, 6) if qfq is not None else 1.0,
                    hfq_factor=round(hfq, 6) if hfq is not None else 1.0,
                    source=self.name,
                )
            )
        return factors
