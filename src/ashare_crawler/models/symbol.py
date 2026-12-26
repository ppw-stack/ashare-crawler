"""Stock symbol normalization across data platforms."""

import re
from dataclasses import dataclass
from enum import StrEnum


class Market(StrEnum):
    """Supported stock exchanges."""

    SH = "SH"  # Shanghai Stock Exchange
    SZ = "SZ"  # Shenzhen Stock Exchange
    BJ = "BJ"  # Beijing Stock Exchange


_EXCHANGE_BY_PREFIX = (
    (("60", "68", "90"), Market.SH),
    (("00", "30", "20", "39"), Market.SZ),
    (("43", "83", "87", "88", "89", "92"), Market.BJ),
)

_CLEAN_RE = re.compile(r"^(?:(SH|SZ|BJ)[._]?|([012])\.|)?(\d{6})(?:[._]?(SH|SZ|BJ))?$", re.IGNORECASE)
_BOARD_CODE_RE = re.compile(r"^(?:90\.)?(BK\d{4,})$", re.IGNORECASE)
_THS_BOARD_CODE_RE = re.compile(r"^(?:ths_|bk_)(\d{6})$", re.IGNORECASE)
_TDX_BOARD_CODE_RE = re.compile(r"^tdx_(\d{6})$", re.IGNORECASE)


def is_board_code(raw: str) -> bool:
    """Return True if raw represents an Eastmoney (`BK0477`), THS (`ths_881155`), or TDX (`tdx_880515`) board code."""
    text = raw.strip()
    return bool(
        _BOARD_CODE_RE.match(text)
        or _THS_BOARD_CODE_RE.match(text)
        or _TDX_BOARD_CODE_RE.match(text)
    )


def is_index_symbol(raw: str) -> bool:
    """Return True if raw represents an A-share market index (`000xxx.SH`, `399xxx.SZ`, `899xxx.BJ`).

    Index codes are told apart from individual stocks by their full 3-digit prefix within each exchange,
    not by a disjoint 2-digit prefix: SH indices use `000xxx` (stocks use `60/68/90`), SZ indices use
    `399xxx` (stocks use `00/20/30`), and BJ indices use `899xxx` (stocks use `43/83/87/88/89/92`, so
    `89` alone is not decisive: only `899xxx` is treated as an index).
    """
    text = raw.strip()
    if not text or is_board_code(text):
        return False
    try:
        sym = Symbol.from_any(text)
    except ValueError:
        return False
    return (
        (sym.market == Market.SH and sym.code.startswith("000"))
        or (sym.market == Market.SZ and sym.code.startswith("399"))
        or (sym.market == Market.BJ and sym.code.startswith("899"))
    )


def normalize_board_code(raw: str) -> str:
    """Normalize board code (`BK0477`, `90.BK0477`, `ths_881155`, `bk_881155`, `tdx_880515`) to canonical form.

    Raises:
        ValueError: If ``raw`` is not a recognized Eastmoney, THS, or TDX board code.
    """
    text = raw.strip()
    match = _BOARD_CODE_RE.match(text)
    if match:
        return match.group(1).upper()
    ths_match = _THS_BOARD_CODE_RE.match(text)
    if ths_match:
        return f"ths_{ths_match.group(1)}"
    tdx_match = _TDX_BOARD_CODE_RE.match(text)
    if tdx_match:
        return f"tdx_{tdx_match.group(1)}"
    raise ValueError(f"Unrecognized board code: {raw!r}")


def normalize_kline_symbol(raw: str) -> str:
    """Normalize either a stock symbol (`600519.SH`) or a board code (`BK0477`)."""
    if is_board_code(raw):
        return normalize_board_code(raw)
    return Symbol.from_any(raw).standard


@dataclass(frozen=True, slots=True)
class Symbol:
    """Normalized stock symbol (`<code>.<MARKET>`, e.g. `600519.SH`)."""

    code: str
    market: Market

    @property
    def standard(self) -> str:
        """Return canonical format `600519.SH`."""
        return f"{self.code}.{self.market.value}"

    def __str__(self) -> str:
        return self.standard

    @classmethod
    def infer_market(cls, code: str) -> Market:
        """Infer exchange from 6-digit stock code."""
        if len(code) != 6 or not code.isdigit():
            raise ValueError(f"Invalid 6-digit stock code: {code!r}")
        for prefixes, market in _EXCHANGE_BY_PREFIX:
            if code.startswith(prefixes):
                return market
        raise ValueError(f"Cannot infer market for code: {code!r}")

    @classmethod
    def from_any(cls, raw: str) -> "Symbol":
        """Parse symbols from `600519.SH`, `sh600519`, `1.600519`, or `600519`."""
        text = raw.strip()
        match = _CLEAN_RE.match(text)
        if not match:
            raise ValueError(f"Unrecognized symbol format: {raw!r}")

        prefix_mkt, em_mkt, code, suffix_mkt = match.groups()
        if prefix_mkt:
            market = Market(prefix_mkt.upper())
        elif suffix_mkt:
            market = Market(suffix_mkt.upper())
        elif em_mkt is not None:
            # Eastmoney secid: 1=SH, 0=SZ/BJ (some BJ codes use 0.)
            market = Market.SH if em_mkt == "1" else cls.infer_market(code)
        else:
            market = cls.infer_market(code)
        return cls(code=code, market=market)

    def to_eastmoney(self) -> str:
        """Return Eastmoney secid format (`1.600519` for SH, `0.000001` for SZ/BJ)."""
        prefix = "1" if self.market == Market.SH else "0"
        return f"{prefix}.{self.code}"

    def to_sina(self) -> str:
        """Return Sina format (`sh600519`, `sz000001`, `bj830799`)."""
        return f"{self.market.value.lower()}{self.code}"

    def to_tencent(self) -> str:
        """Return Tencent format (`sh600519`, `sz000001`, `bj830799`)."""
        return self.to_sina()

    def to_xueqiu(self) -> str:
        """Return Xueqiu format (`SH600519`, `SZ000001`, `BJ830799`)."""
        return f"{self.market.value}{self.code}"

    def to_baostock(self) -> str:
        """Return BaoStock format (`sh.600519`, `sz.000001`)."""
        return f"{self.market.value.lower()}.{self.code}"
