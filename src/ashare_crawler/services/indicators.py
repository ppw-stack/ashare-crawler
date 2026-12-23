"""Local technical indicator calculations (MACD, KDJ, RSI, BOLL) over K-line bars."""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from datetime import date
from typing import Any

from ashare_crawler.models.market import KlineBar

SUPPORTED_INDICATORS: tuple[str, ...] = ("macd", "kdj", "rsi", "boll")
INDICATOR_WARMUP_BARS: int = 200
INDICATOR_COLUMNS: dict[str, tuple[str, ...]] = {
    "macd": ("macd_dif", "macd_dea", "macd_hist"),
    "kdj": ("kdj_k", "kdj_d", "kdj_j"),
    "rsi": ("rsi6", "rsi12", "rsi24"),
    "boll": ("boll_upper", "boll_mid", "boll_lower"),
}
ALL_INDICATOR_COLUMNS: tuple[str, ...] = tuple(
    col for name in SUPPORTED_INDICATORS for col in INDICATOR_COLUMNS[name]
)


def parse_indicators_param(raw: str | None) -> list[str]:
    """Parse and validate a comma-separated ``indicators`` query parameter.

    Raises:
        ValueError: If an unknown indicator name is supplied.
    """
    if not raw or not raw.strip():
        return []
    result: list[str] = []
    seen: set[str] = set()
    for token in raw.split(","):
        name = token.strip().lower()
        if not name:
            continue
        if name not in SUPPORTED_INDICATORS:
            allowed = ", ".join(SUPPORTED_INDICATORS)
            raise ValueError(f"Unsupported indicator: {name!r}; expected one of: {allowed}")
        if name not in seen:
            seen.add(name)
            result.append(name)
    return result


def _compute_macd(closes: Sequence[float]) -> list[dict[str, float | None]]:
    """Standard A-share MACD(12, 26, 9) with HIST = 2 * (DIF - DEA)."""
    if not closes:
        return []
    alpha12 = 2.0 / 13.0
    alpha26 = 2.0 / 27.0
    alpha9 = 2.0 / 10.0

    ema12 = closes[0]
    ema26 = closes[0]
    dea = 0.0
    out: list[dict[str, float | None]] = []
    for idx, close in enumerate(closes):
        if idx > 0:
            ema12 = alpha12 * close + (1.0 - alpha12) * ema12
            ema26 = alpha26 * close + (1.0 - alpha26) * ema26
        dif = ema12 - ema26
        dea = dif if idx == 0 else alpha9 * dif + (1.0 - alpha9) * dea
        hist = 2.0 * (dif - dea)
        out.append(
            {
                "macd_dif": round(dif, 4),
                "macd_dea": round(dea, 4),
                "macd_hist": round(hist, 4),
            }
        )
    return out


def _compute_kdj(
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    period: int = 9,
) -> list[dict[str, float | None]]:
    """Standard A-share KDJ(9, 3, 3) using 1/3 SMA smoothing seeded at 50."""
    if not closes:
        return []
    k_val = 50.0
    d_val = 50.0
    out: list[dict[str, float | None]] = []
    for idx, close in enumerate(closes):
        win_start = max(0, idx - period + 1)
        hhv = max(highs[win_start : idx + 1])
        llv = min(lows[win_start : idx + 1])
        rsv = 50.0 if hhv == llv else (close - llv) / (hhv - llv) * 100.0
        k_val = (2.0 * k_val + rsv) / 3.0
        d_val = (2.0 * d_val + k_val) / 3.0
        j_val = 3.0 * k_val - 2.0 * d_val
        out.append(
            {
                "kdj_k": round(k_val, 2),
                "kdj_d": round(d_val, 2),
                "kdj_j": round(j_val, 2),
            }
        )
    return out


def _compute_rsi(
    closes: Sequence[float],
    periods: tuple[int, ...] = (6, 12, 24),
) -> list[dict[str, float | None]]:
    """Standard A-share RSI(6, 12, 24) using Wilder/SMA(N, 1) smoothing."""
    n = len(closes)
    if n == 0:
        return []
    out: list[dict[str, float | None]] = [{} for _ in range(n)]
    for p in periods:
        key = f"rsi{p}"
        out[0][key] = None
        avg_up = 0.0
        avg_down = 0.0
        for idx in range(1, n):
            diff = closes[idx] - closes[idx - 1]
            up = diff if diff > 0.0 else 0.0
            down = -diff if diff < 0.0 else 0.0
            if idx == 1:
                avg_up = up
                avg_down = down
            else:
                avg_up = (up + (p - 1) * avg_up) / p
                avg_down = (down + (p - 1) * avg_down) / p
            denom = avg_up + avg_down
            rsi = 50.0 if denom == 0.0 else (avg_up / denom) * 100.0
            out[idx][key] = round(rsi, 2)
    return out


def _compute_boll(
    closes: Sequence[float],
    period: int = 20,
    num_std: float = 2.0,
) -> list[dict[str, float | None]]:
    """Bollinger Bands BOLL(20, 2) using population standard deviation."""
    n = len(closes)
    if n == 0:
        return []
    out: list[dict[str, float | None]] = []
    for idx in range(n):
        if idx + 1 < period:
            out.append({"boll_upper": None, "boll_mid": None, "boll_lower": None})
            continue
        window = closes[idx - period + 1 : idx + 1]
        mid = sum(window) / period
        variance = sum((c - mid) ** 2 for c in window) / period
        std = math.sqrt(variance)
        out.append(
            {
                "boll_upper": round(mid + num_std * std, 4),
                "boll_mid": round(mid, 4),
                "boll_lower": round(mid - num_std * std, 4),
            }
        )
    return out


def compute_indicators_from_series(
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    requested: Iterable[str],
) -> list[dict[str, float | None]]:
    """Compute requested technical indicators aligned 1-to-1 with chronological OHLC series."""
    names = [n.strip().lower() for n in requested if n.strip()]
    count = len(closes)
    merged: list[dict[str, float | None]] = [{} for _ in range(count)]
    if count == 0 or not names:
        return merged

    if "macd" in names:
        for dst, src in zip(merged, _compute_macd(closes), strict=True):
            dst.update(src)
    if "kdj" in names:
        for dst, src in zip(merged, _compute_kdj(highs, lows, closes), strict=True):
            dst.update(src)
    if "rsi" in names:
        for dst, src in zip(merged, _compute_rsi(closes), strict=True):
            dst.update(src)
    if "boll" in names:
        for dst, src in zip(merged, _compute_boll(closes), strict=True):
            dst.update(src)

    return merged


def compute_indicators(
    bars: Sequence[KlineBar],
    requested: Iterable[str],
) -> list[dict[str, float | None]]:
    """Compute requested technical indicators aligned 1-to-1 with chronological ``bars``."""
    if not bars:
        return []
    closes = [float(b.close) for b in bars]
    highs = [float(b.high) for b in bars]
    lows = [float(b.low) for b in bars]
    return compute_indicators_from_series(highs, lows, closes, requested)


def build_indicator_rows_from_series(
    symbol: str,
    period: str,
    adjust: str,
    trade_dates: Sequence[date],
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
) -> list[dict[str, Any]]:
    """Build full Parquet indicator rows (all supported indicators) for one chronological series."""
    if not trade_dates:
        return []
    computed = compute_indicators_from_series(highs, lows, closes, SUPPORTED_INDICATORS)
    return [
        {
            "symbol": symbol,
            "period": period,
            "adjust": adjust,
            "trade_date": dt,
            **vals,
        }
        for dt, vals in zip(trade_dates, computed, strict=True)
    ]
