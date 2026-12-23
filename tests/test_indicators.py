"""Unit tests for local technical indicator calculations (MACD, KDJ, RSI, BOLL)."""

from datetime import date, timedelta

import pytest

from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod
from ashare_crawler.services.indicators import (
    compute_indicators,
    parse_indicators_param,
)


def _make_bars(closes: list[float]) -> list[KlineBar]:
    start = date(2026, 1, 1)
    return [
        KlineBar(
            symbol="600519.SH",
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            trade_date=start + timedelta(days=i),
            open=c,
            high=c + 1.0,
            low=c - 1.0,
            close=c,
            volume=1000.0,
            amount=1000.0 * c,
            source="eastmoney",
        )
        for i, c in enumerate(closes)
    ]


def test_parse_indicators_param_dedup_and_validation():
    """Empty input yields no indicators; names are lowercased and deduplicated; unknown names raise."""
    assert parse_indicators_param(None) == []
    assert parse_indicators_param("  ") == []
    assert parse_indicators_param("MACD, kdj , macd, BOLL, rsi") == ["macd", "kdj", "boll", "rsi"]
    with pytest.raises(ValueError, match="Unsupported indicator"):
        parse_indicators_param("macd,unknown")


def test_compute_indicators_macd_kdj_rsi_boll_values():
    """MACD, KDJ, RSI and BOLL on a steadily rising series, including BOLL's 20-bar minimum."""
    # 30 steadily rising bars so directional properties are deterministic
    bars = _make_bars([10.0 + i * 0.5 for i in range(30)])
    rows = compute_indicators(bars, ["macd", "kdj", "rsi", "boll"])
    assert len(rows) == 30

    # First bar: MACD starts at 0; RSI is None; BOLL needs 20 bars
    assert rows[0]["macd_dif"] == 0.0
    assert rows[0]["macd_dea"] == 0.0
    assert rows[0]["macd_hist"] == 0.0
    assert rows[0]["rsi6"] is None
    assert rows[0]["boll_mid"] is None
    assert rows[18]["boll_mid"] is None

    # 20th bar (index 19) is the first BOLL bar: upper > mid > lower
    assert rows[19]["boll_mid"] is not None
    assert rows[19]["boll_upper"] > rows[19]["boll_mid"] > rows[19]["boll_lower"]  # type: ignore[operator]

    # Last bar of a monotonic uptrend: DIF > 0, RSI == 100, KDJ high (> 70)
    last = rows[-1]
    assert last["macd_dif"] is not None and last["macd_dif"] > 0
    assert last["macd_dea"] is not None and last["macd_dea"] > 0
    assert last["rsi6"] == 100.0
    assert last["rsi12"] == 100.0
    assert last["rsi24"] == 100.0
    assert last["kdj_k"] is not None and last["kdj_k"] > 70.0
    assert last["kdj_d"] is not None and last["kdj_d"] > 70.0


def test_compute_indicators_flat_series_avoids_zero_division():
    """A flat series (high == low) does not divide by zero and yields neutral indicator values."""
    bars = _make_bars([10.0] * 25)
    for b in bars:
        b.high = 10.0
        b.low = 10.0
    rows = compute_indicators(bars, ["macd", "kdj", "rsi", "boll"])
    last = rows[-1]
    assert last["macd_dif"] == 0.0
    assert last["kdj_k"] == 50.0
    assert last["kdj_d"] == 50.0
    assert last["kdj_j"] == 50.0
    assert last["rsi6"] == 50.0
    assert last["boll_upper"] == 10.0
    assert last["boll_mid"] == 10.0
    assert last["boll_lower"] == 10.0
