"""Local chip distribution (CYQ) calculator based on daily K-lines and turnover rate.

Implements the EastMoney-style triangular distribution + turnover-rate exponential
decay model directly over locally stored daily K-line bars (no external API calls).
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date
from typing import Any

import numpy as np

from ashare_crawler.models.market import (
    AdjustType,
    CyqBin,
    CyqDataQuality,
    CyqRecord,
    CyqResult,
    CyqSummary,
    KlineBar,
)

DEFAULT_CYQ_WINDOW = 210
DEFAULT_CYQ_BINS = 150
DEFAULT_CYQ_DECAY = 1.0


def _quantile_price(
    prices: list[float],
    cdf: list[float],
    target: float,
) -> float:
    """Linearly interpolate the price at cumulative probability ``target`` in [0, 1]."""
    if not prices:
        return 0.0
    if target <= 0.0:
        return prices[0]
    if target >= cdf[-1]:
        return prices[-1]

    lo = 0
    hi = len(cdf) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if cdf[mid] < target:
            lo = mid + 1
        else:
            hi = mid

    if lo == 0:
        return prices[0]

    prev_c = cdf[lo - 1]
    curr_c = cdf[lo]
    if curr_c <= prev_c:
        return prices[lo]
    ratio = (target - prev_c) / (curr_c - prev_c)
    return prices[lo - 1] + ratio * (prices[lo] - prices[lo - 1])


def _benefit_ratio(
    prices: list[float],
    weights: list[float],
    total: float,
    close: float,
) -> float:
    """Compute share of chips held at or below ``close``."""
    if total <= 0.0 or not prices:
        return 0.0
    if close < prices[0]:
        return 0.0
    if close >= prices[-1]:
        return 1.0

    below = 0.0
    for idx, price in enumerate(prices):
        if price <= close:
            below += weights[idx]
        else:
            # Interpolate fractional share inside the straddling bucket
            if idx > 0 and prices[idx] > prices[idx - 1]:
                frac = (close - prices[idx - 1]) / (prices[idx] - prices[idx - 1])
                below += weights[idx] * max(0.0, min(1.0, frac))
            break
    return max(0.0, min(1.0, below / total))


def _data_quality(bars: Sequence[KlineBar]) -> CyqDataQuality:
    """Summarize turnover coverage of ``bars``."""
    total_input = len(bars)
    valid_tr = sum(1 for b in bars if b.turnover_rate is not None and b.turnover_rate > 0.0)
    return CyqDataQuality(
        total_input_bars=total_input,
        valid_turnover_bars=valid_tr,
        missing_turnover_bars=total_input - valid_tr,
        turnover_coverage=round(valid_tr / total_input, 4) if total_input > 0 else 0.0,
    )


def _compute_single_day(
    window_bars: Sequence[KlineBar],
    *,
    bins: int,
    decay: float,
) -> tuple[CyqSummary | None, list[CyqBin]]:
    """Compute CYQ metrics and price distribution for the last bar of ``window_bars``."""
    if not window_bars:
        return None, []

    valid_highs = [b.high for b in window_bars if b.high > 0]
    valid_lows = [b.low for b in window_bars if b.low > 0]
    if not valid_highs or not valid_lows:
        return None, []

    max_price = max(valid_highs)
    min_price = min(valid_lows)
    if max_price < min_price:
        return None, []

    if math.isclose(max_price, min_price, rel_tol=0.0, abs_tol=1e-9):
        step = 0.01
        prices = [min_price]
        xdata = [0.0]
        n_bins = 1
    else:
        n_bins = max(2, bins)
        step = max(0.01, (max_price - min_price) / (n_bins - 1))
        # Re-align grid size when step was clamped to 0.01
        n_bins = max(2, int(math.ceil((max_price - min_price) / step)) + 1)
        prices = [min_price + i * step for i in range(n_bins)]
        xdata = [0.0] * n_bins

    # Walk newest to oldest. A bar's chips are worth ``turnover * decay_factor``, where the
    # factor is the product of the retain ratios of every newer bar in the window. Folding the
    # decay into this per-bar factor avoids multiplying the whole grid once per bar.
    decay_factor = 1.0
    for bar in reversed(window_bars):
        raw_tr = bar.turnover_rate
        if raw_tr is None or raw_tr <= 0.0:
            continue

        turnover = min(1.0, raw_tr / 100.0)
        chip_weight = turnover * decay_factor
        decay_factor *= max(0.0, 1.0 - turnover * decay)

        low = max(min_price, bar.low)
        high = min(max_price, bar.high)
        if high < low:
            low, high = high, low

        avg = (bar.open + bar.high + bar.low + bar.close) / 4.0
        avg = max(low, min(high, avg))

        if n_bins == 1 or math.isclose(high, low, rel_tol=0.0, abs_tol=1e-9):
            idx = int(round((avg - min_price) / step))
            idx = max(0, min(n_bins - 1, idx))
            xdata[idx] += chip_weight
            continue

        low_idx = max(0, min(n_bins - 1, int(math.floor((low - min_price) / step))))
        high_idx = max(0, min(n_bins - 1, int(math.ceil((high - min_price) / step))))

        if low_idx == high_idx:
            xdata[low_idx] += chip_weight
            continue

        # Triangular density peaking at `avg` over [low, high], normalized to sum == turnover
        left_span = max(avg - low, 1e-9)
        right_span = max(high - avg, 1e-9)
        day_weights: list[tuple[int, float]] = []
        w_sum = 0.0
        for idx in range(low_idx, high_idx + 1):
            p = prices[idx]
            if p < low or p > high:
                # Boundary grid points slightly outside [low, high] get minimal edge weight
                w = 0.0
            elif p <= avg:
                w = (p - low) / left_span
            else:
                w = (high - p) / right_span
            if w > 0.0:
                day_weights.append((idx, w))
                w_sum += w

        if w_sum <= 0.0:
            # Fallback when [low, high] falls strictly between two grid points
            idx = max(0, min(n_bins - 1, int(round((avg - min_price) / step))))
            xdata[idx] += chip_weight
        else:
            scale = chip_weight / w_sum
            for idx, w in day_weights:
                xdata[idx] += w * scale

    total = sum(xdata)
    if total <= 0.0:
        return None, []

    cdf: list[float] = []
    running = 0.0
    weighted_price_sum = 0.0
    distribution: list[CyqBin] = []
    for p, w in zip(prices, xdata, strict=True):
        pct = w / total
        running += pct
        cdf.append(running)
        weighted_price_sum += p * pct
        if pct > 1e-6:
            distribution.append(CyqBin(price=round(p, 4), percent=round(pct, 6)))

    target_bar = window_bars[-1]
    benefit = _benefit_ratio(prices, xdata, total, target_bar.close)
    c90_low = _quantile_price(prices, cdf, 0.05)
    c90_high = _quantile_price(prices, cdf, 0.95)
    c70_low = _quantile_price(prices, cdf, 0.15)
    c70_high = _quantile_price(prices, cdf, 0.85)

    conc_90 = (c90_high - c90_low) / (c90_high + c90_low) if (c90_high + c90_low) > 0 else 0.0
    conc_70 = (c70_high - c70_low) / (c70_high + c70_low) if (c70_high + c70_low) > 0 else 0.0

    summary = CyqSummary(
        trade_date=target_bar.trade_date,
        close=round(target_bar.close, 4),
        benefit_part=round(benefit, 6),
        avg_cost=round(weighted_price_sum, 4),
        cost_90_low=round(c90_low, 4),
        cost_90_high=round(c90_high, 4),
        concentration_90=round(conc_90, 6),
        cost_70_low=round(c70_low, 4),
        cost_70_high=round(c70_high, 4),
        concentration_70=round(conc_70, 6),
    )
    return summary, distribution


def calculate_cyq(
    bars: Sequence[KlineBar],
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    limit: int = 60,
    window: int = 210,
    bins: int = 150,
    decay: float = 1.0,
    include_distribution: bool = True,
) -> CyqResult:
    """Calculate local CYQ series from daily K-lines sorted in ascending date order.

    ``bars`` should include up to ``window - 1`` warmup bars preceding the first
    requested output date. Bars with missing or non-positive ``turnover_rate`` are
    skipped during chip accumulation and counted in ``data_quality``.

    Raises:
        ValueError: If ``window < 1``, ``bins < 2``, ``decay < 0`` or ``limit < 0``.
    """
    if window < 1:
        raise ValueError(f"window must be >= 1, got {window}")
    if bins < 2:
        raise ValueError(f"bins must be >= 2, got {bins}")
    if decay < 0:
        raise ValueError(f"decay must be >= 0, got {decay}")
    if limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")

    if not bars:
        return CyqResult(
            items=[],
            distribution_date=None,
            distribution=[],
            data_quality=_data_quality(bars),
        )

    ordered = sorted(bars, key=lambda b: b.trade_date)

    # Identify target output indices within [start_date, end_date], capped to latest `limit`
    target_indices: list[int] = []
    for idx, b in enumerate(ordered):
        if start_date is not None and b.trade_date < start_date:
            continue
        if end_date is not None and b.trade_date > end_date:
            continue
        target_indices.append(idx)

    if limit > 0 and len(target_indices) > limit:
        target_indices = target_indices[-limit:]

    if not target_indices:
        return CyqResult(
            items=[],
            distribution_date=None,
            distribution=[],
            data_quality=_data_quality(ordered),
        )

    # Quality stats cover all bars actually used across the requested calculation windows
    first_used = max(0, target_indices[0] - window + 1)
    last_used = target_indices[-1]
    quality = _data_quality(ordered[first_used : last_used + 1])

    items: list[CyqSummary] = []
    latest_dist: list[CyqBin] = []
    latest_dist_date: date | None = None

    last_target_idx = target_indices[-1]
    for idx in target_indices:
        win_start = max(0, idx - window + 1)
        summary, dist = _compute_single_day(
            ordered[win_start : idx + 1],
            bins=bins,
            decay=decay,
        )
        if summary is not None:
            items.append(summary)
            if include_distribution and idx == last_target_idx:
                latest_dist = dist
                latest_dist_date = summary.trade_date

    return CyqResult(
        items=items,
        distribution_date=latest_dist_date,
        distribution=latest_dist,
        data_quality=quality,
    )


def calculate_cyq_records(
    bars: Sequence[KlineBar],
    *,
    symbol: str,
    adjust: AdjustType,
    start_date: date | None = None,
    end_date: date | None = None,
    window: int = DEFAULT_CYQ_WINDOW,
    bins: int = DEFAULT_CYQ_BINS,
    decay: float = DEFAULT_CYQ_DECAY,
) -> list[CyqRecord]:
    """Compute per-day CYQ records (summary + distribution + window quality) for persistence.

    Raises:
        ValueError: If ``window < 1``, ``bins < 2`` or ``decay < 0``.
    """
    if window < 1:
        raise ValueError(f"window must be >= 1, got {window}")
    if bins < 2:
        raise ValueError(f"bins must be >= 2, got {bins}")
    if decay < 0:
        raise ValueError(f"decay must be >= 0, got {decay}")

    if not bars:
        return []

    ordered = sorted(bars, key=lambda b: b.trade_date)
    records: list[CyqRecord] = []
    for idx, bar in enumerate(ordered):
        if start_date is not None and bar.trade_date < start_date:
            continue
        if end_date is not None and bar.trade_date > end_date:
            continue

        win_start = max(0, idx - window + 1)
        win_bars = ordered[win_start : idx + 1]
        summary, dist = _compute_single_day(win_bars, bins=bins, decay=decay)
        if summary is None:
            continue

        records.append(
            CyqRecord(
                symbol=symbol,
                adjust=adjust,
                summary=summary,
                distribution=dist,
                data_quality=_data_quality(win_bars),
            )
        )
    return records


def _quantile_price_np(prices: np.ndarray, cdf: np.ndarray, target: float) -> float:
    """Vectorized-array equivalent of ``_quantile_price``."""
    n = int(prices.size)
    if n == 0:
        return 0.0
    if target <= 0.0:
        return float(prices[0])
    if target >= float(cdf[-1]):
        return float(prices[-1])
    lo = int(np.searchsorted(cdf, target, side="left"))
    if lo == 0:
        return float(prices[0])
    if lo >= n:
        return float(prices[-1])
    prev_c = float(cdf[lo - 1])
    curr_c = float(cdf[lo])
    if curr_c <= prev_c:
        return float(prices[lo])
    ratio = (target - prev_c) / (curr_c - prev_c)
    return float(prices[lo - 1]) + ratio * (float(prices[lo]) - float(prices[lo - 1]))


def _benefit_ratio_np(prices: np.ndarray, weights: np.ndarray, total: float, close: float) -> float:
    """Vectorized-array equivalent of ``_benefit_ratio``."""
    n = int(prices.size)
    if total <= 0.0 or n == 0:
        return 0.0
    if close < float(prices[0]):
        return 0.0
    if close >= float(prices[-1]):
        return 1.0
    idx = int(np.searchsorted(prices, close, side="right"))
    below = float(weights[:idx].sum()) if idx > 0 else 0.0
    if 0 < idx < n:
        p_prev = float(prices[idx - 1])
        p_curr = float(prices[idx])
        if p_curr > p_prev:
            frac = (close - p_prev) / (p_curr - p_prev)
            below += float(weights[idx]) * max(0.0, min(1.0, frac))
    return max(0.0, min(1.0, below / total))


def calculate_cyq_rows_from_series(
    *,
    symbol: str,
    adjust: str,
    trade_dates: Sequence[date],
    opens: Sequence[float],
    highs: Sequence[float],
    lows: Sequence[float],
    closes: Sequence[float],
    turnover_rates: Sequence[float | None],
    start_date: date | None = None,
    end_date: date | None = None,
    window: int = DEFAULT_CYQ_WINDOW,
    bins: int = DEFAULT_CYQ_BINS,
    decay: float = DEFAULT_CYQ_DECAY,
) -> tuple[list[tuple[Any, ...]], list[date]]:
    """Fast NumPy-vectorized CYQ batch calculator returning DuckDB-ready row tuples.

    Returns ``(rows, skipped_dates)`` where each tuple matches ``stock_cyq`` columns
    excluding ``updated_at`` (filled on upsert), and ``skipped_dates`` are target dates
    with no valid chips (e.g. missing turnover across the entire window).

    Raises:
        ValueError: If ``window < 1``, ``bins < 2`` or ``decay < 0``.
    """
    if window < 1:
        raise ValueError(f"window must be >= 1, got {window}")
    if bins < 2:
        raise ValueError(f"bins must be >= 2, got {bins}")
    if decay < 0:
        raise ValueError(f"decay must be >= 0, got {decay}")

    n_total = len(trade_dates)
    if n_total == 0:
        return [], []

    opens_arr = np.asarray(opens, dtype=np.float64)
    highs_arr = np.asarray(highs, dtype=np.float64)
    lows_arr = np.asarray(lows, dtype=np.float64)
    closes_arr = np.asarray(closes, dtype=np.float64)
    tr_arr = np.fromiter(
        (0.0 if (v is None or v <= 0.0) else float(v) for v in turnover_rates),
        dtype=np.float64,
        count=n_total,
    )
    valid_tr_prefix = np.empty(n_total + 1, dtype=np.int64)
    valid_tr_prefix[0] = 0
    np.cumsum(tr_arr > 0.0, out=valid_tr_prefix[1:])

    rows: list[tuple[Any, ...]] = []
    skipped_dates: list[date] = []

    for idx in range(n_total):
        dt = trade_dates[idx]
        if start_date is not None and dt < start_date:
            continue
        if end_date is not None and dt > end_date:
            continue

        win_start = max(0, idx - window + 1)
        win_len = idx - win_start + 1
        valid_tr_count = int(valid_tr_prefix[idx + 1] - valid_tr_prefix[win_start])
        if valid_tr_count == 0:
            skipped_dates.append(dt)
            continue

        hi_w = highs_arr[win_start : idx + 1]
        lo_w = lows_arr[win_start : idx + 1]
        pos_hi = hi_w[hi_w > 0.0]
        pos_lo = lo_w[lo_w > 0.0]
        if pos_hi.size == 0 or pos_lo.size == 0:
            skipped_dates.append(dt)
            continue

        max_price = float(np.max(pos_hi))
        min_price = float(np.min(pos_lo))
        if max_price < min_price:
            skipped_dates.append(dt)
            continue

        if math.isclose(max_price, min_price, rel_tol=0.0, abs_tol=1e-9):
            step = 0.01
            n_bins = 1
            prices = np.array([min_price], dtype=np.float64)
        else:
            n_bins = max(2, bins)
            step = max(0.01, (max_price - min_price) / (n_bins - 1))
            n_bins = max(2, int(math.ceil((max_price - min_price) / step)) + 1)
            prices = min_price + np.arange(n_bins, dtype=np.float64) * step

        # Slice window in reverse chronological order (newest -> oldest) and keep positive turnover
        tr_rev = tr_arr[win_start : idx + 1][::-1]
        pos_mask = tr_rev > 0.0
        to = np.minimum(1.0, tr_rev[pos_mask] / 100.0)
        retain = np.maximum(0.0, 1.0 - to * decay)
        decay_factors = np.empty_like(retain)
        decay_factors[0] = 1.0
        if retain.size > 1:
            np.cumprod(retain[:-1], out=decay_factors[1:])
        chip_weights = to * decay_factors

        active = chip_weights > 0.0
        if not np.any(active):
            skipped_dates.append(dt)
            continue
        chip_weights = chip_weights[active]

        op_rev = opens_arr[win_start : idx + 1][::-1][pos_mask][active]
        hi_rev = hi_w[::-1][pos_mask][active]
        lo_rev = lo_w[::-1][pos_mask][active]
        cl_rev = closes_arr[win_start : idx + 1][::-1][pos_mask][active]

        low_c = np.clip(lo_rev, min_price, max_price)
        high_c = np.clip(hi_rev, min_price, max_price)
        swap = high_c < low_c
        if np.any(swap):
            tmp = low_c[swap].copy()
            low_c[swap] = high_c[swap]
            high_c[swap] = tmp
        avg_c = np.clip((op_rev + hi_rev + lo_rev + cl_rev) * 0.25, low_c, high_c)

        xdata = np.zeros(n_bins, dtype=np.float64)
        if n_bins == 1:
            xdata[0] = float(chip_weights.sum())
        else:
            flat_bar = np.isclose(high_c, low_c, rtol=0.0, atol=1e-9)
            if np.any(flat_bar):
                f_idx = np.clip(
                    np.rint((avg_c[flat_bar] - min_price) / step).astype(np.int64),
                    0,
                    n_bins - 1,
                )
                np.add.at(xdata, f_idx, chip_weights[flat_bar])

            non_flat = ~flat_bar
            if np.any(non_flat):
                lo_nf = low_c[non_flat][:, None]
                hi_nf = high_c[non_flat][:, None]
                avg_nf = avg_c[non_flat][:, None]
                cw_nf = chip_weights[non_flat]

                p_row = prices[None, :]
                left_span = np.maximum(avg_nf - lo_nf, 1e-9)
                right_span = np.maximum(hi_nf - avg_nf, 1e-9)
                in_left = (p_row >= lo_nf) & (p_row <= avg_nf)
                in_right = (p_row > avg_nf) & (p_row <= hi_nf)
                weights_mat = np.where(
                    in_left,
                    (p_row - lo_nf) / left_span,
                    np.where(in_right, (hi_nf - p_row) / right_span, 0.0),
                )
                w_sums = weights_mat.sum(axis=1)
                good = w_sums > 0.0
                if np.any(good):
                    xdata += (cw_nf[good] / w_sums[good]) @ weights_mat[good]
                bad = ~good
                if np.any(bad):
                    b_idx = np.clip(
                        np.rint((avg_c[non_flat][bad] - min_price) / step).astype(np.int64),
                        0,
                        n_bins - 1,
                    )
                    np.add.at(xdata, b_idx, cw_nf[bad])

        total = float(xdata.sum())
        if total <= 0.0:
            skipped_dates.append(dt)
            continue

        pcts = xdata / total
        cdf = np.cumsum(pcts)
        avg_cost = float(np.dot(prices, pcts))
        close_val = float(closes_arr[idx])
        benefit = _benefit_ratio_np(prices, xdata, total, close_val)
        c90_low = _quantile_price_np(prices, cdf, 0.05)
        c90_high = _quantile_price_np(prices, cdf, 0.95)
        c70_low = _quantile_price_np(prices, cdf, 0.15)
        c70_high = _quantile_price_np(prices, cdf, 0.85)
        conc_90 = (c90_high - c90_low) / (c90_high + c90_low) if (c90_high + c90_low) > 0 else 0.0
        conc_70 = (c70_high - c70_low) / (c70_high + c70_low) if (c70_high + c70_low) > 0 else 0.0

        dist_mask = pcts > 1e-6
        dist_json = "[" + ",".join(
            f"[{round(float(p), 4)},{round(float(w), 6)}]"
            for p, w in zip(prices[dist_mask], pcts[dist_mask], strict=True)
        ) + "]"

        rows.append(
            (
                symbol,
                adjust,
                dt,
                round(close_val, 4),
                round(benefit, 6),
                round(avg_cost, 4),
                round(c90_low, 4),
                round(c90_high, 4),
                round(conc_90, 6),
                round(c70_low, 4),
                round(c70_high, 4),
                round(conc_70, 6),
                dist_json,
                win_len,
                valid_tr_count,
                win_len - valid_tr_count,
                round(valid_tr_count / win_len, 4),
            )
        )

    return rows, skipped_dates


def compute_cyq_worker_task(
    task: tuple[
        str,
        str,
        list[date],
        list[float],
        list[float],
        list[float],
        list[float],
        list[float | None],
        date | None,
        date | None,
        int,
        int,
        float,
    ],
) -> tuple[str, list[tuple[Any, ...]], list[date]]:
    """Top-level picklable worker entry point for multi-process CYQ batch computation."""
    (
        symbol,
        adjust,
        dates,
        opens,
        highs,
        lows,
        closes,
        trs,
        min_dt,
        max_dt,
        window,
        bins,
        decay,
    ) = task
    rows, skipped = calculate_cyq_rows_from_series(
        symbol=symbol,
        adjust=adjust,
        trade_dates=dates,
        opens=opens,
        highs=highs,
        lows=lows,
        closes=closes,
        turnover_rates=trs,
        start_date=min_dt,
        end_date=max_dt,
        window=window,
        bins=bins,
        decay=decay,
    )
    return symbol, rows, skipped
