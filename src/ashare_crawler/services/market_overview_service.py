"""Broad market overview aggregation, local market breadth computation, and index valuation percentiles."""

from __future__ import annotations

import statistics
from datetime import date, datetime, timedelta, timezone
from typing import Any

from ashare_crawler.models.market import AdjustType, KlinePeriod
from ashare_crawler.models.market_overview import (
    DEFAULT_INDEX_BY_SYMBOL,
    IndexValuationDaily,
    MarketBreadthDaily,
)
from ashare_crawler.storage.duckdb_store import DuckDBStore

DISTRIBUTION_BUCKETS: tuple[str, ...] = (
    "<-9%",
    "-9~-7%",
    "-7~-5%",
    "-5~-3%",
    "-3~0%",
    "0%",
    "0~3%",
    "3~5%",
    "5~7%",
    "7~9%",
    ">9%",
)

_RANGE_DAYS: dict[str, int | None] = {
    "1m": 35,
    "3m": 95,
    "6m": 185,
    "1y": 370,
    "3y": 1100,
    "all": None,
}

_OVERVIEW_SERIES_LIMIT = 5000

# Trade dates are A-share (Asia/Shanghai) calendar dates; cutoffs must be derived from the same
# clock, explicitly, rather than from the server's implicit local timezone.
_SHANGHAI_TZ = timezone(timedelta(hours=8))

_VALUATION_WINDOWS: dict[str, int | None] = {
    "3y": 365 * 3,
    "5y": 365 * 5,
    "10y": 365 * 10,
    "all": None,
}


def _limit_threshold(code: str, name: str, market: str) -> float:
    """Return effective daily limit-up/down pct threshold for an A-share security."""
    if "ST" in (name or "").upper():
        return 4.85
    if (market or "").upper() == "BJ" or (code or "").startswith(("43", "83", "87", "88", "92")):
        return 29.5
    if (code or "").startswith(("688", "689", "30")):
        return 19.8
    return 9.85


def _pct_bucket(pct: float) -> str:
    if pct < -9.0:
        return "<-9%"
    if pct < -7.0:
        return "-9~-7%"
    if pct < -5.0:
        return "-7~-5%"
    if pct < -3.0:
        return "-5~-3%"
    if pct < 0.0:
        return "-3~0%"
    if pct == 0.0:
        return "0%"
    if pct <= 3.0:
        return "0~3%"
    if pct <= 5.0:
        return "3~5%"
    if pct <= 7.0:
        return "5~7%"
    if pct <= 9.0:
        return "7~9%"
    return ">9%"


def _percentile_rank(values: list[float], current: float | None) -> float | None:
    if current is None or not values:
        return None
    le_count = sum(1 for v in values if v <= current)
    return round(le_count / len(values) * 100.0, 2)


def _quantile(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return round(sorted_values[0], 4)
    pos = (len(sorted_values) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = pos - lo
    return round(sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac, 4)


def _classify_valuation_zone(percentile: float | None) -> str:
    if percentile is None:
        return "unknown"
    if percentile < 20.0:
        return "undervalued"
    if percentile > 80.0:
        return "overvalued"
    return "fair"


def _round_opt(val: Any, digits: int = 2) -> float | None:
    if val is None:
        return None
    return round(float(val), digits)


class MarketOverviewService:
    """Computes market breadth, valuation percentiles, and unified market dashboard payloads."""

    def __init__(self, duckdb_store: DuckDBStore) -> None:
        self.duckdb_store = duckdb_store

    def compute_realtime_breadth(self, *, persist: bool = True) -> MarketBreadthDaily | None:
        """Aggregate live market breadth & turnover from active individual-stock realtime snapshots."""
        rows = self.duckdb_store.query_realtime_stock_quotes_for_breadth()
        if not rows:
            return None

        latest_date: date | None = None
        pct_list: list[float] = []
        dist: dict[str, int] = {b: 0 for b in DISTRIBUTION_BUCKETS}

        up_count = 0
        down_count = 0
        flat_count = 0
        limit_up_count = 0
        limit_down_count = 0
        up_over_5 = 0
        down_over_5 = 0
        sh_amt = 0.0
        sz_amt = 0.0
        bj_amt = 0.0

        for r in rows:
            vol = float(r.get("volume") or 0.0)
            amt = float(r.get("amount") or 0.0)
            if vol <= 0 and amt <= 0:
                continue

            q_time = r.get("quote_time")
            if isinstance(q_time, datetime):
                q_dt = q_time.date()
                if latest_date is None or q_dt > latest_date:
                    latest_date = q_dt

            pct = r.get("pct_change")
            if pct is None:
                price = float(r.get("price") or 0.0)
                prev_close = r.get("prev_close")
                if prev_close is not None and float(prev_close) > 0:
                    pct = (price - float(prev_close)) / float(prev_close) * 100.0
            eff_pct = float(pct) if pct is not None else 0.0
            pct_list.append(eff_pct)

            if eff_pct > 0:
                up_count += 1
            elif eff_pct < 0:
                down_count += 1
            else:
                flat_count += 1

            thr = _limit_threshold(
                str(r.get("code") or ""),
                str(r.get("name") or ""),
                str(r.get("market") or ""),
            )
            if eff_pct >= thr:
                limit_up_count += 1
            elif eff_pct <= -thr:
                limit_down_count += 1

            if eff_pct >= 5.0:
                up_over_5 += 1
            elif eff_pct <= -5.0:
                down_over_5 += 1

            dist[_pct_bucket(eff_pct)] += 1

            mkt = str(r.get("market") or "").upper()
            if mkt == "SH":
                sh_amt += amt
            elif mkt == "SZ":
                sz_amt += amt
            elif mkt == "BJ":
                bj_amt += amt

        total_count = up_count + down_count + flat_count
        if total_count == 0:
            return None

        trade_dt = latest_date or date.today()
        total_amount = sh_amt + sz_amt + bj_amt
        advance_ratio = round(up_count / total_count * 100.0, 2)
        median_pct = round(float(statistics.median(pct_list)), 2) if pct_list else None

        # Compute day-over-day turnover delta against the most recent prior trade date
        prior_rows = self.duckdb_store.query_market_breadth(
            end_date=trade_dt - timedelta(days=1),
            limit=1,
        )
        amount_delta: float | None = None
        amount_delta_pct: float | None = None
        if prior_rows and prior_rows[-1].total_amount > 0:
            prev_amt = prior_rows[-1].total_amount
            amount_delta = round(total_amount - prev_amt, 2)
            amount_delta_pct = round(amount_delta / prev_amt * 100.0, 2)

        item = MarketBreadthDaily(
            trade_date=trade_dt,
            up_count=up_count,
            down_count=down_count,
            flat_count=flat_count,
            total_count=total_count,
            advance_ratio=advance_ratio,
            limit_up_count=limit_up_count,
            limit_down_count=limit_down_count,
            up_over_5_count=up_over_5,
            down_over_5_count=down_over_5,
            median_pct_change=median_pct,
            total_amount=round(total_amount, 2),
            sh_amount=round(sh_amt, 2),
            sz_amount=round(sz_amt, 2),
            bj_amount=round(bj_amt, 2),
            amount_delta=amount_delta,
            amount_delta_pct=amount_delta_pct,
            above_ma20_ratio=None,
            above_ma60_ratio=None,
            distribution=dist,
            source="realtime",
            updated_at=datetime.now(),
        )
        if persist:
            self.duckdb_store.upsert_market_breadth([item])
        return item

    def compute_historical_breadth(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        persist: bool = True,
    ) -> list[MarketBreadthDaily]:
        """Aggregate historical daily market breadth & MA20/MA60 above-ratios from local daily Parquets."""
        raw_rows = self.duckdb_store.query_historical_breadth_from_klines(
            start_date=start_date,
            end_date=end_date,
        )
        if not raw_rows:
            return []

        prev_total_amount: float | None = None
        if start_date is not None:
            prior = self.duckdb_store.query_market_breadth(
                end_date=start_date - timedelta(days=1),
                limit=1,
            )
            if prior and prior[-1].total_amount > 0:
                prev_total_amount = prior[-1].total_amount

        now = datetime.now()
        items: list[MarketBreadthDaily] = []
        for r in raw_rows:
            trade_dt = r.get("trade_date")
            if trade_dt is None:
                continue
            total_count = int(r.get("total_count") or 0)
            if total_count <= 0:
                continue
            up_count = int(r.get("up_count") or 0)
            down_count = int(r.get("down_count") or 0)
            flat_count = int(r.get("flat_count") or 0)
            total_amt = round(float(r.get("total_amount") or 0.0), 2)

            amt_delta: float | None = None
            amt_delta_pct: float | None = None
            if prev_total_amount is not None and prev_total_amount > 0:
                amt_delta = round(total_amt - prev_total_amount, 2)
                amt_delta_pct = round(amt_delta / prev_total_amount * 100.0, 2)
            prev_total_amount = total_amt

            ma20_raw = r.get("above_ma20_ratio")
            ma60_raw = r.get("above_ma60_ratio")
            dist = {
                "<-9%": int(r.get("b_lt_n9") or 0),
                "-9~-7%": int(r.get("b_n9_n7") or 0),
                "-7~-5%": int(r.get("b_n7_n5") or 0),
                "-5~-3%": int(r.get("b_n5_n3") or 0),
                "-3~0%": int(r.get("b_n3_0") or 0),
                "0%": int(r.get("b_0") or 0),
                "0~3%": int(r.get("b_0_3") or 0),
                "3~5%": int(r.get("b_3_5") or 0),
                "5~7%": int(r.get("b_5_7") or 0),
                "7~9%": int(r.get("b_7_9") or 0),
                ">9%": int(r.get("b_gt_9") or 0),
            }
            items.append(
                MarketBreadthDaily(
                    trade_date=trade_dt,
                    up_count=up_count,
                    down_count=down_count,
                    flat_count=flat_count,
                    total_count=total_count,
                    advance_ratio=round(up_count / total_count * 100.0, 2),
                    limit_up_count=int(r.get("limit_up_count") or 0),
                    limit_down_count=int(r.get("limit_down_count") or 0),
                    up_over_5_count=int(r.get("up_over_5_count") or 0),
                    down_over_5_count=int(r.get("down_over_5_count") or 0),
                    median_pct_change=_round_opt(r.get("median_pct_change"), 2),
                    total_amount=total_amt,
                    sh_amount=round(float(r.get("sh_amount") or 0.0), 2),
                    sz_amount=round(float(r.get("sz_amount") or 0.0), 2),
                    bj_amount=round(float(r.get("bj_amount") or 0.0), 2),
                    amount_delta=amt_delta,
                    amount_delta_pct=amt_delta_pct,
                    above_ma20_ratio=round(float(ma20_raw) * 100.0, 2) if ma20_raw is not None else None,
                    above_ma60_ratio=round(float(ma60_raw) * 100.0, 2) if ma60_raw is not None else None,
                    distribution=dist,
                    source="kline",
                    updated_at=now,
                )
            )
        if persist and items:
            self.duckdb_store.upsert_market_breadth(items)
        return items

    def _compute_local_fallback_valuation(self) -> dict[str, Any] | None:
        """Fallback: median PE-TTM and PB across active A-share realtime snapshots."""
        rows = self.duckdb_store.query_realtime_stock_quotes_for_breadth()
        if not rows:
            return None
        pes = [
            float(r["pe_ttm"])
            for r in rows
            if r.get("pe_ttm") is not None and 0.0 < float(r["pe_ttm"]) < 500.0
        ]
        pbs = [
            float(r["pb"])
            for r in rows
            if r.get("pb") is not None and 0.0 < float(r["pb"]) < 100.0
        ]
        if not pes and not pbs:
            return None
        latest_dt = max(
            (r["quote_time"].date() for r in rows if isinstance(r.get("quote_time"), datetime)),
            default=date.today(),
        )
        return {
            "symbol": "000985.SH",
            "name": "全A中位数(本地估算)",
            "trade_date": latest_dt.isoformat(),
            "pe_ttm": round(float(statistics.median(pes)), 2) if pes else None,
            "pb": round(float(statistics.median(pbs)), 2) if pbs else None,
            "dividend_yield": None,
            "roe": None,
            "pe_percentile_3y": None,
            "pe_percentile_5y": None,
            "pe_percentile_10y": None,
            "pe_percentile_all": None,
            "pb_percentile_3y": None,
            "pb_percentile_5y": None,
            "pb_percentile_10y": None,
            "pb_percentile_all": None,
            "active_pe_percentile": None,
            "active_pb_percentile": None,
            "valuation_zone": "unknown",
            "sample_days": 1,
            "source": "local_computed",
        }

    def _summarize_index_valuation(
        self,
        symbol: str,
        name: str,
        history: list[IndexValuationDaily],
        window: str,
    ) -> dict[str, Any]:
        latest = history[-1]
        latest_dt = latest.trade_date

        def _window_slice(days: int | None) -> list[IndexValuationDaily]:
            if days is None:
                return history
            cutoff = latest_dt - timedelta(days=days)
            return [h for h in history if h.trade_date >= cutoff]

        pe_pcts: dict[str, float | None] = {}
        pb_pcts: dict[str, float | None] = {}
        sample_counts: dict[str, int] = {}
        for key, days in _VALUATION_WINDOWS.items():
            sub = _window_slice(days)
            pe_vals = [h.pe_ttm for h in sub if h.pe_ttm is not None and h.pe_ttm > 0]
            pb_vals = [h.pb for h in sub if h.pb is not None and h.pb > 0]
            pe_pcts[key] = _percentile_rank(pe_vals, latest.pe_ttm)
            pb_pcts[key] = _percentile_rank(pb_vals, latest.pb)
            sample_counts[key] = max(len(pe_vals), len(pb_vals))

        active_key = window if window in _VALUATION_WINDOWS else "5y"
        active_pe_pct = pe_pcts.get(active_key)
        active_pb_pct = pb_pcts.get(active_key)
        zone = _classify_valuation_zone(active_pe_pct if active_pe_pct is not None else active_pb_pct)

        return {
            "symbol": symbol,
            "name": name,
            "trade_date": latest_dt.isoformat(),
            "pe_ttm": _round_opt(latest.pe_ttm, 2),
            "pb": _round_opt(latest.pb, 2),
            "dividend_yield": _round_opt(latest.dividend_yield, 2),
            "roe": _round_opt(latest.roe, 2),
            "pe_percentile_3y": pe_pcts["3y"],
            "pe_percentile_5y": pe_pcts["5y"],
            "pe_percentile_10y": pe_pcts["10y"],
            "pe_percentile_all": pe_pcts["all"],
            "pb_percentile_3y": pb_pcts["3y"],
            "pb_percentile_5y": pb_pcts["5y"],
            "pb_percentile_10y": pb_pcts["10y"],
            "pb_percentile_all": pb_pcts["all"],
            "active_pe_percentile": active_pe_pct,
            "active_pb_percentile": active_pb_pct,
            "valuation_zone": zone,
            "sample_days": sample_counts.get(active_key, len(history)),
            "source": latest.source,
        }

    def get_valuation_summary(self, *, window: str = "5y") -> list[dict[str, Any]]:
        """Return latest valuation & multi-window historical percentiles for tracked indices."""
        indices = self.duckdb_store.query_market_indices()
        summaries: list[dict[str, Any]] = []
        for idx in indices:
            sym = str(idx["symbol"])
            history = self.duckdb_store.query_index_valuation(sym, limit=4000)
            if not history:
                continue
            summaries.append(
                self._summarize_index_valuation(sym, str(idx["name"]), history, window)
            )
        if not summaries:
            fallback = self._compute_local_fallback_valuation()
            if fallback is not None:
                summaries.append(fallback)
        return summaries

    def get_valuation_detail(self, symbol: str, *, window: str = "5y") -> dict[str, Any]:
        """Return single-index historical PE/PB series and 20%/50%/80% percentile bands."""
        eff_window = window if window in _VALUATION_WINDOWS else "5y"
        history = self.duckdb_store.query_index_valuation(symbol, limit=4000)
        name = DEFAULT_INDEX_BY_SYMBOL[symbol].name if symbol in DEFAULT_INDEX_BY_SYMBOL else symbol
        if not history:
            return {
                "symbol": symbol,
                "name": name,
                "window": eff_window,
                "summary": None,
                "bands": {"pe": {}, "pb": {}},
                "items": [],
            }

        summary = self._summarize_index_valuation(symbol, name, history, eff_window)
        days = _VALUATION_WINDOWS[eff_window]
        if days is not None:
            cutoff = history[-1].trade_date - timedelta(days=days)
            window_items = [h for h in history if h.trade_date >= cutoff]
        else:
            window_items = history

        pe_sorted = sorted(h.pe_ttm for h in window_items if h.pe_ttm is not None and h.pe_ttm > 0)
        pb_sorted = sorted(h.pb for h in window_items if h.pb is not None and h.pb > 0)
        bands = {
            "pe": {
                "p20": _quantile(pe_sorted, 0.2),
                "p50": _quantile(pe_sorted, 0.5),
                "p80": _quantile(pe_sorted, 0.8),
            },
            "pb": {
                "p20": _quantile(pb_sorted, 0.2),
                "p50": _quantile(pb_sorted, 0.5),
                "p80": _quantile(pb_sorted, 0.8),
            },
        }
        return {
            "symbol": symbol,
            "name": name,
            "window": eff_window,
            "summary": summary,
            "bands": bands,
            "items": [
                {
                    "trade_date": h.trade_date.isoformat(),
                    "pe_ttm": _round_opt(h.pe_ttm, 2),
                    "pb": _round_opt(h.pb, 2),
                    "dividend_yield": _round_opt(h.dividend_yield, 2),
                    "roe": _round_opt(h.roe, 2),
                }
                for h in window_items
            ],
        }

    def get_overview(
        self,
        *,
        range_key: str = "3m",
        valuation_window: str = "5y",
    ) -> dict[str, Any]:
        """Build the unified broad-market dashboard payload."""
        eff_range = range_key if range_key in _RANGE_DAYS else "3m"
        range_days = _RANGE_DAYS[eff_range]
        cutoff = (
            datetime.now(tz=_SHANGHAI_TZ).date() - timedelta(days=range_days)
        ) if range_days is not None else None

        indices = self.duckdb_store.query_market_indices()
        enriched_indices: list[dict[str, Any]] = []
        for idx in indices:
            sym = str(idx["symbol"])
            bars = self.duckdb_store.query_klines_with_ma(
                symbol=sym,
                period=KlinePeriod.DAILY,
                adjust=AdjustType.NONE,
                ma_periods=[],
                limit=20,
            )
            sparkline = [
                {"trade_date": b.trade_date.isoformat(), "close": b.close}
                for b in bars
            ]
            item = dict(idx)
            if isinstance(item.get("quote_time"), datetime):
                item["quote_time"] = item["quote_time"].isoformat()
            if isinstance(item.get("latest_trade_date"), date):
                item["latest_trade_date"] = item["latest_trade_date"].isoformat()
            if isinstance(item.get("trade_date"), date):
                item["trade_date"] = item["trade_date"].isoformat()
            if item.get("amount") is None and bars:
                item["amount"] = bars[-1].amount
            if item.get("volume") is None and bars:
                item["volume"] = bars[-1].volume
            item["sparkline"] = sparkline
            enriched_indices.append(item)

        breadth_series = self.duckdb_store.query_market_breadth(
            start_date=cutoff, limit=_OVERVIEW_SERIES_LIMIT
        )
        if not breadth_series:
            breadth_series = self.duckdb_store.query_market_breadth(limit=60)
        latest_breadth = breadth_series[-1].model_dump(mode="json") if breadth_series else None

        flow_series = self.duckdb_store.query_market_capital_flow(
            start_date=cutoff, limit=_OVERVIEW_SERIES_LIMIT
        )
        if not flow_series:
            flow_series = self.duckdb_store.query_market_capital_flow(limit=60)
        latest_flow = flow_series[-1].model_dump(mode="json") if flow_series else None

        margin_series = self.duckdb_store.query_market_margin(
            start_date=cutoff, limit=_OVERVIEW_SERIES_LIMIT
        )
        if not margin_series:
            margin_series = self.duckdb_store.query_market_margin(limit=60)
        latest_margin = (
            {**margin_series[-1].model_dump(mode="json"), "is_t_plus_1": True}
            if margin_series
            else None
        )

        valuations = self.get_valuation_summary(window=valuation_window)

        return {
            "range": eff_range,
            "valuation_window": valuation_window if valuation_window in _VALUATION_WINDOWS else "5y",
            "updated_at": datetime.now().isoformat(),
            "indices": enriched_indices,
            "latest_breadth": latest_breadth,
            "breadth_series": [b.model_dump(mode="json") for b in breadth_series],
            "latest_capital_flow": latest_flow,
            "capital_flow_series": [f.model_dump(mode="json") for f in flow_series],
            "latest_margin": latest_margin,
            "margin_series": [m.model_dump(mode="json") for m in margin_series],
            "valuations": valuations,
        }
