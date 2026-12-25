"""Portfolio accounting, live valuation, equity curve, and risk analytics."""

from __future__ import annotations

import csv
import io
from collections import defaultdict
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from types import MappingProxyType
from typing import Any

from loguru import logger

from ashare_crawler.models.market import AdjustType, KlinePeriod
from ashare_crawler.models.portfolio import PortfolioTradeCreate, PortfolioTradeType
from ashare_crawler.storage.duckdb_store import DuckDBStore

_MARKET_TZ = timezone(timedelta(hours=8))

_BOARD_LABELS: Mapping[str, str] = MappingProxyType({
    "main": "主板",
    "star": "科创板",
    "chinext": "创业板",
    "bse": "北交所",
})


def classify_board(symbol: str) -> str:
    """Classify an A-share standard symbol into ``main`` / ``star`` / ``chinext`` / ``bse``."""
    raw = str(symbol or "").strip().upper()
    code = raw.split(".")[0] if "." in raw else raw
    market = raw.split(".")[1] if "." in raw else ""
    if code.startswith(("688", "689")):
        return "star"
    if code.startswith("30"):
        return "chinext"
    if market == "BJ" or code.startswith(("8", "4", "920")):
        return "bse"
    return "main"


def _round2(value: float) -> float:
    return round(float(value), 2)


def _round4(value: float) -> float:
    return round(float(value), 4)


class PortfolioImportError(Exception):
    """The storage layer rejected a CSV import; no trades from it were written."""


class PortfolioService:
    """Computes personal portfolio positions, P&L, allocation, and equity curves from DuckDB."""

    def __init__(self, duckdb_store: DuckDBStore) -> None:
        self.duckdb_store = duckdb_store

    def _replay_ledger(
        self,
        raw_trades: list[dict[str, Any]],
    ) -> tuple[dict[str, dict[str, float]], float, float, float, int, int, float, float, list[dict[str, Any]]]:
        """Replay trades chronologically using weighted-average cost accounting.

        Returns:
            ``(positions, cash, realized_pnl, total_fee, win_count, loss_count,
              gross_profit, gross_loss, enriched_trades)``
        """
        positions: dict[str, dict[str, float]] = {}
        cash = 0.0
        total_realized_pnl = 0.0
        total_fee = 0.0
        win_count = 0
        loss_count = 0
        gross_profit = 0.0
        gross_loss = 0.0
        enriched: list[dict[str, Any]] = []

        for row in raw_trades:
            t_type = PortfolioTradeType(str(row["trade_type"]))
            sym = row.get("symbol")
            price = float(row.get("price") or 0.0)
            qty = float(row.get("quantity") or 0.0)
            fee = float(row.get("fee") or 0.0)
            sync_cash = bool(row.get("sync_cash", True))
            realized: float | None = None
            amount = 0.0
            total_fee += fee

            if t_type == PortfolioTradeType.BUY and sym:
                amount = price * qty
                pos = positions.setdefault(sym, {"quantity": 0.0, "avg_cost": 0.0, "total_cost": 0.0})
                new_qty = pos["quantity"] + qty
                new_total_cost = pos["total_cost"] + amount + fee
                pos["quantity"] = new_qty
                pos["total_cost"] = new_total_cost
                pos["avg_cost"] = new_total_cost / new_qty if new_qty > 0 else 0.0
                if sync_cash:
                    cash -= amount + fee
            elif t_type == PortfolioTradeType.SELL and sym:
                amount = price * qty
                pos = positions.setdefault(sym, {"quantity": 0.0, "avg_cost": 0.0, "total_cost": 0.0})
                avg_cost = pos["avg_cost"]
                sell_qty = min(qty, pos["quantity"]) if pos["quantity"] > 0 else qty
                # Realized P&L only covers shares that were actually held; an oversold
                # remainder has no cost basis, so it is excluded from P&L and win/loss stats.
                realized = (price - avg_cost) * sell_qty - fee * (sell_qty / qty) if qty > 0 else 0.0
                total_realized_pnl += realized
                if realized > 0:
                    win_count += 1
                    gross_profit += realized
                elif realized < 0:
                    loss_count += 1
                    gross_loss += abs(realized)
                rem_qty = max(0.0, pos["quantity"] - sell_qty)
                pos["quantity"] = rem_qty
                if rem_qty <= 1e-9:
                    pos["quantity"] = 0.0
                    pos["avg_cost"] = 0.0
                    pos["total_cost"] = 0.0
                else:
                    pos["total_cost"] = avg_cost * rem_qty
                if sync_cash:
                    cash += amount - fee
            elif t_type == PortfolioTradeType.DIVIDEND and sym:
                amount = price
                realized = amount - fee
                total_realized_pnl += realized
                if realized > 0:
                    gross_profit += realized
                if qty > 0:
                    pos = positions.setdefault(sym, {"quantity": 0.0, "avg_cost": 0.0, "total_cost": 0.0})
                    pos["quantity"] += qty
                    if pos["quantity"] > 0:
                        pos["avg_cost"] = pos["total_cost"] / pos["quantity"]
                if sync_cash:
                    cash += amount - fee
            elif t_type == PortfolioTradeType.CASH_IN:
                amount = price
                cash += amount - fee
            elif t_type == PortfolioTradeType.CASH_OUT:
                amount = price
                cash -= amount + fee

            enriched.append(
                {
                    **row,
                    "trade_type": t_type.value,
                    "price": _round4(price),
                    "quantity": round(qty, 4),
                    "amount": _round2(amount),
                    "fee": _round2(fee),
                    "realized_pnl": _round2(realized) if realized is not None else None,
                }
            )

        open_positions = {s: p for s, p in positions.items() if p["quantity"] > 1e-9}
        return (
            open_positions,
            cash,
            total_realized_pnl,
            total_fee,
            win_count,
            loss_count,
            gross_profit,
            gross_loss,
            enriched,
        )

    def _build_equity_curve(
        self,
        raw_trades: list[dict[str, Any]],
        curve_range: str,
    ) -> dict[str, Any]:
        """Reconstruct a daily portfolio return curve over the requested window."""
        if not raw_trades:
            return {"range": curve_range, "points": [], "max_drawdown_pct": 0.0, "return_pct": 0.0}

        # A-share trading dates are Beijing time; a UTC date would be a day behind
        # for the first eight hours of each trading day.
        today = datetime.now(tz=_MARKET_TZ).date()
        range_key = (curve_range or "ytd").lower()
        if range_key == "1m":
            start_dt = today - timedelta(days=31)
        elif range_key == "3m":
            start_dt = today - timedelta(days=92)
        elif range_key == "1y":
            start_dt = today - timedelta(days=366)
        else:
            range_key = "ytd"
            start_dt = date(today.year, 1, 1)

        first_trade_dt = min(t["trade_date"] for t in raw_trades)
        eff_start = max(start_dt, first_trade_dt)
        symbols = sorted({str(t["symbol"]) for t in raw_trades if t.get("symbol")})

        # Fetch daily unadjusted (fallback qfq) close series for all traded symbols.
        price_by_date: dict[date, dict[str, float]] = defaultdict(dict)
        all_dates: set[date] = set()
        for sym in symbols:
            bars = self.duckdb_store.query_klines_with_ma(
                symbol=sym,
                period=KlinePeriod.DAILY,
                adjust=AdjustType.NONE,
                start_date=eff_start - timedelta(days=10),
                end_date=today,
                ma_periods=[],
                limit=400,
            )
            if not bars:
                bars = self.duckdb_store.query_klines_with_ma(
                    symbol=sym,
                    period=KlinePeriod.DAILY,
                    adjust=AdjustType.QFQ,
                    start_date=eff_start - timedelta(days=10),
                    end_date=today,
                    ma_periods=[],
                    limit=400,
                )
            for b in bars:
                price_by_date[b.trade_date][sym] = float(b.close)
                if b.trade_date >= eff_start:
                    all_dates.add(b.trade_date)

        for t in raw_trades:
            if t["trade_date"] >= eff_start:
                all_dates.add(t["trade_date"])

        if not all_dates:
            return {"range": range_key, "points": [], "max_drawdown_pct": 0.0, "return_pct": 0.0}

        sorted_dates = sorted(all_dates)
        trades_by_date: dict[date, list[dict[str, Any]]] = defaultdict(list)
        for t in raw_trades:
            trades_by_date[t["trade_date"]].append(t)

        # Keep opening holdings/cash/cost basis consistent with the main ledger replay.
        # Replay up to eff_start - 1 day to establish opening holdings/cash/cost basis.
        pos_qty: dict[str, float] = defaultdict(float)
        pos_cost: dict[str, float] = defaultdict(float)
        last_close: dict[str, float] = {}
        cash = 0.0
        net_invested = 0.0

        def _apply_trade(t: dict[str, Any]) -> None:
            nonlocal cash, net_invested
            tt = PortfolioTradeType(str(t["trade_type"]))
            sym = t.get("symbol")
            p = float(t.get("price") or 0.0)
            q = float(t.get("quantity") or 0.0)
            f = float(t.get("fee") or 0.0)
            sc = bool(t.get("sync_cash", True))
            if tt == PortfolioTradeType.BUY and sym:
                amt = p * q + f
                pos_qty[sym] += q
                pos_cost[sym] += amt
                last_close[sym] = p
                if sc:
                    cash -= amt
                else:
                    net_invested += amt
            elif tt == PortfolioTradeType.SELL and sym:
                amt = p * q - f
                old_q = pos_qty[sym]
                cost_out = 0.0
                if old_q > 0:
                    ratio = min(1.0, q / old_q)
                    cost_out = pos_cost[sym] * ratio
                    pos_cost[sym] *= (1.0 - ratio)
                pos_qty[sym] = max(0.0, old_q - q)
                last_close[sym] = p
                if sc:
                    cash += amt
                else:
                    # Unsynced sale proceeds leave the tracked account, so the cost basis they
                    # replace leaves the denominator too; otherwise a sale looks like a loss.
                    net_invested = max(0.0, net_invested - cost_out)
            elif tt == PortfolioTradeType.DIVIDEND and sym:
                if q > 0:
                    pos_qty[sym] += q
                if sc:
                    cash += p - f
            elif tt == PortfolioTradeType.CASH_IN:
                cash += p - f
                net_invested += p
            elif tt == PortfolioTradeType.CASH_OUT:
                cash -= p + f
                net_invested = max(0.0, net_invested - p)

        for t in raw_trades:
            if t["trade_date"] < eff_start:
                _apply_trade(t)

        # Seed last_close from any prices before eff_start
        for dt_key in sorted(d for d in price_by_date if d < eff_start):
            last_close.update(price_by_date[dt_key])

        points: list[dict[str, Any]] = []
        peak_ret: float | None = None
        max_dd = 0.0
        for dt_key in sorted_dates:
            for t in trades_by_date.get(dt_key, ()):
                _apply_trade(t)
            if dt_key in price_by_date:
                last_close.update(price_by_date[dt_key])
            mv = sum(
                qty * last_close.get(sym, 0.0)
                for sym, qty in pos_qty.items()
                if qty > 1e-9
            )
            equity = mv + max(cash, 0.0)
            denom = net_invested if net_invested > 0 else sum(pos_cost.values())
            ret_pct = ((equity - denom) / denom * 100.0) if denom > 0 else 0.0
            if peak_ret is None or ret_pct > peak_ret:
                peak_ret = ret_pct
            dd = ret_pct - (peak_ret or 0.0)
            if dd < max_dd:
                max_dd = dd
            points.append(
                {
                    "date": dt_key.isoformat(),
                    "equity": _round2(equity),
                    "return_pct": _round2(ret_pct),
                }
            )

        latest_ret = points[-1]["return_pct"] if points else 0.0
        return {
            "range": range_key,
            "points": points,
            "max_drawdown_pct": _round2(max_dd),
            "return_pct": _round2(latest_ret),
        }

    def get_overview(self, curve_range: str = "ytd") -> dict[str, Any]:
        """Return full portfolio summary, live holdings, allocation, equity curve, and alerts."""
        raw_trades = self.duckdb_store.list_portfolio_trades()
        (
            open_positions,
            cash,
            realized_pnl,
            total_fee,
            win_count,
            loss_count,
            gross_profit,
            gross_loss,
            enriched_trades,
        ) = self._replay_ledger(raw_trades)

        all_symbols = sorted(
            {
                *open_positions.keys(),
                *(str(t["symbol"]) for t in enriched_trades if t.get("symbol")),
            }
        )
        stock_meta = self.duckdb_store.get_stock_metadata_bulk(all_symbols)
        latest_quotes = self.duckdb_store.get_latest_prices_bulk(list(open_positions.keys()))

        # Enrich trade records with stock_name and board
        for tr in enriched_trades:
            sym = tr.get("symbol")
            if sym:
                meta = stock_meta.get(sym, {})
                tr["stock_name"] = meta.get("name") or sym
                tr["board"] = classify_board(sym)
                tr["board_label"] = _BOARD_LABELS.get(tr["board"], "其他")
            else:
                tr["stock_name"] = "现金账户"
                tr["board"] = None
                tr["board_label"] = None

        # Value open holdings
        holdings: list[dict[str, Any]] = []
        total_market_value = 0.0
        total_cost_value = 0.0
        total_today_pnl = 0.0
        total_prev_mv = 0.0
        holding_profit_count = 0
        holding_loss_count = 0

        for sym, pos in open_positions.items():
            qty = pos["quantity"]
            avg_cost = pos["avg_cost"]
            cost_val = pos["total_cost"]
            meta = stock_meta.get(sym, {})
            q = latest_quotes.get(sym, {})

            current_price = float(q.get("price") or avg_cost)
            pct_change = q.get("pct_change")
            prev_close = q.get("prev_close")
            if prev_close is None and pct_change is not None and (100.0 + float(pct_change)) > 0:
                prev_close = current_price / (1.0 + float(pct_change) / 100.0)
            elif prev_close is None:
                prev_close = current_price

            mv = qty * current_price
            unrealized = mv - cost_val
            unrealized_pct = (unrealized / cost_val * 100.0) if cost_val > 0 else 0.0
            today_pnl = qty * (current_price - float(prev_close))
            prev_mv = qty * float(prev_close)

            total_market_value += mv
            total_cost_value += cost_val
            total_today_pnl += today_pnl
            total_prev_mv += prev_mv
            if unrealized > 0:
                holding_profit_count += 1
            elif unrealized < 0:
                holding_loss_count += 1

            board = classify_board(sym)
            holdings.append(
                {
                    "symbol": sym,
                    "name": meta.get("name") or sym,
                    "industry": meta.get("industry") or "其他行业",
                    "board": board,
                    "board_label": _BOARD_LABELS.get(board, "其他"),
                    "quantity": round(qty, 4),
                    "available_quantity": round(qty, 4),
                    "avg_cost": _round4(avg_cost),
                    "current_price": _round4(current_price),
                    "pct_change": _round2(float(pct_change)) if pct_change is not None else 0.0,
                    "market_value": _round2(mv),
                    "cost_value": _round2(cost_val),
                    "today_pnl": _round2(today_pnl),
                    "unrealized_pnl": _round2(unrealized),
                    "unrealized_pnl_pct": _round2(unrealized_pct),
                    "position_pct": 0.0,
                    "price_date": str(q.get("trade_date") or ""),
                }
            )

        effective_cash = max(cash, 0.0)
        total_equity = total_market_value + effective_cash
        for h in holdings:
            h["position_pct"] = _round2((h["market_value"] / total_equity * 100.0) if total_equity > 0 else 0.0)
        holdings.sort(key=lambda item: item["market_value"], reverse=True)

        total_unrealized = total_market_value - total_cost_value
        total_unrealized_pct = (total_unrealized / total_cost_value * 100.0) if total_cost_value > 0 else 0.0
        today_pnl_pct = (total_today_pnl / total_prev_mv * 100.0) if total_prev_mv > 0 else 0.0
        position_ratio_pct = (total_market_value / total_equity * 100.0) if total_equity > 0 else 0.0

        closed_trades = win_count + loss_count
        win_rate_pct = (win_count / closed_trades * 100.0) if closed_trades > 0 else 0.0
        avg_win = gross_profit / win_count if win_count > 0 else 0.0
        avg_loss = gross_loss / loss_count if loss_count > 0 else 0.0
        profit_loss_ratio = (avg_win / avg_loss) if avg_loss > 0 else (avg_win if avg_win > 0 else 0.0)

        # Allocation breakdowns (normalized cleanly to 100%)
        def _build_allocation(key_field: str) -> list[dict[str, Any]]:
            if total_equity <= 0:
                return []
            buckets: dict[str, float] = defaultdict(float)
            for h in holdings:
                buckets[str(h[key_field])] += float(h["market_value"])
            ranked = sorted(buckets.items(), key=lambda kv: kv[1], reverse=True)
            top = ranked[:5]
            other_val = sum(v for _, v in ranked[5:])
            items: list[dict[str, Any]] = [
                {"name": name, "value": _round2(val), "pct": _round2(val / total_equity * 100.0)}
                for name, val in top
                if val > 0
            ]
            if other_val > 0:
                items.append(
                    {"name": "其他", "value": _round2(other_val), "pct": _round2(other_val / total_equity * 100.0)}
                )
            if effective_cash > 0:
                items.append(
                    {
                        "name": "可用现金",
                        "value": _round2(effective_cash),
                        "pct": _round2(effective_cash / total_equity * 100.0),
                    }
                )
            # Ensure rounding residual reconciles cleanly to 100.0%
            if items:
                diff = _round2(100.0 - sum(float(i["pct"]) for i in items))
                if abs(diff) <= 0.5:
                    items[0]["pct"] = _round2(float(items[0]["pct"]) + diff)
            return items

        # Risk & position alerts
        alerts: list[dict[str, str]] = []
        if holdings:
            top_h = holdings[0]
            if top_h["position_pct"] >= 20.0:
                alerts.append(
                    {
                        "level": "warning",
                        "title": f"单股集中度：{top_h['name']} 占比 {top_h['position_pct']:.1f}%",
                        "detail": "已超过 20% 预设风控阈值，建议关注仓位平衡。",
                    }
                )
            best_h = max(holdings, key=lambda x: x["unrealized_pnl_pct"])
            if best_h["unrealized_pnl_pct"] >= 20.0:
                alerts.append(
                    {
                        "level": "info",
                        "title": f"止盈关注：{best_h['name']} 浮盈 +{best_h['unrealized_pnl_pct']:.1f}%",
                        "detail": "涨幅显著，可结合筹码分布 CYQ 与 KDJ 评估分批止盈。",
                    }
                )
            worst_h = min(holdings, key=lambda x: x["unrealized_pnl_pct"])
            if worst_h["unrealized_pnl_pct"] <= -8.0:
                alerts.append(
                    {
                        "level": "danger",
                        "title": f"止损关注：{worst_h['name']} 浮亏 {worst_h['unrealized_pnl_pct']:.1f}%",
                        "detail": "已触及 -8% 回撤提示线，建议核对支撑位与基本面。",
                    }
                )
        alerts.append(
            {
                "level": "link",
                "title": "点击行内「K线」联动查看筹码分布 CYQ",
                "detail": "直达 K 线与行情分析工作台，辅助加减仓决策。",
            }
        )

        recent_trades = list(reversed(enriched_trades))[:5]
        equity_curve = self._build_equity_curve(raw_trades, curve_range)

        return {
            "summary": {
                "total_equity": _round2(total_equity),
                "market_value": _round2(total_market_value),
                "cash": _round2(cash),
                "position_ratio_pct": _round2(position_ratio_pct),
                "today_pnl": _round2(total_today_pnl),
                "today_pnl_pct": _round2(today_pnl_pct),
                "unrealized_pnl": _round2(total_unrealized),
                "unrealized_pnl_pct": _round2(total_unrealized_pct),
                "realized_pnl": _round2(realized_pnl),
                "total_cost": _round2(total_cost_value),
                "total_fee": _round2(total_fee),
                "holding_count": len(holdings),
                "holding_profit_count": holding_profit_count,
                "holding_loss_count": holding_loss_count,
                "trade_count": len(enriched_trades),
                "closed_trade_count": closed_trades,
                "win_count": win_count,
                "loss_count": loss_count,
                "win_rate_pct": _round2(win_rate_pct),
                "profit_loss_ratio": _round2(profit_loss_ratio),
            },
            "holdings": holdings,
            "recent_trades": recent_trades,
            "allocation": {
                "industry": _build_allocation("industry"),
                "board": _build_allocation("board_label"),
            },
            "equity_curve": equity_curve,
            "alerts": alerts,
        }

    def list_trades(
        self,
        *,
        search: str | None = None,
        trade_type: str | None = None,
        date_range: str | None = None,
        strategy_tag: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Return filtered, paginated trade history with summary metrics."""
        raw_trades = self.duckdb_store.list_portfolio_trades()
        (_, _, _, _, _, _, _, _, enriched_trades) = self._replay_ledger(raw_trades)

        symbols = sorted({str(t["symbol"]) for t in enriched_trades if t.get("symbol")})
        stock_meta = self.duckdb_store.get_stock_metadata_bulk(symbols)
        all_tags: set[str] = set()
        for tr in enriched_trades:
            sym = tr.get("symbol")
            if sym:
                meta = stock_meta.get(sym, {})
                tr["stock_name"] = meta.get("name") or sym
                tr["board"] = classify_board(sym)
                tr["board_label"] = _BOARD_LABELS.get(tr["board"], "其他")
            else:
                tr["stock_name"] = "现金账户"
                tr["board"] = None
                tr["board_label"] = None
            if tr.get("strategy_tag"):
                all_tags.add(str(tr["strategy_tag"]))

        # Reverse chronological for display
        filtered = list(reversed(enriched_trades))

        if trade_type and trade_type != "all":
            if trade_type == "other":
                filtered = [
                    t
                    for t in filtered
                    if t["trade_type"] in (
                        PortfolioTradeType.DIVIDEND.value,
                        PortfolioTradeType.CASH_IN.value,
                        PortfolioTradeType.CASH_OUT.value,
                    )
                ]
            else:
                filtered = [t for t in filtered if t["trade_type"] == trade_type]

        today = datetime.now(tz=_MARKET_TZ).date()
        if date_range == "30d":
            cutoff = today - timedelta(days=30)
            filtered = [t for t in filtered if t["trade_date"] >= cutoff]
        elif date_range == "90d":
            cutoff = today - timedelta(days=90)
            filtered = [t for t in filtered if t["trade_date"] >= cutoff]
        elif date_range == "ytd":
            cutoff = date(today.year, 1, 1)
            filtered = [t for t in filtered if t["trade_date"] >= cutoff]

        if strategy_tag and strategy_tag != "all":
            filtered = [t for t in filtered if t.get("strategy_tag") == strategy_tag]

        if search and search.strip():
            kw = search.strip().lower()
            filtered = [
                t
                for t in filtered
                if kw in str(t.get("symbol") or "").lower()
                or kw in str(t.get("stock_name") or "").lower()
                or kw in str(t.get("note") or "").lower()
                or kw in str(t.get("strategy_tag") or "").lower()
            ]

        realized_sum = sum(float(t["realized_pnl"]) for t in filtered if t.get("realized_pnl") is not None)
        fee_sum = sum(float(t["fee"]) for t in filtered)
        wins = sum(
            1
            for t in filtered
            if t["trade_type"] == PortfolioTradeType.SELL.value and (t.get("realized_pnl") or 0.0) > 0
        )
        losses = sum(
            1
            for t in filtered
            if t["trade_type"] == PortfolioTradeType.SELL.value and (t.get("realized_pnl") or 0.0) < 0
        )
        closed = wins + losses
        win_rate = (wins / closed * 100.0) if closed > 0 else 0.0

        total = len(filtered)
        page_items = filtered[offset : offset + limit]
        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "summary": {
                "count": total,
                "realized_pnl": _round2(realized_sum),
                "total_fee": _round2(fee_sum),
                "win_count": wins,
                "loss_count": losses,
                "win_rate_pct": _round2(win_rate),
            },
            "strategy_tags": sorted(all_tags),
            "items": page_items,
        }

    def create_trade(self, payload: PortfolioTradeCreate) -> dict[str, Any]:
        """Insert one trade into the ledger and return a small confirmation record.

        Returns:
            Dict with the new record ``id`` plus the normalized ``trade_type`` and ``symbol``.
        """
        trade_id = self.duckdb_store.insert_portfolio_trade(payload)
        return {"id": trade_id, "trade_type": payload.trade_type.value, "symbol": payload.symbol}

    def update_trade(self, trade_id: int, payload: PortfolioTradeCreate) -> bool:
        return self.duckdb_store.update_portfolio_trade(trade_id, payload)

    def delete_trade(self, trade_id: int) -> bool:
        """Delete the stored trade identified by ``trade_id`` and return whether a row was removed."""
        return self.duckdb_store.delete_portfolio_trade(trade_id)

    def export_trades_csv(self) -> str:
        """Export all portfolio trades as UTF-8 CSV."""
        result = self.list_trades(limit=100000, offset=0)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            [
                "trade_date",
                "trade_type",
                "symbol",
                "stock_name",
                "price",
                "quantity",
                "amount",
                "fee",
                "realized_pnl",
                "sync_cash",
                "strategy_tag",
                "note",
            ]
        )
        for item in result["items"]:
            writer.writerow(
                [
                    item["trade_date"].isoformat() if isinstance(item["trade_date"], date) else item["trade_date"],
                    item["trade_type"],
                    item.get("symbol") or "",
                    item.get("stock_name") or "",
                    item["price"],
                    item["quantity"],
                    item["amount"],
                    item["fee"],
                    "" if item.get("realized_pnl") is None else item["realized_pnl"],
                    "true" if item.get("sync_cash", True) else "false",
                    item.get("strategy_tag") or "",
                    item.get("note") or "",
                ]
            )
        return buf.getvalue()

    def import_trades_csv(self, csv_text: str) -> dict[str, Any]:
        """Parse and insert trades from a CSV string.

        Rows that fail validation or parsing are skipped and reported in ``errors`` as a line
        number plus a fixed reason, without the row's values; storage failures abort the import
        and roll back every valid row, so a failed import never leaves a partially written ledger.
        An import with no valid rows writes nothing and does not open a transaction.

        Raises:
            PortfolioImportError: The storage layer failed while writing the validated rows.
        """
        cleaned = csv_text.lstrip("\ufeff")
        reader = csv.DictReader(io.StringIO(cleaned))
        pending: list[PortfolioTradeCreate] = []
        errors: list[str] = []
        for idx, row in enumerate(reader, start=2):
            raw_type = (row.get("trade_type") or "").strip().lower()
            try:
                raw_date = (row.get("trade_date") or "").strip()
                raw_sync = (row.get("sync_cash") or "true").strip().lower()
                payload = PortfolioTradeCreate(
                    trade_type=PortfolioTradeType(raw_type),
                    symbol=(row.get("symbol") or "").strip() or None,
                    trade_date=date.fromisoformat(raw_date),
                    price=float(row.get("price") or 0.0),
                    quantity=float(row.get("quantity") or 0.0),
                    fee=float(row.get("fee") or 0.0),
                    sync_cash=raw_sync not in {"false", "0", "no"},
                    strategy_tag=(row.get("strategy_tag") or "").strip() or None,
                    note=(row.get("note") or "").strip() or None,
                )
                pending.append(payload)
            except (ValueError, KeyError, TypeError) as exc:
                # Validation messages echo the rejected value (e.g. an unknown trade type or symbol),
                # which is the user's own trade history, so neither the log nor the response carries it.
                logger.warning(
                    "portfolio_trade_csv_row_invalid line={} error_type={}",
                    idx,
                    type(exc).__name__,
                )
                errors.append(f"line {idx}: invalid trade row")
        imported = 0
        if pending:
            try:
                with self.duckdb_store.transaction():
                    self.duckdb_store.insert_portfolio_trades(pending)
            except Exception as exc:
                logger.exception("portfolio_trades_import_rolled_back rows={}", len(pending))
                raise PortfolioImportError(f"failed to store {len(pending)} trades") from exc
            imported = len(pending)
        return {"imported": imported, "failed": len(errors), "errors": errors[:10]}
