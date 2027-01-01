"""Orchestrates multi-platform fetching, checkpoints, and DuckDB/Parquet persistence."""

import asyncio
import multiprocessing
import os
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from contextlib import AbstractContextManager, nullcontext
from datetime import date, datetime, timedelta, timezone
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from ashare_crawler.models.market import (
    ALL_ADJUST_TYPES,
    AdjustType,
    AuctionTick,
    BoardType,
    IntradayBar,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
)
from ashare_crawler.models.market_overview import DEFAULT_MARKET_INDICES
from ashare_crawler.models.symbol import (
    Symbol,
    is_board_code,
    is_index_symbol,
    normalize_board_code,
    normalize_kline_symbol,
)
from ashare_crawler.providers.base import BaseProvider, ProviderError, UnsupportedProviderError
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.services.cyq import (
    DEFAULT_CYQ_BINS,
    DEFAULT_CYQ_DECAY,
    DEFAULT_CYQ_WINDOW,
    calculate_cyq_records,
    compute_cyq_worker_task,
)
from ashare_crawler.services.indicators import (
    ALL_INDICATOR_COLUMNS,
    SUPPORTED_INDICATORS,
    build_indicator_rows_from_series,
    compute_indicators_from_series,
)
from ashare_crawler.services.market_overview_service import MarketOverviewService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore, cyq_bucket

# A raised sub-sync of ``retry_failed_items`` is counted as a failed group only for these
# expected failures (upstream errors, timeouts, disk/Parquet/DuckDB errors, invalid data).
# Anything else, such as a programming error or cancellation, propagates.
_RETRY_SUB_SYNC_ERRORS = (
    ProviderError,
    httpx.HTTPError,
    TimeoutError,
    OSError,
    ValueError,
    duckdb.Error,
)

# Failures that are expected while syncing intraday bars (upstream errors, timeouts,
# disk/Parquet write errors, invalid data). Anything else, such as a programming error
# or cancellation, propagates instead of being hidden behind a "failed" item count.
_INTRADAY_SYNC_ERRORS = (ProviderError, TimeoutError, OSError, ValueError)

# Failures that are expected while syncing one market index (upstream errors surfaced by the
# router, timeouts, disk/Parquet/DuckDB errors, invalid data). Anything else, such as a
# programming error or cancellation, propagates instead of being hidden behind a "failed" count.
_MARKET_ITEM_SYNC_ERRORS = (
    ProviderError,
    TimeoutError,
    OSError,
    ValueError,
    RuntimeError,
    duckdb.Error,
)


def _realtime_quotes_to_daily_bars(quotes: Sequence[RealtimeQuote]) -> list[KlineBar]:
    """Convert active real-time quotes into same-day `1d` K-line bars (`qfq` and `none`).

    Suspended / unopened symbols (non-positive OHLC or zero volume) are skipped so
    they never inject synthetic zero-volume bars into daily K-line history. ``hfq``
    is intentionally excluded because unadjusted live prices cannot be written directly
    to a back-adjusted series without distorting historical continuity.
    """
    bars: list[KlineBar] = []
    for q in quotes:
        if (
            q.price <= 0
            or q.open is None
            or q.open <= 0
            or q.high is None
            or q.high <= 0
            or q.low is None
            or q.low <= 0
            or q.volume <= 0
        ):
            continue

        trade_dt = q.quote_time.date()
        open_p = float(q.open)
        close_p = float(q.price)
        high_p = max(float(q.high), open_p, close_p)
        low_p = min(float(q.low), open_p, close_p)

        prev_close = q.prev_close
        if prev_close is not None and prev_close > 0:
            change_amount: float | None = round(close_p - prev_close, 4)
            pct_change: float | None = (
                q.pct_change
                if q.pct_change is not None
                else round((close_p - prev_close) / prev_close * 100.0, 2)
            )
            amplitude: float | None = round((high_p - low_p) / prev_close * 100.0, 2)
        else:
            change_amount = None
            pct_change = q.pct_change
            amplitude = None

        adjust_targets = (
            (AdjustType.NONE,)
            if is_index_symbol(q.symbol)
            else (AdjustType.QFQ, AdjustType.NONE)
        )
        for adj in adjust_targets:
            bars.append(
                KlineBar(
                    symbol=q.symbol,
                    period=KlinePeriod.DAILY,
                    adjust=adj,
                    trade_date=trade_dt,
                    open=open_p,
                    high=high_p,
                    low=low_p,
                    close=close_p,
                    volume=float(q.volume),
                    amount=float(q.amount) if q.amount and q.amount > 0 else 0.0,
                    amplitude=amplitude,
                    pct_change=pct_change,
                    change_amount=change_amount,
                    turnover_rate=q.turnover_rate,
                    source=q.source,
                )
            )
    return bars


class SyncService:
    """Coordinates incremental and full stock data synchronization."""

    def __init__(
        self,
        router: FailoverRouter,
        parquet_store: ParquetStore,
        duckdb_store: DuckDBStore,
        max_concurrency: int = 4,
        default_adjusts: list[AdjustType] | None = None,
        auction_max_concurrency: int = 2,
    ) -> None:
        self.router = router
        self.parquet_store = parquet_store
        self.duckdb_store = duckdb_store
        self.max_concurrency = max(1, max_concurrency)
        self.auction_max_concurrency = max(1, auction_max_concurrency)
        self.default_adjusts = (
            list(default_adjusts) if default_adjusts else list(ALL_ADJUST_TYPES)
        )

    @staticmethod
    def _board_provider_for_code(code: str) -> str | None:
        """Infer the owning provider for a prefixed board code (tdx_*, ths_*, BK*)."""
        lower = code.lower()
        if lower.startswith("tdx_"):
            return "eltdx"
        if lower.startswith("ths_"):
            return "ths"
        if code.upper().startswith("BK"):
            return "eastmoney"
        return None

    def _supported_board_prefixes_hint(self, preferred_provider: str | None) -> str:
        """Describe supported board code prefixes for empty-target error messages."""
        if preferred_provider == "eastmoney":
            return "BK*"
        if preferred_provider == "eltdx":
            return "tdx_*"
        if preferred_provider == "ths":
            return "ths_*"
        prefixes: list[str] = []
        if "eltdx" in self.router.providers:
            prefixes.append("tdx_*")
        if "ths" in self.router.providers:
            prefixes.append("ths_*")
        return "/".join(prefixes) if prefixes else "tdx_*/ths_*"

    async def sync_stock_list(self, preferred_provider: str | None = None) -> dict[str, object]:
        job_id = f"stocks-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "stock_list", 1)
        try:
            stocks = await self.router.execute(
                "stock_list",
                lambda p: p.fetch_stock_list(),
                preferred_provider=preferred_provider,
                load_balance=(preferred_provider is None),
            )
            active_stocks = [s for s in stocks if s.status.lower() != "delisted"]
            active_symbols = [s.symbol for s in active_stocks]
            covered_markets = sorted({s.market.upper() for s in active_stocks if s.market})

            def _persist_stock_list() -> tuple[int, int]:
                upserted = self.duckdb_store.upsert_stocks(stocks)
                marked_delisted = 0
                if (
                    active_symbols
                    and covered_markets
                    and hasattr(self.duckdb_store, "mark_missing_stocks_delisted")
                ):
                    marked_delisted = self.duckdb_store.mark_missing_stocks_delisted(
                        active_symbols=active_symbols,
                        markets=covered_markets,
                    )
                return upserted, marked_delisted

            if hasattr(self.duckdb_store, "transaction"):
                with self.duckdb_store.transaction():
                    count, delisted_count = _persist_stock_list()
            else:
                # 两步写库必须原子完成：缺少事务支持时拒绝写入，避免留下
                # “股票列表已更新但退市标记未同步”的半成品状态。
                raise RuntimeError("duckdb_store 不支持事务，拒绝在无事务情况下写入股票列表")

            msg = f"Synced {count} stocks"
            if delisted_count > 0:
                msg += f", marked {delisted_count} delisted"
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=1,
                message=msg,
                finished=True,
            )
            return {"job_id": job_id, "count": count, "marked_delisted": delisted_count}
        except Exception as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=1,
                message=str(exc),
                finished=True,
            )
            raise

    async def sync_klines(
        self,
        symbols: list[str],
        periods: list[KlinePeriod] | None = None,
        adjusts: list[AdjustType] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        incremental: bool = True,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        target_periods = periods or [KlinePeriod.DAILY]
        target_adjusts = list(adjusts) if adjusts else list(self.default_adjusts)
        normalized_symbols = [normalize_kline_symbol(s) for s in symbols]
        end_dt = end_date or date.today()
        default_start = start_date or (end_dt - timedelta(days=365))

        tasks_spec: list[tuple[str, KlinePeriod, AdjustType]] = []
        for sym in normalized_symbols:
            sym_adjusts = [AdjustType.NONE] if is_board_code(sym) else target_adjusts
            for period in target_periods:
                for adj in sym_adjusts:
                    tasks_spec.append((sym, period, adj))

        job_id = f"kline-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "kline", len(tasks_spec))

        checkpoints: dict[tuple[str, str, str], date] = {}
        if incremental and start_date is None and tasks_spec:
            query_adjusts = list(dict.fromkeys([*target_adjusts, AdjustType.NONE]))
            if hasattr(self.duckdb_store, "get_checkpoints_bulk"):
                checkpoints = await asyncio.to_thread(
                    self.duckdb_store.get_checkpoints_bulk,
                    normalized_symbols,
                    target_periods,
                    query_adjusts,
                )
            else:
                for sym, period, adj in tasks_spec:
                    ckpt = self.duckdb_store.get_checkpoint(sym, period, adj)
                    if ckpt is not None:
                        checkpoints[(sym, period.value, adj.value)] = ckpt

        completed = 0
        skipped = 0
        stale = 0
        failed = 0
        bars_written = 0
        cyq_rows = 0
        indicator_rows = 0
        cyq_targets: dict[tuple[str, AdjustType], tuple[date, date]] = {}
        indicator_targets: set[tuple[str, KlinePeriod, AdjustType]] = set()
        errors: list[str] = []

        pending_tasks: list[tuple[str, KlinePeriod, AdjustType, date]] = []
        for sym, period, adj in tasks_spec:
            eff_start = default_start
            if incremental and start_date is None:
                ckpt = checkpoints.get((sym, period.value, adj.value))
                if ckpt is not None:
                    if ckpt >= end_dt:
                        skipped += 1
                        completed += 1
                        continue
                    # Re-fetch a small overlap window to capture late adjustments/current week/month
                    overlap_days = 7 if period == KlinePeriod.DAILY else 35
                    eff_start = max(default_start, ckpt - timedelta(days=overlap_days))
            pending_tasks.append((sym, period, adj, eff_start))

        def _format_summary(prefix: str = "") -> str:
            parts = [f"bars={bars_written}", f"ok={completed}", f"failed={failed}"]
            if skipped > 0:
                parts.append(f"skipped={skipped}")
            if stale > 0:
                parts.append(f"stale={stale}")
            body = ", ".join(parts)
            return f"{prefix}{body}" if prefix else body

        def _persist_batch(
            batch_bars: list[KlineBar],
            checkpoint_updates: list[tuple[str, KlinePeriod, AdjustType, date]],
        ) -> int:
            written = self.parquet_store.save_klines(batch_bars)

            def _persist_duckdb() -> None:
                if hasattr(self.duckdb_store, "upsert_stock_latest_klines"):
                    self.duckdb_store.upsert_stock_latest_klines(batch_bars)
                if checkpoint_updates:
                    if hasattr(self.duckdb_store, "update_checkpoints_bulk"):
                        self.duckdb_store.update_checkpoints_bulk(checkpoint_updates)
                    else:
                        for sym, period, adj, max_dt in checkpoint_updates:
                            self.duckdb_store.update_checkpoint(sym, period, adj, max_dt)

            if hasattr(self.duckdb_store, "transaction"):
                with self.duckdb_store.transaction():
                    _persist_duckdb()
            else:
                _persist_duckdb()
            return written

        if pending_tasks:
            work_queue: asyncio.Queue[tuple[str, KlinePeriod, AdjustType, date]] = asyncio.Queue()
            for item in pending_tasks:
                work_queue.put_nowait(item)

            Outcome = tuple[str, KlinePeriod, AdjustType, list[KlineBar], str | None]
            flush_size = 100
            flush_queue: asyncio.Queue[list[Outcome] | None] = asyncio.Queue(maxsize=2)
            buffer: list[Outcome] = []

            async def _flusher() -> None:
                nonlocal completed, failed, stale, bars_written
                while True:
                    batch = await flush_queue.get()
                    if batch is None:
                        return
                    successes: list[tuple[str, KlinePeriod, AdjustType, list[KlineBar]]] = []
                    batch_bars: list[KlineBar] = []
                    for sym, period, adj, bars, err in batch:
                        if err is not None:
                            failed += 1
                            errors.append(f"{sym}({period.value}/{adj.value}): {err}")
                            self.duckdb_store.record_sync_failure(
                                "kline",
                                sym,
                                err,
                                period=period.value,
                                adjust=adj.value,
                            )
                            continue
                        successes.append((sym, period, adj, bars))
                        batch_bars.extend(bars)

                    if batch_bars:
                        checkpoint_updates = [
                            (sym, period, adj, max(b.trade_date for b in bars))
                            for sym, period, adj, bars in successes
                            if bars
                        ]
                        try:
                            written = await asyncio.to_thread(
                                _persist_batch, batch_bars, checkpoint_updates
                            )
                            bars_written += written
                            completed += len(successes)
                            for sym, period, adj, bars in successes:
                                max_dt = max(b.trade_date for b in bars) if bars else None
                                none_ckpt = (
                                    checkpoints.get((sym, period.value, AdjustType.NONE.value))
                                    if incremental
                                    and period == KlinePeriod.DAILY
                                    and adj != AdjustType.NONE
                                    and not is_board_code(sym)
                                    else None
                                )
                                is_stale = (
                                    max_dt is not None
                                    and none_ckpt is not None
                                    and max_dt < none_ckpt
                                )
                                if is_stale:
                                    stale += 1
                                    self.duckdb_store.record_sync_failure(
                                        "kline",
                                        sym,
                                        f"stale {adj.value} daily kline: latest={max_dt}, expected>={none_ckpt}",
                                        period=period.value,
                                        adjust=adj.value,
                                    )
                                else:
                                    self.duckdb_store.clear_sync_failure(
                                        "kline", sym, period=period.value, adjust=adj.value
                                    )
                                if bars:
                                    indicator_targets.add((sym, period, adj))
                                if period == KlinePeriod.DAILY and bars and not is_board_code(sym):
                                    if max_dt is None:
                                        raise ValueError(
                                            f"stale check: missing max trade_date for {sym} ({adj.value})"
                                        )
                                    min_dt = min(b.trade_date for b in bars)
                                    key = (sym, adj)
                                    if key in cyq_targets:
                                        prev_min, prev_max = cyq_targets[key]
                                        cyq_targets[key] = (min(prev_min, min_dt), max(prev_max, max_dt))
                                    else:
                                        cyq_targets[key] = (min_dt, max_dt)
                        except (OSError, ValueError, RuntimeError) as exc:
                            failed += len(successes)
                            errors.append(f"batch save failed: {exc}")
                            logger.exception(f"Failed to persist kline batch: {exc}")
                            for sym, period, adj, _ in successes:
                                self.duckdb_store.record_sync_failure(
                                    "kline",
                                    sym,
                                    f"batch save failed: {exc}",
                                    period=period.value,
                                    adjust=adj.value,
                                )
                    else:
                        completed += len(successes)
                        for sym, period, adj, _ in successes:
                            self.duckdb_store.clear_sync_failure(
                                "kline", sym, period=period.value, adjust=adj.value
                            )

                    await asyncio.to_thread(
                        self.duckdb_store.update_job,
                        job_id,
                        completed_items=completed,
                        failed_items=failed,
                        message=_format_summary("progress: "),
                    )

            async def _worker() -> None:
                async def _fetch_board_kline(provider: BaseProvider) -> list[KlineBar]:
                    return await provider.fetch_board_kline(sym, period, eff_start, end_dt)

                async def _fetch_kline(provider: BaseProvider) -> list[KlineBar]:
                    return await provider.fetch_kline(sym, period, eff_start, end_dt, adj)

                while True:
                    try:
                        sym, period, adj, eff_start = work_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    try:
                        if is_board_code(sym):
                            eff_provider = preferred_provider or self._board_provider_for_code(sym)
                            bars = await self.router.execute(
                                "board_kline",
                                _fetch_board_kline,
                                preferred_provider=eff_provider,
                                load_balance=(eff_provider is None),
                            )
                        else:
                            bars = await self.router.execute(
                                "kline",
                                _fetch_kline,
                                preferred_provider=preferred_provider,
                                load_balance=(preferred_provider is None),
                            )
                        outcome: Outcome = (sym, period, adj, bars, None)
                    except ProviderError as exc:
                        logger.warning(
                            f"Failed kline sync for {sym} {period.value} {adj.value}: {exc}"
                        )
                        outcome = (sym, period, adj, [], str(exc))

                    buffer.append(outcome)
                    if len(buffer) >= flush_size:
                        to_flush = list(buffer)
                        buffer.clear()
                        await _put(to_flush)

            worker_count = min(self.max_concurrency, len(pending_tasks))
            flusher_task = asyncio.create_task(_flusher())

            async def _put(item: list[Outcome] | None) -> None:
                put_task = asyncio.create_task(flush_queue.put(item))
                try:
                    done, _ = await asyncio.wait(
                        {put_task, flusher_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if flusher_task in done and (not put_task.done() or put_task.cancelled()):
                        put_task.cancel()
                        await asyncio.gather(put_task, return_exceptions=True)
                        await flusher_task
                        raise RuntimeError("flusher stopped unexpectedly")
                    await put_task
                finally:
                    if not put_task.done():
                        put_task.cancel()
                        await asyncio.gather(put_task, return_exceptions=True)

            workers = [asyncio.create_task(_worker()) for _ in range(worker_count)]
            try:
                remaining: set[asyncio.Task[None]] = {flusher_task, *workers}
                while remaining:
                    if all(worker.done() for worker in workers):
                        break
                    done, remaining = await asyncio.wait(
                        remaining, return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in done:
                        if task.cancelled():
                            raise asyncio.CancelledError
                        exc = task.exception()
                        if exc is not None:
                            raise exc
                        if task is flusher_task:
                            raise RuntimeError("flusher stopped unexpectedly")
                if buffer:
                    to_flush = list(buffer)
                    buffer.clear()
                    await _put(to_flush)
                await _put(None)
                await flusher_task
            except BaseException as exc:
                self.duckdb_store.update_job(
                    job_id,
                    status="failed",
                    completed_items=completed,
                    failed_items=failed,
                    message=f"{_format_summary()} | aborted: {exc}",
                    finished=True,
                )
                raise
            finally:
                for task in (flusher_task, *workers):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(flusher_task, *workers, return_exceptions=True)

        if bars_written > 0:
            await asyncio.to_thread(self.duckdb_store.refresh_views)

        if (
            indicator_targets
            and hasattr(self.parquet_store, "save_indicators")
            and hasattr(self.parquet_store, "kline_files")
        ):
            try:
                indicator_rows = await asyncio.to_thread(
                    self._compute_and_store_indicators_for_targets,
                    indicator_targets,
                )
                if indicator_rows > 0:
                    await asyncio.to_thread(self.duckdb_store.refresh_views)
            except (OSError, ValueError, RuntimeError) as exc:
                logger.warning(f"Post-kline automatic indicator calculation failed: {exc}")

        if (
            cyq_targets
            and hasattr(self.duckdb_store, "upsert_stock_cyq")
            and hasattr(self.duckdb_store, "query_klines_with_ma")
        ):
            try:
                cyq_rows = await asyncio.to_thread(
                    self._compute_and_store_cyq_for_targets,
                    cyq_targets,
                )
            except (OSError, ValueError, RuntimeError, duckdb.Error) as exc:
                logger.warning(f"Post-kline automatic CYQ calculation failed: {exc}")

        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = _format_summary()
        if indicator_rows > 0:
            msg += f", indicators={indicator_rows}"
        if cyq_rows > 0:
            msg += f", cyq={cyq_rows}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "bars_written": bars_written,
            "indicator_rows": indicator_rows,
            "cyq_rows": cyq_rows,
            "completed": completed,
            "skipped": skipped,
            "stale": stale,
            "failed": failed,
        }

    def _load_bars_for_cyq(
        self,
        symbol: str,
        adjust: AdjustType,
        min_dt: date | None,
        max_dt: date | None,
        window: int,
    ) -> list[KlineBar]:
        """Load daily K-lines for CYQ calculation without truncating warmup bars at page limits."""
        page_size = 5000
        warmup_calendar_days = int(window * 1.8) + 45
        warmup_start = (
            min_dt - timedelta(days=warmup_calendar_days) if min_dt is not None else None
        )
        bars_by_date: dict[date, KlineBar] = {}
        page_end = max_dt
        while True:
            page = self.duckdb_store.query_klines_with_ma(
                symbol=symbol,
                period=KlinePeriod.DAILY,
                adjust=adjust,
                start_date=warmup_start,
                end_date=page_end,
                ma_periods=[],
                limit=page_size,
            )
            if not page:
                break
            for bar in page:
                bars_by_date[bar.trade_date] = bar
            if len(page) < page_size:
                break
            earliest = min(b.trade_date for b in page)
            if warmup_start is not None and earliest <= warmup_start:
                break
            page_end = earliest - timedelta(days=1)

        if min_dt is not None and window > 1:
            preceding = sum(1 for dt in bars_by_date if dt < min_dt)
            missing_warmup = (window - 1) - preceding
            if missing_warmup > 0:
                older_end = (
                    min(bars_by_date) - timedelta(days=1)
                    if bars_by_date
                    else min_dt - timedelta(days=1)
                )
                extra = self.duckdb_store.query_klines_with_ma(
                    symbol=symbol,
                    period=KlinePeriod.DAILY,
                    adjust=adjust,
                    start_date=None,
                    end_date=older_end,
                    ma_periods=[],
                    limit=missing_warmup,
                )
                for bar in extra:
                    bars_by_date[bar.trade_date] = bar

        return [bars_by_date[dt] for dt in sorted(bars_by_date)]

    def _build_cyq_worker_tasks(
        self,
        sym_ranges: list[tuple[str, tuple[date | None, date | None]]],
        files: list[Any],
        *,
        adjust: AdjustType,
        window: int,
        bins: int,
        decay: float,
    ) -> tuple[list[tuple[Any, ...]], int]:
        """Load Parquet bars for a bounded chunk of symbols and build CYQ worker tasks.

        Returns ``(worker_tasks, empty_symbols)``. Symbol and date filters are pushed down
        to the Parquet reads so only the bars a symbol can need (its target range plus a
        warmup lookback) are materialised.

        Raises:
            RuntimeError: If any Parquet file cannot be read (``OSError`` or
                ``pyarrow.ArrowException``). The message contains the file path and the
                underlying error. The caller aborts the chunk before writing to
                ``stock_cyq``.
        """
        warmup_calendar_days = int(window * 1.8) + 60
        filters: list[tuple[str, str, Any]] = [
            ("period", "=", KlinePeriod.DAILY.value),
            ("adjust", "=", adjust.value),
            ("symbol", "in", [sym for sym, _ in sym_ranges]),
        ]
        min_starts = [rng[0] for _, rng in sym_ranges]
        if all(d is not None for d in min_starts):
            filters.append(
                ("trade_date", ">=", min(d for d in min_starts if d is not None) - timedelta(days=warmup_calendar_days))
            )

        series_by_symbol: dict[
            str, dict[date, tuple[float, float, float, float, float | None]]
        ] = defaultdict(dict)
        for path in files:
            try:
                tbl = pq.read_table(
                    path,
                    columns=[
                        "symbol",
                        "period",
                        "adjust",
                        "trade_date",
                        "open",
                        "high",
                        "low",
                        "close",
                        "turnover_rate",
                    ],
                    filters=filters,
                )
            except (OSError, pa.ArrowException) as exc:
                # Abort before any stock_cyq write: skipping the file would make its dates
                # look "skipped" and delete valid stored rows.
                raise RuntimeError(f"failed to read parquet file {path}: {exc}") from exc
            if tbl.num_rows == 0:
                continue
            sym_col = tbl.column("symbol").to_pylist()
            dt_col = tbl.column("trade_date").to_pylist()
            op_col = tbl.column("open").to_pylist()
            hi_col = tbl.column("high").to_pylist()
            lo_col = tbl.column("low").to_pylist()
            cl_col = tbl.column("close").to_pylist()
            tr_col = tbl.column("turnover_rate").to_pylist()
            for sym, dt, op, hi, lo, cl, tr in zip(
                sym_col, dt_col, op_col, hi_col, lo_col, cl_col, tr_col, strict=True
            ):
                if dt is None or op is None or hi is None or lo is None or cl is None:
                    continue
                op_f, hi_f, lo_f, cl_f = float(op), float(hi), float(lo), float(cl)
                series_by_symbol[str(sym)][dt] = (
                    op_f,
                    hi_f,
                    lo_f,
                    cl_f,
                    None if tr is None else float(tr),
                )

        worker_tasks: list[tuple[Any, ...]] = []
        empty_syms = 0
        for sym_name, (min_dt, max_dt) in sym_ranges:
            by_date = series_by_symbol.get(sym_name)
            if not by_date:
                empty_syms += 1
                continue
            if min_dt is not None or max_dt is not None:
                lower = (
                    min_dt - timedelta(days=warmup_calendar_days)
                    if min_dt is not None
                    else None
                )
                by_date = {
                    dt: vals
                    for dt, vals in by_date.items()
                    if (lower is None or dt >= lower) and (max_dt is None or dt <= max_dt)
                }
                if not by_date:
                    empty_syms += 1
                    continue
            dates = sorted(by_date)
            worker_tasks.append(
                (
                    sym_name,
                    adjust.value,
                    dates,
                    [by_date[d][0] for d in dates],
                    [by_date[d][1] for d in dates],
                    [by_date[d][2] for d in dates],
                    [by_date[d][3] for d in dates],
                    [by_date[d][4] for d in dates],
                    min_dt,
                    max_dt,
                    window,
                    bins,
                    decay,
                )
            )
        return worker_tasks, empty_syms

    def _compute_and_store_cyq_fast(
        self,
        targets: Mapping[tuple[str, AdjustType], tuple[date | None, date | None]],
        *,
        window: int = DEFAULT_CYQ_WINDOW,
        bins: int = DEFAULT_CYQ_BINS,
        decay: float = DEFAULT_CYQ_DECAY,
        progress_cb: Callable[[int, int], None] | None = None,
    ) -> int:
        """Fast batch CYQ computation reading Parquet directly and parallelizing NumPy math.

        Symbols are processed in bounded chunks. For each chunk every worker result is
        collected first, then that chunk's ``delete_stock_cyq_dates`` and
        ``upsert_stock_cyq_rows`` calls run inside one DuckDB transaction, so a failed
        worker or read never leaves holes in ``stock_cyq``.
        """
        by_adjust: dict[AdjustType, dict[str, tuple[date | None, date | None]]] = defaultdict(dict)
        for (sym, adj), dt_range in targets.items():
            by_adjust[adj][sym] = dt_range

        total_written = 0
        done_targets = 0
        read_chunk_size = 200
        warmup_calendar_days = int(window * 1.8) + 60
        max_workers = min(10, max(1, (os.cpu_count() or 4) - 1))
        has_delete = hasattr(self.duckdb_store, "delete_stock_cyq_dates")

        for adj, sym_ranges in by_adjust.items():
            min_starts = [r[0] for r in sym_ranges.values()]
            max_ends = [r[1] for r in sym_ranges.values()]
            start_year = (
                (min(d for d in min_starts if d is not None) - timedelta(days=warmup_calendar_days)).year
                if all(d is not None for d in min_starts)
                else None
            )
            end_year = (
                max(d for d in max_ends if d is not None).year
                if all(d is not None for d in max_ends)
                else None
            )

            files = self.parquet_store.kline_files(
                period=KlinePeriod.DAILY,
                adjust=adj,
                start_year=start_year,
                end_year=end_year,
            )
            if not files:
                done_targets += len(sym_ranges)
                if progress_cb is not None:
                    progress_cb(done_targets, total_written)
                continue

            sym_items = sorted(sym_ranges.items(), key=lambda item: (cyq_bucket(item[0]), item[0]))
            pool_ctx: AbstractContextManager[ProcessPoolExecutor | None] = (
                ProcessPoolExecutor(
                    max_workers=max_workers,
                    mp_context=multiprocessing.get_context("spawn"),
                )
                if len(sym_items) >= 64 and max_workers > 1
                else nullcontext(None)
            )
            with pool_ctx as pool:
                for offset in range(0, len(sym_items), read_chunk_size):
                    chunk_started = time.monotonic()
                    worker_tasks, empty_syms = self._build_cyq_worker_tasks(
                        sym_items[offset : offset + read_chunk_size],
                        files,
                        adjust=adj,
                        window=window,
                        bins=bins,
                        decay=decay,
                    )
                    done_targets += empty_syms
                    read_seconds = time.monotonic() - chunk_started

                    # Drain every result before writing Parquet so a worker exception
                    # aborts the chunk with persisted CYQ partitions untouched.
                    if pool is not None:
                        results = list(pool.map(compute_cyq_worker_task, worker_tasks, chunksize=8))
                    else:
                        results = [compute_cyq_worker_task(task) for task in worker_tasks]

                    pending_rows: list[tuple[Any, ...]] = []
                    deleted_dates = 0
                    for sym_name, rows, skipped in results:
                        if skipped and has_delete:
                            self.duckdb_store.delete_stock_cyq_dates(sym_name, adj, skipped)
                            deleted_dates += len(skipped)
                        pending_rows.extend(rows)
                    if pending_rows:
                        total_written += self.duckdb_store.upsert_stock_cyq_rows(pending_rows)

                    done_targets += len(results)
                    # Chunk-level metrics for monitoring the fast path: target count,
                    # cyq_rows written, deleted dates, read time and total time.
                    logger.info(
                        "cyq fast chunk | adjust={} done={}/{} cyq_rows={} deleted_dates={} "
                        "read_s={:.2f} total_s={:.2f}",
                        adj.value,
                        done_targets,
                        len(targets),
                        total_written,
                        deleted_dates,
                        read_seconds,
                        time.monotonic() - chunk_started,
                    )
                    if progress_cb is not None:
                        progress_cb(done_targets, total_written)

        if total_written > 0:
            self.duckdb_store.refresh_views()
        return total_written

    def _compute_and_store_cyq_for_targets(
        self,
        targets: Mapping[tuple[str, AdjustType], tuple[date | None, date | None]],
        *,
        window: int = DEFAULT_CYQ_WINDOW,
        bins: int = DEFAULT_CYQ_BINS,
        decay: float = DEFAULT_CYQ_DECAY,
        progress_cb: Callable[[int, int], None] | None = None,
    ) -> int:
        """Calculate and upsert CYQ records for the given (symbol, adjust) date ranges."""
        if (
            hasattr(self.parquet_store, "kline_files")
            and hasattr(self.duckdb_store, "upsert_stock_cyq_rows")
            and self.parquet_store.kline_files(period=KlinePeriod.DAILY)
        ):
            return self._compute_and_store_cyq_fast(
                targets,
                window=window,
                bins=bins,
                decay=decay,
                progress_cb=progress_cb,
            )

        total_written = 0
        pending_records = []
        flush_threshold = 500
        done_targets = 0

        for (sym, adj), (min_dt, max_dt) in targets.items():
            bars = self._load_bars_for_cyq(
                symbol=sym,
                adjust=adj,
                min_dt=min_dt,
                max_dt=max_dt,
                window=window,
            )
            done_targets += 1
            if not bars:
                continue
            records = calculate_cyq_records(
                bars,
                symbol=sym,
                adjust=adj,
                start_date=min_dt,
                end_date=max_dt,
                window=window,
                bins=bins,
                decay=decay,
            )
            target_dates = {
                b.trade_date
                for b in bars
                if (min_dt is None or b.trade_date >= min_dt)
                and (max_dt is None or b.trade_date <= max_dt)
            }
            computed_dates = {r.summary.trade_date for r in records}
            skipped_dates = sorted(target_dates - computed_dates)
            if skipped_dates and hasattr(self.duckdb_store, "delete_stock_cyq_dates"):
                self.duckdb_store.delete_stock_cyq_dates(sym, adj, skipped_dates)
            if not records:
                continue
            pending_records.extend(records)
            if len(pending_records) >= flush_threshold:
                total_written += self.duckdb_store.upsert_stock_cyq(pending_records)
                pending_records.clear()
                if progress_cb is not None:
                    progress_cb(done_targets, total_written)

        if pending_records:
            total_written += self.duckdb_store.upsert_stock_cyq(pending_records)
        if progress_cb is not None:
            progress_cb(done_targets, total_written)
        return total_written

    async def sync_cyq(
        self,
        symbols: list[str] | None = None,
        adjusts: list[AdjustType] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        window: int = DEFAULT_CYQ_WINDOW,
        bins: int = DEFAULT_CYQ_BINS,
        decay: float = DEFAULT_CYQ_DECAY,
    ) -> dict[str, Any]:
        """Batch-compute and persist CYQ records from locally stored daily K-lines.

        Raises:
            ValueError: If any symbol or CYQ parameter (``window``, ``bins``, ``decay``) is invalid.
            Exception: Re-raises any computation or persistence failure after logging and
                marking the sync job as failed.
        """
        if symbols:
            target_symbols = [
                Symbol.from_any(s).standard for s in symbols if not is_board_code(s)
            ]
        else:
            target_symbols = [
                s["symbol"]
                for s in self.duckdb_store.query_stocks(limit=10000, include_latest=False)
                if not is_board_code(s["symbol"])
            ]

        target_adjusts = list(adjusts) if adjusts else [AdjustType.QFQ]
        targets: dict[tuple[str, AdjustType], tuple[date | None, date | None]] = {
            (sym, adj): (start_date, end_date)
            for sym in target_symbols
            for adj in target_adjusts
        }

        job_id = f"cyq-{uuid.uuid4().hex[:8]}"
        total_targets = len(targets)
        self.duckdb_store.create_job(job_id, "cyq", total_targets)

        def _on_progress(done: int, rows_written: int) -> None:
            self.duckdb_store.update_job(
                job_id,
                completed_items=done,
                message=f"progress: {done}/{total_targets}, cyq_rows={rows_written}",
            )

        try:
            written = await asyncio.to_thread(
                self._compute_and_store_cyq_for_targets,
                targets,
                window=window,
                bins=bins,
                decay=decay,
                progress_cb=_on_progress,
            )
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=len(targets),
                message=f"cyq_rows={written}, targets={len(targets)}",
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "targets": len(targets),
                "cyq_rows": written,
            }
        except Exception as exc:
            logger.opt(exception=exc).error(
                "cyq sync failed | job_id={} targets={}", job_id, len(targets)
            )
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=len(targets),
                message=str(exc),
                finished=True,
            )
            raise

    def _compute_and_store_indicators_for_partition(
        self,
        period: KlinePeriod,
        adjust: AdjustType,
        symbols: set[str] | None = None,
        *,
        min_trade_date: date | None = None,
    ) -> int:
        """Compute and persist technical indicators for one `(period, adjust)` slice from Parquet.

        When ``min_trade_date`` is given, reads enough preceding years for indicator warmup
        (at least 1 prior year for daily bars) and only persists rows on/after ``min_trade_date``.
        """
        start_year: int | None = None
        if min_trade_date is not None and period == KlinePeriod.DAILY:
            start_year = min_trade_date.year - 1
        files = self.parquet_store.kline_files(
            period=period,
            adjust=adjust,
            start_year=start_year,
        )
        if not files:
            return 0

        filters: list[tuple[str, str, Any]] = [
            ("period", "=", period.value),
            ("adjust", "=", adjust.value),
        ]
        if symbols is not None and len(symbols) <= 500:
            filters.append(("symbol", "in", sorted(symbols)))

        series_by_symbol: dict[str, dict[date, tuple[float, float, float]]] = defaultdict(dict)
        for path in files:
            tbl = pq.read_table(
                path,
                columns=["symbol", "period", "adjust", "trade_date", "high", "low", "close"],
                filters=filters,
            )
            if tbl.num_rows == 0:
                continue
            sym_col = tbl.column("symbol").to_pylist()
            dt_col = tbl.column("trade_date").to_pylist()
            high_col = tbl.column("high").to_pylist()
            low_col = tbl.column("low").to_pylist()
            close_col = tbl.column("close").to_pylist()
            for sym, dt, hi, lo, cl in zip(
                sym_col, dt_col, high_col, low_col, close_col, strict=True
            ):
                sym_str = str(sym)
                if symbols is not None and sym_str not in symbols:
                    continue
                if dt is None or hi is None or lo is None or cl is None:
                    continue
                series_by_symbol[sym_str][dt] = (float(hi), float(lo), float(cl))

        if not series_by_symbol:
            return 0

        period_val = period.value
        adjust_val = adjust.value

        # Full-partition rebuild: pack compact per-year columnar buffers to minimize memory and
        # replace each year partition atomically in one pass.
        if (
            symbols is None
            and min_trade_date is None
            and hasattr(self.parquet_store, "replace_indicator_partition")
        ):
            col_names = ("symbol", "period", "adjust", "trade_date", *ALL_INDICATOR_COLUMNS)
            year_buffers: dict[int, dict[str, list[Any]]] = {}
            for sym in sorted(series_by_symbol):
                by_date = series_by_symbol[sym]
                dates = sorted(by_date)
                highs = [by_date[d][0] for d in dates]
                lows = [by_date[d][1] for d in dates]
                closes = [by_date[d][2] for d in dates]
                computed = compute_indicators_from_series(
                    highs, lows, closes, SUPPORTED_INDICATORS
                )
                for dt, vals in zip(dates, computed, strict=True):
                    buf = year_buffers.get(dt.year)
                    if buf is None:
                        buf = {c: [] for c in col_names}
                        year_buffers[dt.year] = buf
                    buf["symbol"].append(sym)
                    buf["period"].append(period_val)
                    buf["adjust"].append(adjust_val)
                    buf["trade_date"].append(dt)
                    for col in ALL_INDICATOR_COLUMNS:
                        buf[col].append(vals[col])

            written = 0
            for year in sorted(year_buffers):
                written += self.parquet_store.replace_indicator_partition(
                    period_val, year, adjust_val, year_buffers[year]
                )
            return written

        rows: list[dict[str, Any]] = []
        for sym in sorted(series_by_symbol):
            by_date = series_by_symbol[sym]
            dates = sorted(by_date)
            highs = [by_date[d][0] for d in dates]
            lows = [by_date[d][1] for d in dates]
            closes = [by_date[d][2] for d in dates]
            sym_rows = build_indicator_rows_from_series(
                symbol=sym,
                period=period_val,
                adjust=adjust_val,
                trade_dates=dates,
                highs=highs,
                lows=lows,
                closes=closes,
            )
            if min_trade_date is not None:
                sym_rows = [r for r in sym_rows if r["trade_date"] >= min_trade_date]
            rows.extend(sym_rows)
        return self.parquet_store.save_indicators(rows)

    def _compute_and_store_indicators_for_targets(
        self,
        targets: set[tuple[str, KlinePeriod, AdjustType]],
        *,
        min_trade_date: date | None = None,
    ) -> int:
        """Compute and upsert indicators for the given `(symbol, period, adjust)` targets.

        When ``min_trade_date`` is given (default ``None`` persists every computed row), each
        target series is still warmed up from its preceding bars, but only rows on/after
        ``min_trade_date`` are upserted, and the full-partition rebuild path is not used.
        """
        grouped: dict[tuple[KlinePeriod, AdjustType], set[str]] = defaultdict(set)
        for sym, period, adj in targets:
            grouped[(period, adj)].add(sym)

        total_written = 0
        for (period, adj), syms in sorted(
            grouped.items(), key=lambda item: (item[0][0].value, item[0][1].value)
        ):
            total_written += self._compute_and_store_indicators_for_partition(
                period=period,
                adjust=adj,
                symbols=syms,
                min_trade_date=min_trade_date,
            )
        return total_written

    async def sync_indicators(
        self,
        symbols: list[str] | None = None,
        periods: list[KlinePeriod] | None = None,
        adjusts: list[AdjustType] | None = None,
    ) -> dict[str, Any]:
        """Batch-compute and persist technical indicators (MACD/KDJ/RSI/BOLL) to Parquet."""
        target_symbols: set[str] | None = None
        if symbols:
            target_symbols = {normalize_kline_symbol(s) for s in symbols}

        target_periods = (
            list(periods)
            if periods
            else [KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY]
        )
        target_adjusts = list(adjusts) if adjusts else list(ALL_ADJUST_TYPES)
        partitions = [(p, a) for p in target_periods for a in target_adjusts]

        job_id = f"ind-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "indicators", len(partitions))
        total_written = 0
        completed = 0
        try:
            for period, adj in partitions:
                written = await asyncio.to_thread(
                    self._compute_and_store_indicators_for_partition,
                    period,
                    adj,
                    target_symbols,
                )
                total_written += written
                completed += 1
                await asyncio.to_thread(
                    self.duckdb_store.update_job,
                    job_id,
                    completed_items=completed,
                    message=(
                        f"progress: {period.value}/{adj.value} "
                        f"({completed}/{len(partitions)}), rows={total_written}"
                    ),
                )

            if total_written > 0:
                await asyncio.to_thread(self.duckdb_store.refresh_views)

            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=completed,
                message=f"indicator_rows={total_written}, partitions={len(partitions)}",
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "partitions": len(partitions),
                "indicator_rows": total_written,
            }
        except Exception as exc:
            logger.opt(exception=exc).error(
                "indicator sync failed | job_id={} completed={}/{}",
                job_id,
                completed,
                len(partitions),
            )
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                completed_items=completed,
                failed_items=max(1, len(partitions) - completed),
                message=str(exc),
                finished=True,
            )
            raise

    async def backfill_daily_reverse(
        self,
        symbols: list[str],
        adjusts: list[AdjustType] | None = None,
        start_year: int = 1990,
        preferred_provider: str | None = None,
    ) -> dict[str, object]:
        """Backfill daily K-lines in reverse-chronological windows (newest to oldest)."""
        today = date.today()
        windows: list[tuple[date, date]] = [
            (date(max(today.year - 1, start_year), 1, 1), today),
        ]
        cur_end_year = today.year - 2
        while cur_end_year >= start_year:
            cur_start_year = max(start_year, cur_end_year - 4)
            windows.append((date(cur_start_year, 1, 1), date(cur_end_year, 12, 31)))
            cur_end_year = cur_start_year - 1

        results: list[dict[str, object]] = []
        total_bars = 0
        for win_start, win_end in windows:
            logger.info(f"Reverse backfill daily window: {win_start} -> {win_end} ({len(symbols)} stocks)")
            res = await self.sync_klines(
                symbols=symbols,
                periods=[KlinePeriod.DAILY],
                adjusts=adjusts,
                start_date=win_start,
                end_date=win_end,
                incremental=False,
                preferred_provider=preferred_provider,
            )
            total_bars += int(res.get("bars_written", 0))
            results.append({"window": f"{win_start}..{win_end}", **res})

        return {"total_bars_written": total_bars, "windows": results}

    def _apply_in_transaction(self, fn: Callable[[], None]) -> None:
        """Run ``fn`` against DuckDB inside one transaction when the store supports it."""
        if hasattr(self.duckdb_store, "transaction"):
            with self.duckdb_store.transaction():
                fn()
        else:
            fn()

    async def sync_realtime(
        self,
        symbols: list[str],
        preferred_provider: str | None = None,
    ) -> dict[str, object]:
        normalized = [Symbol.from_any(s).standard for s in symbols]
        job_id = f"rt-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "realtime", len(normalized))
        try:
            quotes = await self.router.execute(
                "realtime",
                lambda p: p.fetch_realtime(normalized),
                preferred_provider=preferred_provider,
                load_balance=(preferred_provider is None),
            )
            count = self.duckdb_store.upsert_realtime_quotes(quotes)
            daily_bars = _realtime_quotes_to_daily_bars(quotes)
            kline_bars_written = 0
            indicator_rows = 0
            if daily_bars and hasattr(self.parquet_store, "save_klines"):
                kline_bars_written = await asyncio.to_thread(
                    self.parquet_store.save_klines, daily_bars
                )
                # Keep the DuckDB side (latest-kline table + views) consistent: either both
                # land or neither does. Parquet is already written by design; a later run
                # or the post-market sync_klines re-upserts the same (symbol, date) keys.
                def _persist_duckdb() -> None:
                    if hasattr(self.duckdb_store, "upsert_stock_latest_klines"):
                        self.duckdb_store.upsert_stock_latest_klines(daily_bars)
                    if hasattr(self.duckdb_store, "refresh_views"):
                        self.duckdb_store.refresh_views()

                try:
                    await asyncio.to_thread(self._apply_in_transaction, _persist_duckdb)
                except Exception as exc:
                    logger.opt(exception=exc).error(
                        "realtime daily kline persist failed | job_id={} bar_count={}",
                        job_id,
                        len(daily_bars),
                    )
                    raise
                if hasattr(self.parquet_store, "save_indicators") and hasattr(
                    self.parquet_store, "kline_files"
                ):
                    ind_targets = {(b.symbol, b.period, b.adjust) for b in daily_bars}
                    min_dt = min(b.trade_date for b in daily_bars)
                    try:
                        indicator_rows = await asyncio.to_thread(
                            self._compute_and_store_indicators_for_targets,
                            ind_targets,
                            min_trade_date=min_dt,
                        )
                        if indicator_rows > 0 and hasattr(self.duckdb_store, "refresh_views"):
                            # The refresh above ran before any indicator Parquet existed on a
                            # first run, so ``v_indicators`` may not have been created yet.
                            await asyncio.to_thread(self.duckdb_store.refresh_views)
                    except (OSError, ValueError, RuntimeError) as exc:
                        logger.warning(f"Post-realtime indicator calculation failed: {exc}")
            msg = f"Updated {count} quotes"
            if kline_bars_written > 0:
                msg += f", {kline_bars_written} daily kline bars"
            if indicator_rows > 0:
                msg += f", {indicator_rows} indicators"
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=count,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "count": count,
                "kline_bars_written": kline_bars_written,
                "indicator_rows": indicator_rows,
                "quotes": quotes,
            }
        except Exception as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=len(normalized),
                message=str(exc),
                finished=True,
            )
            raise

    async def sync_boards(
        self,
        board_type: BoardType | None = None,
        preferred_provider: str | None = None,
    ) -> dict[str, object]:
        """Sync the industry and concept board list and record the job status.

        Args:
            board_type: Restrict the sync to one board type, or None for all types.
            preferred_provider: Force a specific data provider, or None to load balance.

        Returns:
            Job id plus counts of boards stored, split by industry and concept.
        """
        job_id = f"boards-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "boards", 1)
        board_count = 0
        industry_count = 0
        concept_count = 0
        msg = ""

        try:
            boards = await self.router.execute(
                "boards",
                lambda p: p.fetch_boards(board_type=board_type),
                preferred_provider=preferred_provider,
                load_balance=(preferred_provider is None),
            )
            board_count = self.duckdb_store.upsert_boards(boards)
            industry_count = sum(1 for b in boards if b.board_type == BoardType.INDUSTRY)
            concept_count = sum(1 for b in boards if b.board_type == BoardType.CONCEPT)
            msg = f"boards={board_count}(ind={industry_count},con={concept_count})"
        except Exception as exc:
            msg = f"boards_err={exc}"

        self.duckdb_store.update_job(
            job_id,
            status="completed" if board_count > 0 else "failed",
            completed_items=int(board_count > 0),
            failed_items=int(board_count == 0),
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "boards": board_count,
            "industry_boards": industry_count,
            "concept_boards": concept_count,
        }

    async def sync_board_members(
        self,
        board_codes: list[str] | None = None,
        board_type: BoardType | None = None,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Sync constituent stocks for specified boards or all boards of a type."""
        boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
        if not boards:
            await self.sync_boards(board_type=board_type, preferred_provider=preferred_provider)
            boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)

        code_to_type = {
            b["board_code"]: BoardType(b.get("board_type") or "concept")
            for b in boards
        }
        if board_codes:
            targets = [
                (code, code_to_type.get(code, board_type or BoardType.CONCEPT))
                for code in board_codes
            ]
        else:
            tdx_targets = [
                (b["board_code"], BoardType(b.get("board_type") or "concept"))
                for b in boards
                if str(b["board_code"]).lower().startswith("tdx_")
            ]
            ths_targets = [
                (b["board_code"], BoardType(b.get("board_type") or "concept"))
                for b in boards
                if str(b["board_code"]).lower().startswith("ths_")
            ]
            bk_targets = [
                (b["board_code"], BoardType(b.get("board_type") or "concept"))
                for b in boards
                if str(b["board_code"]).startswith("BK")
            ]
            if preferred_provider == "eastmoney":
                targets = bk_targets
            elif preferred_provider == "eltdx":
                if not tdx_targets:
                    await self.sync_boards(board_type=board_type, preferred_provider="eltdx")
                    boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                    tdx_targets = [
                        (b["board_code"], BoardType(b.get("board_type") or "concept"))
                        for b in boards
                        if str(b["board_code"]).lower().startswith("tdx_")
                    ]
                targets = tdx_targets
            elif preferred_provider == "ths":
                if not ths_targets:
                    await self.sync_boards(board_type=board_type, preferred_provider="ths")
                    boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                    ths_targets = [
                        (b["board_code"], BoardType(b.get("board_type") or "concept"))
                        for b in boards
                        if str(b["board_code"]).lower().startswith("ths_")
                    ]
                targets = ths_targets
            else:
                has_eltdx = "eltdx" in self.router.providers
                if has_eltdx and tdx_targets:
                    targets = tdx_targets
                elif has_eltdx and not ths_targets:
                    await self.sync_boards(board_type=board_type, preferred_provider="eltdx")
                    boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                    targets = [
                        (b["board_code"], BoardType(b.get("board_type") or "concept"))
                        for b in boards
                        if str(b["board_code"]).lower().startswith("tdx_")
                    ]
                    if not targets:
                        targets = [
                            (b["board_code"], BoardType(b.get("board_type") or "concept"))
                            for b in boards
                            if str(b["board_code"]).lower().startswith("ths_")
                        ]
                elif ths_targets:
                    targets = ths_targets
                else:
                    await self.sync_boards(board_type=board_type, preferred_provider="ths")
                    boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                    targets = [
                        (b["board_code"], BoardType(b.get("board_type") or "concept"))
                        for b in boards
                        if str(b["board_code"]).lower().startswith("ths_")
                    ]

        job_id = f"bmem-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "board_members", len(targets))

        if not targets:
            hint = self._supported_board_prefixes_hint(preferred_provider)
            msg = f"No supported boards ({hint}) found for member sync"
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                completed_items=0,
                failed_items=0,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "failed",
                "boards_processed": 0,
                "failed": 0,
                "members_written": 0,
                "message": msg,
            }

        sem = asyncio.Semaphore(self.max_concurrency)
        completed = 0
        failed = 0
        members_written = 0
        errors: list[str] = []

        async def _sync_one(code: str, btype: BoardType) -> None:
            nonlocal completed, failed, members_written
            async with sem:
                eff_provider = preferred_provider or self._board_provider_for_code(code)
                try:
                    members = await self.router.execute(
                        "board_members",
                        lambda p: p.fetch_board_members(code, btype),
                        preferred_provider=eff_provider,
                        load_balance=(eff_provider is None),
                    )
                    members_written += self.duckdb_store.replace_board_members(code, members)
                    self.duckdb_store.clear_sync_failure("board_members", code)
                    completed += 1
                except Exception as exc:
                    failed += 1
                    errors.append(f"{code}: {exc}")
                    self.duckdb_store.record_sync_failure("board_members", code, str(exc))
                    logger.warning(f"Failed board members sync for {code}: {exc}")

                if (completed + failed) % 20 == 0:
                    self.duckdb_store.update_job(
                        job_id,
                        completed_items=completed,
                        failed_items=failed,
                        message=f"progress: members={members_written}, ok={completed}, failed={failed}",
                    )

        await asyncio.gather(*(_sync_one(code, btype) for code, btype in targets))
        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"members={members_written}, ok={completed}, failed={failed}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "boards_processed": completed,
            "failed": failed,
            "members_written": members_written,
        }

    async def sync_board_klines(
        self,
        board_codes: list[str] | None = None,
        board_type: BoardType | None = None,
        periods: list[KlinePeriod] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        incremental: bool = True,
        preferred_provider: str | None = None,
        flush_batch_size: int = 200,
    ) -> dict[str, Any]:
        """Sync daily/weekly/monthly K-line bars for industry and concept boards.

        Raises:
            ValueError: If ``board_codes`` contains an invalid board code.
        """
        target_periods = periods or [KlinePeriod.DAILY]
        end_dt = end_date or date.today()
        default_start = start_date or (end_dt - timedelta(days=365))

        if board_codes:
            targets = []
            for c in board_codes:
                if not is_board_code(c):
                    raise ValueError(f"Invalid board code: {c}")
                targets.append(normalize_board_code(c))
        else:
            boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
            tdx_targets = [
                normalize_board_code(str(b["board_code"]))
                for b in boards
                if str(b["board_code"]).lower().startswith("tdx_") and is_board_code(str(b["board_code"]))
            ]
            ths_targets = [
                normalize_board_code(str(b["board_code"]))
                for b in boards
                if str(b["board_code"]).lower().startswith("ths_") and is_board_code(str(b["board_code"]))
            ]
            bk_targets = [
                normalize_board_code(str(b["board_code"]))
                for b in boards
                if str(b["board_code"]).upper().startswith("BK") and is_board_code(str(b["board_code"]))
            ]
            if preferred_provider == "eastmoney":
                if not bk_targets:
                    await self.sync_boards(board_type=board_type, preferred_provider="eastmoney")
                    boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                    bk_targets = [
                        normalize_board_code(str(b["board_code"]))
                        for b in boards
                        if str(b["board_code"]).upper().startswith("BK") and is_board_code(str(b["board_code"]))
                    ]
                targets = bk_targets
            elif preferred_provider == "eltdx":
                if not tdx_targets:
                    try:
                        await self.sync_boards(board_type=board_type, preferred_provider="eltdx")
                        boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                        tdx_targets = [
                            normalize_board_code(str(b["board_code"]))
                            for b in boards
                            if str(b["board_code"]).lower().startswith("tdx_")
                            and is_board_code(str(b["board_code"]))
                        ]
                    except (ProviderError, TimeoutError, OSError) as exc:
                        logger.warning("Failed to refresh ELTDX boards before board_kline sync: {}", exc)
                targets = tdx_targets
            else:
                prefer_tdx = preferred_provider is None and "eltdx" in self.router.providers
                if prefer_tdx and tdx_targets:
                    targets = tdx_targets
                elif prefer_tdx and not ths_targets:
                    try:
                        await self.sync_boards(board_type=board_type, preferred_provider="eltdx")
                        boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                        tdx_targets = [
                            normalize_board_code(str(b["board_code"]))
                            for b in boards
                            if str(b["board_code"]).lower().startswith("tdx_")
                            and is_board_code(str(b["board_code"]))
                        ]
                        ths_targets = [
                            normalize_board_code(str(b["board_code"]))
                            for b in boards
                            if str(b["board_code"]).lower().startswith("ths_")
                            and is_board_code(str(b["board_code"]))
                        ]
                    except (ProviderError, TimeoutError, OSError) as exc:
                        logger.warning(
                            "Failed to refresh ELTDX boards before board_kline sync: {}", exc
                        )
                    targets = tdx_targets or ths_targets
                elif ths_targets:
                    targets = ths_targets
                else:
                    try:
                        await self.sync_boards(
                            board_type=board_type,
                            preferred_provider=preferred_provider or "ths",
                        )
                        boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                        ths_targets = [
                            normalize_board_code(str(b["board_code"]))
                            for b in boards
                            if str(b["board_code"]).lower().startswith("ths_")
                            and is_board_code(str(b["board_code"]))
                        ]
                    except (ProviderError, TimeoutError, OSError) as exc:
                        logger.warning("Failed to refresh THS boards before board_kline sync: {}", exc)
                    targets = ths_targets

        tasks_spec: list[tuple[str, KlinePeriod]] = [
            (code, period) for code in targets for period in target_periods
        ]
        job_id = f"bkline-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "board_kline", len(tasks_spec))

        # No targets means nothing was synced. Report it as failed instead of "completed":
        # callers and the UI would otherwise read an empty run as a successful one.
        if not tasks_spec:
            hint = self._supported_board_prefixes_hint(preferred_provider)
            msg = f"No supported boards ({hint}) found for board kline sync"
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                completed_items=0,
                failed_items=0,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "failed",
                "boards_processed": 0,
                "bars_written": 0,
                "completed": 0,
                "failed": 0,
                "message": msg,
            }

        sem = asyncio.Semaphore(self.max_concurrency)
        flush_lock = asyncio.Lock()
        pending_bars: list[Any] = []
        pending_entries: list[tuple[str, KlinePeriod, date | None]] = []
        intermediate_flush_failed = False
        batch_limit = max(1, flush_batch_size)
        completed = 0
        failed = 0
        skipped_up_to_date = 0
        bars_written = 0
        errors: list[str] = []
        now_sh = datetime.now(timezone(timedelta(hours=8)))
        market_closed_for_end = end_dt < now_sh.date() or (
            end_dt == now_sh.date() and (now_sh.weekday() >= 5 or now_sh.hour >= 15)
        )

        async def _flush_pending(*, force: bool = False) -> None:
            nonlocal bars_written, completed, failed, intermediate_flush_failed
            async with flush_lock:
                if not pending_entries and not pending_bars:
                    return
                if not force and (intermediate_flush_failed or len(pending_entries) < batch_limit):
                    return
                bars_batch = pending_bars[:]
                entries_batch = pending_entries[:]
                pending_bars.clear()
                pending_entries.clear()
                if bars_batch:
                    try:
                        written = await asyncio.to_thread(self.parquet_store.save_klines, bars_batch)
                        bars_written += written
                    except (OSError, ValueError, TypeError) as exc:
                        if not force:
                            intermediate_flush_failed = True
                            pending_bars[0:0] = bars_batch
                            pending_entries[0:0] = entries_batch
                            logger.warning(
                                "Intermediate board_kline flush failed ({} boards, {} bars); "
                                "buffering until final flush: {}",
                                len(entries_batch),
                                len(bars_batch),
                                exc,
                            )
                            return
                        for code_i, period_i, _ in entries_batch:
                            failed += 1
                            errors.append(f"{code_i}({period_i.value}): flush failed: {exc}")
                            self.duckdb_store.record_sync_failure(
                                "board_kline", code_i, str(exc), period=period_i.value
                            )
                        logger.bind(
                            operation="flush",
                            resource="board_kline",
                            board_count=len(entries_batch),
                            bar_count=len(bars_batch),
                        ).exception("Final board_kline flush failed: {}", exc)
                        return
                for code_i, period_i, max_dt_i in entries_batch:
                    if max_dt_i is not None:
                        self.duckdb_store.update_checkpoint(code_i, period_i, AdjustType.NONE, max_dt_i)
                    self.duckdb_store.clear_sync_failure("board_kline", code_i, period=period_i.value)
                    completed += 1

        async def _sync_one(code: str, period: KlinePeriod) -> None:
            nonlocal completed, failed, skipped_up_to_date
            async with sem:
                eff_start = default_start
                if incremental and start_date is None:
                    ckpt = self.duckdb_store.get_checkpoint(code, period, AdjustType.NONE)
                    if ckpt is not None:
                        if ckpt >= end_dt and market_closed_for_end:
                            self.duckdb_store.clear_sync_failure("board_kline", code, period=period.value)
                            logger.bind(board_code=code, period=period.value, end_date=end_dt).info(
                                "board_kline_skipped_up_to_date board_code={} period={} end_date={}",
                                code,
                                period.value,
                                end_dt,
                            )
                            skipped_up_to_date += 1
                            completed += 1
                            if (completed + failed) % 30 == 0:
                                self.duckdb_store.update_job(
                                    job_id,
                                    completed_items=completed,
                                    failed_items=failed,
                                    message=(
                                        f"progress: bars={bars_written}, ok={completed}, "
                                        f"skipped={skipped_up_to_date}, failed={failed}"
                                    ),
                                )
                            return
                        overlap_days = 7 if period == KlinePeriod.DAILY else 35
                        eff_start = max(default_start, ckpt - timedelta(days=overlap_days))

                try:
                    eff_provider = preferred_provider or self._board_provider_for_code(code)
                    bars = await self.router.execute(
                        "board_kline",
                        lambda p: p.fetch_board_kline(code, period, eff_start, end_dt),
                        preferred_provider=eff_provider,
                        load_balance=(eff_provider is None),
                    )
                    max_dt = max(b.trade_date for b in bars) if bars else None
                    pending_bars.extend(bars)
                    pending_entries.append((code, period, max_dt))
                    if len(pending_entries) >= batch_limit and not intermediate_flush_failed:
                        await _flush_pending(force=False)
                except Exception as exc:
                    failed += 1
                    errors.append(f"{code}({period.value}): {exc}")
                    self.duckdb_store.record_sync_failure(
                        "board_kline", code, str(exc), period=period.value
                    )
                    logger.warning(f"Failed board kline sync for {code} {period.value}: {exc}")

                if (completed + failed) % 30 == 0:
                    self.duckdb_store.update_job(
                        job_id,
                        completed_items=completed,
                        failed_items=failed,
                        message=(
                            f"progress: bars={bars_written}, ok={completed}, "
                            f"skipped={skipped_up_to_date}, failed={failed}"
                        ),
                    )

        await asyncio.gather(*(_sync_one(code, period) for code, period in tasks_spec))
        await _flush_pending(force=True)
        if bars_written > 0:
            await asyncio.to_thread(self.duckdb_store.refresh_views)

        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"bars={bars_written}, ok={completed}, skipped={skipped_up_to_date}, failed={failed}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "boards_processed": len(targets),
            "bars_written": bars_written,
            "completed": completed,
            "skipped": skipped_up_to_date,
            "failed": failed,
        }

    async def sync_intraday(
        self,
        symbols: list[str] | None = None,
        board_codes: list[str] | None = None,
        include_stocks: bool = True,
        include_boards: bool = True,
        board_type: BoardType | None = None,
        preferred_provider: str | None = None,
        flush_batch_size: int = 1000,
    ) -> dict[str, Any]:
        """Sync latest trading-day 1-minute intraday bars for stocks and/or THS boards.

        Per-target upstream failures are counted as ``failed`` and do not stop the run,
        except when every provider supporting ``intraday`` is in circuit-breaker
        cooldown (for example after THS returns 401/403): the remaining targets are then
        skipped and reported as ``skipped``, not counted as ``failed``. After the first failed
        intermediate Parquet write, later intermediate flushes are skipped, so a persistent
        storage error does not trigger one partition rewrite per remaining symbol. Fetching
        continues and the bars stay buffered until the final flush retries them once.

        ``flush_batch_size`` is the number of symbols buffered in memory before their
        bars are merged into the day's Parquet partition. Each flush rewrites that
        partition, so a larger value means fewer rewrites but a larger buffer
        (roughly 1.2 KB per bar, about 241 bars per symbol).

        Returns:
            A job summary with a ``skipped`` count of targets that were never requested
            because the run had already stopped.

        Raises:
            ValueError: If any provided symbol or board code is invalid.
            ProviderError: If the final Parquet write fails because the storage layer
                raised a provider error.
            TimeoutError: If the final Parquet write fails because the storage write
                timed out.
            OSError: If the final Parquet write fails (for example disk full or a
                permission error).
        """
        targets: list[str] = []
        seen: set[str] = set()

        def _add_target(raw: str) -> None:
            norm = normalize_kline_symbol(raw)
            if norm not in seen:
                seen.add(norm)
                targets.append(norm)

        explicit_symbols = [s for s in (symbols or []) if s and s.upper() != "ALL"]
        explicit_boards = [b for b in (board_codes or []) if b]

        if explicit_symbols or explicit_boards:
            for s in explicit_symbols:
                _add_target(s)
            for b in explicit_boards:
                if not is_board_code(b):
                    raise ValueError(f"Invalid board code: {b}")
                _add_target(b)
        else:
            if include_stocks:
                stocks = self.duckdb_store.query_stocks(limit=10000, include_latest=False)
                for stock in stocks:
                    _add_target(str(stock["symbol"]))
            if include_boards:
                boards = self.duckdb_store.query_boards(board_type=board_type, limit=2000)
                tdx_boards = [
                    str(board["board_code"])
                    for board in boards
                    if str(board["board_code"]).lower().startswith("tdx_")
                    and is_board_code(str(board["board_code"]))
                ]
                ths_boards = [
                    str(board["board_code"])
                    for board in boards
                    if str(board["board_code"]).lower().startswith("ths_")
                    and is_board_code(str(board["board_code"]))
                ]
                has_eltdx_intraday = (
                    "eltdx" in self.router.providers
                    and getattr(self.router.providers["eltdx"].capabilities, "intraday", False)
                )
                has_ths_intraday = (
                    "ths" in self.router.providers
                    and getattr(self.router.providers["ths"].capabilities, "intraday", False)
                )
                if preferred_provider == "eltdx":
                    selected_boards = tdx_boards
                elif preferred_provider == "ths":
                    selected_boards = ths_boards
                elif preferred_provider is None:
                    if has_eltdx_intraday and tdx_boards:
                        selected_boards = tdx_boards
                    elif has_ths_intraday and ths_boards:
                        selected_boards = ths_boards
                    else:
                        selected_boards = []
                else:
                    selected_boards = []
                for code in selected_boards:
                    _add_target(code)

        job_id = f"intraday-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "intraday", len(targets))

        if not targets:
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=0,
                failed_items=0,
                message="no targets to sync",
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "targets_processed": 0,
                "bars_written": 0,
                "completed": 0,
                "failed": 0,
                "skipped": 0,
            }

        sem = asyncio.Semaphore(self.max_concurrency)
        flush_lock = asyncio.Lock()
        cooldown_lock = asyncio.Lock()
        pending_bars: list[IntradayBar] = []
        pending_symbols = 0
        completed = 0
        failed = 0
        bars_written = 0
        errors: list[str] = []
        succeeded_targets: list[str] = []
        batch_limit = max(1, flush_batch_size)
        # Set per target scope once no intraday provider for that scope is available
        # any more (all auth-blocked, e.g. after THS answers 401/403, or transient
        # cooldown waits are exhausted). Remaining targets in that scope are then
        # skipped without hitting upstream one by one.
        fatal_errors: dict[str, Exception] = {}
        cooldown_waits: dict[str, int] = {}
        max_cooldown_waits = 5
        # Set once an intermediate Parquet write failed. Later flushes are skipped so a
        # persistent storage error does not rewrite the day partition once per symbol;
        # the buffered bars are retried once by the final flush.
        storage_error: Exception | None = None
        skipped = 0

        def _target_scope(target: str) -> str:
            if preferred_provider is not None:
                return f"provider:{preferred_provider}"
            lower = target.lower()
            if lower.startswith("tdx_"):
                return "tdx_board"
            if lower.startswith("ths_"):
                return "ths_board"
            return "stock"

        def _intraday_candidates(scope: str) -> list[str]:
            if preferred_provider is not None:
                return [
                    preferred_provider
                ] if (
                    preferred_provider in self.router.providers
                    and getattr(self.router.providers[preferred_provider].capabilities, "intraday", False)
                ) else []
            if scope == "tdx_board":
                return [
                    "eltdx"
                ] if (
                    "eltdx" in self.router.providers
                    and getattr(self.router.providers["eltdx"].capabilities, "intraday", False)
                ) else []
            if scope == "ths_board":
                return [
                    "ths"
                ] if (
                    "ths" in self.router.providers
                    and getattr(self.router.providers["ths"].capabilities, "intraday", False)
                ) else []
            return [
                name
                for name in self.router.priorities.get("intraday", [])
                if name != "eltdx"
                and name in self.router.providers
                and getattr(self.router.providers[name].capabilities, "intraday", False)
            ]

        def _all_cooling(candidates: list[str]) -> bool:
            return bool(candidates) and all(self.router.health[name].is_open for name in candidates)

        def _all_auth_blocked(candidates: list[str]) -> bool:
            return bool(candidates) and all(
                self.router.health[name].is_open and self.router.health[name].auth_blocked
                for name in candidates
            )

        async def _handle_cooldown(scope: str, exc: Exception) -> None:
            """Abort on auth blocks; otherwise wait out a bounded number of transient cooldowns."""
            candidates = _intraday_candidates(scope)
            if not _all_cooling(candidates):
                return
            if _all_auth_blocked(candidates):
                fatal_errors[scope] = exc
                return
            async with cooldown_lock:
                waits = cooldown_waits.get(scope, 0)
                if scope in fatal_errors or not _all_cooling(candidates):
                    return
                if _all_auth_blocked(candidates) or waits >= max_cooldown_waits:
                    fatal_errors[scope] = exc
                    return
                now = time.monotonic()
                wait_sec = min(
                    max(0.0, self.router.health[name].cooldown_until - now)
                    for name in candidates
                )
                cooldown_waits[scope] = waits + 1
                if wait_sec > 0:
                    logger.warning(
                        f"All intraday providers for {scope} in transient cooldown; "
                        f"waiting {wait_sec:.1f}s before resuming "
                        f"(wait {cooldown_waits[scope]}/{max_cooldown_waits})"
                    )
                    await asyncio.sleep(wait_sec)

        async def _flush(final: bool = False) -> None:
            """Merge buffered bars into Parquet; the buffer is cleared only after a successful write."""
            nonlocal pending_bars, pending_symbols, bars_written, storage_error
            async with flush_lock:
                if not pending_bars or (storage_error is not None and not final):
                    return
                # Swap the buffer under the lock: bars appended while this write is in
                # flight land in the new list and are not dropped by the trim below.
                batch = pending_bars
                batch_symbols = pending_symbols
                pending_bars = []
                pending_symbols = 0
            try:
                written = await asyncio.to_thread(self.parquet_store.save_intraday, batch)
            except _INTRADAY_SYNC_ERRORS as exc:
                async with flush_lock:
                    # Put the unwritten bars back in front of anything buffered meanwhile.
                    pending_bars = batch + pending_bars
                    pending_symbols += batch_symbols
                if final:
                    # The run's bars could not be stored: keep the write context and the
                    # traceback for auditing. The message holds the storage error only.
                    logger.exception(
                        "sync_intraday_flush_failed operation=sync_intraday job_id={} "
                        "final=True targets={} bars={} error={}",
                        job_id,
                        len(targets),
                        len(batch),
                        exc,
                    )
                    raise
                storage_error = exc
                logger.warning(
                    "sync_intraday_flush_failed operation=sync_intraday job_id={} "
                    "final=False targets={} bars={} error={}",
                    job_id,
                    len(targets),
                    len(batch),
                    exc,
                )
                return
            async with flush_lock:
                bars_written += written

        async def _sync_one(target: str) -> None:
            nonlocal completed, failed, skipped, pending_symbols
            scope = _target_scope(target)
            async with sem:
                if scope in fatal_errors:
                    # Never requested, so it is not a request failure.
                    skipped += 1
                    return
                eff_provider = preferred_provider or (
                    self._board_provider_for_code(target) if is_board_code(target) else None
                )
                try:
                    bars = await self.router.execute(
                        "intraday",
                        lambda p: p.fetch_intraday(target),
                        preferred_provider=eff_provider,
                        load_balance=(eff_provider is None),
                    )
                except _INTRADAY_SYNC_ERRORS as exc:
                    failed += 1
                    errors.append(f"{target}: {exc}")
                    self.duckdb_store.record_sync_failure("intraday", target, str(exc))
                    logger.warning(f"Failed intraday sync for {target}: {exc}")
                    await _handle_cooldown(scope, exc)
                    return

            if bars:
                async with flush_lock:
                    pending_bars.extend(bars)
                    pending_symbols += 1
                    should_flush = pending_symbols >= batch_limit
                if should_flush:
                    await _flush()
            succeeded_targets.append(target)
            completed += 1

            if (completed + failed) % 50 == 0:
                self.duckdb_store.update_job(
                    job_id,
                    completed_items=completed,
                    failed_items=failed,
                    message=f"progress: bars={bars_written}, ok={completed}, failed={failed}",
                )

        try:
            await asyncio.gather(*(_sync_one(t) for t in targets))
            async with flush_lock:
                leftover = bool(pending_bars)
            if leftover:
                # `final=True` lets a failed write raise instead of being retried again.
                await _flush(final=True)
        except _INTRADAY_SYNC_ERRORS as exc:
            # A failed Parquet write must not leave the job stuck in `running`. Only symbols
            # whose bars are actually stored count, so the job is `failed` unless an
            # earlier flush already persisted part of the run.
            self.duckdb_store.update_job(
                job_id,
                status="partial" if bars_written > 0 else "failed",
                completed_items=completed,
                failed_items=failed,
                message=f"bars={bars_written}, ok={completed}, failed={failed}, skipped={skipped} | storage error: {exc}",
                finished=True,
            )
            raise
        self.duckdb_store.refresh_views()
        for target in succeeded_targets:
            self.duckdb_store.clear_sync_failure("intraday", target)

        # Skipped targets were never requested, so they decide neither the status nor
        # the `failed` count; they are reported separately.
        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"bars={bars_written}, ok={completed}, failed={failed}, skipped={skipped}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        if fatal_errors:
            first_fatal = next(iter(fatal_errors.values()))
            msg += f" | aborted early, no intraday provider available: {first_fatal}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "targets_processed": len(targets),
            "bars_written": bars_written,
            "completed": completed,
            "failed": failed,
            "skipped": skipped,
        }

    async def retry_failed_items(
        self,
        max_attempts: int = 3,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Re-run previously failed sync targets recorded in ``sync_failures``.

        Items whose ``retry_count >= max_attempts`` are skipped so permanently
        unavailable symbols (e.g. delisted stocks) do not retry indefinitely.
        """
        # Defence in depth: callers other than Settings may pass an unvalidated value.
        max_attempts = max(1, max_attempts)
        pending = self.duckdb_store.query_sync_failures(max_retries=max_attempts, limit=2000)
        if not pending:
            logger.info("retry_failed: no pending failed sync items under max_attempts={}", max_attempts)
            return {
                "job_id": None,
                "status": "completed",
                "total_items": 0,
                "completed": 0,
                "failed": 0,
                "sub_jobs": {},
            }

        job_id = f"retry-{uuid.uuid4().hex[:8]}"
        logger.info(
            "retry_failed job started: job_id={}, pending={}, max_attempts={}",
            job_id,
            len(pending),
            max_attempts,
        )
        self.duckdb_store.create_job(job_id, "retry_failed", len(pending))

        kline_groups: dict[tuple[str, str], list[str]] = {}
        index_kline_groups: dict[str, list[str]] = {}
        bkline_groups: dict[str, list[str]] = {}
        bmem_codes: list[str] = []
        intraday_stocks: list[str] = []
        intraday_boards: list[str] = []
        auction_stocks: list[str] = []

        for row in pending:
            jtype = str(row["job_type"])
            target = str(row["target_key"])
            period_val = str(row.get("period") or "")
            adjust_val = str(row.get("adjust") or "")
            if jtype == "kline":
                kline_groups.setdefault((period_val or KlinePeriod.DAILY.value, adjust_val or AdjustType.QFQ.value), []).append(target)
            elif jtype == "index_kline":
                index_kline_groups.setdefault(period_val or KlinePeriod.DAILY.value, []).append(target)
            elif jtype == "board_kline":
                bkline_groups.setdefault(period_val or KlinePeriod.DAILY.value, []).append(target)
            elif jtype == "board_members":
                bmem_codes.append(target)
            elif jtype == "intraday":
                if is_board_code(target):
                    intraday_boards.append(target)
                else:
                    intraday_stocks.append(target)
            elif jtype == "auction":
                auction_stocks.append(target)
            else:
                logger.warning(
                    "retry_failed: skipping unsupported job_type={} target={}",
                    jtype,
                    target,
                )

        total_completed = 0
        total_failed = 0
        sub_jobs: dict[str, Any] = {}

        for (period_val, adjust_val), syms in kline_groups.items():
            try:
                period_enum = KlinePeriod(period_val)
                adjust_enum = AdjustType(adjust_val)
            except ValueError as exc:
                logger.warning(
                    "retry_failed: skipping invalid kline group period={} adjust={} ({} items): {}",
                    period_val,
                    adjust_val,
                    len(syms),
                    exc,
                )
                continue
            res = await self._run_retry_sub_job(
                job_id, f"kline:{period_val}:{adjust_val}", len(syms), self.sync_klines,
                symbols=syms,
                periods=[period_enum],
                adjusts=[adjust_enum],
                incremental=True,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("completed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs[f"kline:{period_val}:{adjust_val}"] = res["job_id"]

        for period_val, syms in index_kline_groups.items():
            try:
                period_enum = KlinePeriod(period_val)
            except ValueError as exc:
                logger.warning(
                    "retry_failed: skipping invalid index_kline group period={} ({} items): {}",
                    period_val,
                    len(syms),
                    exc,
                )
                continue
            res = await self._run_retry_sub_job(
                job_id,
                f"index_kline:{period_val}",
                len(syms),
                self.sync_market_indices_kline,
                symbols=syms,
                periods=[period_enum],
                incremental=True,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("completed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs[f"index_kline:{period_val}"] = res["job_id"]

        for period_val, codes in bkline_groups.items():
            try:
                period_enum = KlinePeriod(period_val)
            except ValueError as exc:
                logger.warning(
                    "retry_failed: skipping invalid board_kline group period={} ({} items): {}",
                    period_val,
                    len(codes),
                    exc,
                )
                continue
            res = await self._run_retry_sub_job(
                job_id, f"board_kline:{period_val}", len(codes), self.sync_board_klines,
                board_codes=codes,
                periods=[period_enum],
                incremental=True,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("completed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs[f"board_kline:{period_val}"] = res["job_id"]

        if bmem_codes:
            res = await self._run_retry_sub_job(
                job_id, "board_members", len(bmem_codes), self.sync_board_members,
                board_codes=bmem_codes,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("boards_processed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs["board_members"] = res["job_id"]

        if intraday_stocks or intraday_boards:
            res = await self._run_retry_sub_job(
                job_id, "intraday", len(intraday_stocks) + len(intraday_boards), self.sync_intraday,
                symbols=intraday_stocks or None,
                board_codes=intraday_boards or None,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("completed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs["intraday"] = res["job_id"]

        if auction_stocks:
            res = await self._run_retry_sub_job(
                job_id, "auction", len(auction_stocks), self.sync_auction,
                symbols=auction_stocks,
                preferred_provider=preferred_provider,
            )
            total_completed += int(res.get("completed", 0))
            total_failed += int(res.get("failed", 0))
            sub_jobs["auction"] = res["job_id"]

        status = (
            "completed"
            if total_failed == 0
            else ("partial" if total_completed > 0 else "failed")
        )
        msg = (
            f"retried={len(pending)}, ok={total_completed}, failed={total_failed} | "
            + ", ".join(f"{k}={v}" for k, v in sub_jobs.items())
        )
        logger.info(
            "retry_failed job finished: job_id={}, status={}, pending={}, completed={}, failed={}",
            job_id,
            status,
            len(pending),
            total_completed,
            total_failed,
        )
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=total_completed,
            failed_items=total_failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "total_items": len(pending),
            "completed": total_completed,
            "failed": total_failed,
            "sub_jobs": sub_jobs,
        }

    async def sync_auction(
        self,
        symbols: list[str] | None = None,
        preferred_provider: str | None = None,
        skip_existing: bool | None = None,
        trade_date: date | None = None,
    ) -> dict[str, Any]:
        """Sync same-day pre-market call-auction ticks (09:15:00-09:29:59) into Parquet.

        Uses conservative concurrency (``self.auction_max_concurrency``, default 2) and
        circuit-breaker cooldown handling to avoid hammering Eastmoney after upstream
        disconnects. Full-market runs (``symbols is None``) automatically skip symbols
        already persisted for the target trade date so interrupted jobs resume cleanly.

        Args:
            symbols: Symbols to sync. ``None`` means the full stock universe.
            preferred_provider: Optional provider name passed to the router instead of
                load-balanced routing.
            skip_existing: Whether to skip symbols already stored for ``trade_date``.
                ``None`` infers the default from ``symbols``: full-market runs skip,
                explicit symbol lists do not.
            trade_date: Trade date whose stored symbols are looked up when skipping.
                ``None`` means today in UTC+8.

        Returns:
            Result dict. ``completed`` counts only symbols fetched successfully in this run;
            symbols skipped because they were already stored are reported separately in
            ``skipped_existing``.
        """
        if symbols:
            target_symbols = [Symbol.from_any(s).standard for s in symbols if not is_board_code(s)]
        else:
            target_symbols = [
                s["symbol"]
                for s in self.duckdb_store.query_stocks(limit=10000, include_latest=False)
                if not is_board_code(s["symbol"])
            ]

        should_skip_existing = (symbols is None) if skip_existing is None else skip_existing
        today_sh = datetime.now(tz=timezone(timedelta(hours=8))).date()
        eff_date = trade_date or today_sh
        is_historical_auction = trade_date is not None and trade_date != today_sh
        already_synced = 0
        if should_skip_existing and target_symbols and hasattr(self.parquet_store, "auction_symbols_for_date"):
            try:
                existing_syms = await asyncio.to_thread(
                    self.parquet_store.auction_symbols_for_date, eff_date
                )
            except (OSError, ValueError) as exc:
                # Resume support must not become a new failure point: fall back to a full
                # sync of the target symbols rather than aborting before the job is created.
                logger.warning(
                    "auction_symbols_for_date failed; resuming without skipping existing symbols: "
                    "trade_date={} error={!r}",
                    eff_date,
                    exc,
                )
                existing_syms = set()
            if existing_syms:
                pending_symbols = [s for s in target_symbols if s not in existing_syms]
                already_synced = len(target_symbols) - len(pending_symbols)
                target_symbols = pending_symbols

        total = len(target_symbols) + already_synced
        job_id = f"auction-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "auction", total)

        completed = 0
        failed = 0
        skipped = 0
        ticks_written = 0
        errors: list[str] = []

        if not target_symbols:
            msg = f"ticks=0, ok={completed}, failed=0, skipped_existing={already_synced}"
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=completed,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "ticks_written": 0,
                "completed": completed,
                "failed": 0,
                "skipped": 0,
                "skipped_existing": already_synced,
            }

        work_queue: asyncio.Queue[str] = asyncio.Queue()
        for sym in target_symbols:
            work_queue.put_nowait(sym)

        Outcome = tuple[str, list[AuctionTick], str | None]
        flush_size = 50
        flush_queue: asyncio.Queue[list[Outcome] | None] = asyncio.Queue(maxsize=2)
        buffer: list[Outcome] = []
        cooldown_lock = asyncio.Lock()
        fatal_error: Exception | None = None
        cooldown_waits = 0
        max_cooldown_waits = 2

        all_auction_candidates = [
            name
            for name in self.router.priorities.get("auction", [])
            if name in self.router.providers
            and getattr(self.router.providers[name].capabilities, "auction", False)
        ]
        has_historical_auction_provider = any(
            getattr(self.router.providers[name], "supports_historical_auction", False)
            for name in all_auction_candidates
        )
        restrict_to_historical = (
            is_historical_auction
            and preferred_provider is None
            and has_historical_auction_provider
        )

        def _auction_candidates() -> list[str]:
            candidates = [
                name
                for name in self.router.priorities.get("auction", [])
                if name in self.router.providers
                and getattr(self.router.providers[name].capabilities, "auction", False)
            ]
            if restrict_to_historical:
                return [
                    name
                    for name in candidates
                    if getattr(self.router.providers[name], "supports_historical_auction", False)
                ]
            return candidates

        def _all_cooling(candidates: list[str]) -> bool:
            return bool(candidates) and all(self.router.health[name].is_open for name in candidates)

        def _all_auth_blocked(candidates: list[str]) -> bool:
            return bool(candidates) and all(
                self.router.health[name].is_open and self.router.health[name].auth_blocked
                for name in candidates
            )

        async def _handle_cooldown(exc: Exception) -> None:
            """Abort on auth blocks or exhausted cooldowns; wait out bounded transient cooldowns."""
            nonlocal fatal_error, cooldown_waits
            candidates = _auction_candidates()
            if not _all_cooling(candidates):
                return
            if _all_auth_blocked(candidates):
                fatal_error = exc
                return
            async with cooldown_lock:
                if fatal_error is not None or not _all_cooling(candidates):
                    return
                if _all_auth_blocked(candidates) or cooldown_waits >= max_cooldown_waits:
                    fatal_error = exc
                    return
                now = time.monotonic()
                wait_sec = min(
                    max(0.0, self.router.health[name].cooldown_until - now)
                    for name in candidates
                )
                cooldown_waits += 1
                if wait_sec > 0:
                    logger.warning(
                        f"All auction providers in transient cooldown; "
                        f"waiting {wait_sec:.1f}s before resuming "
                        f"(wait {cooldown_waits}/{max_cooldown_waits})"
                    )
                    await asyncio.sleep(wait_sec)

        async def _flusher() -> None:
            nonlocal failed
            while True:
                batch = await flush_queue.get()
                if batch is None:
                    return
                try:
                    await _flush_batch(batch)
                except Exception as exc:
                    # The flusher must keep consuming: if it exited here, workers would block
                    # forever on `flush_queue.put` and the job would never finish. Mark the
                    # batch as failed so its symbols stay retryable instead of being dropped.
                    failed += len(batch)
                    errors.append(f"flush failed: {exc!r}")
                    logger.exception("auction flush failed unexpectedly: job_id={}", job_id)
                    for sym, _ticks, err in batch:
                        if err is None:
                            self.duckdb_store.record_sync_failure("auction", sym, f"flush failed: {exc!r}")

        async def _flush_batch(batch: list[Outcome]) -> None:
            nonlocal completed, failed, ticks_written
            ok_syms: list[str] = []
            batch_ticks: list[AuctionTick] = []
            for sym, ticks, err in batch:
                if err is not None:
                    failed += 1
                    errors.append(f"{sym}: {err}")
                    self.duckdb_store.record_sync_failure("auction", sym, err)
                    continue
                ok_syms.append(sym)
                batch_ticks.extend(ticks)

            if not batch_ticks:
                completed += len(ok_syms)
                for sym in ok_syms:
                    self.duckdb_store.clear_sync_failure("auction", sym)
            elif not hasattr(self.parquet_store, "save_auction"):
                # No persistence for this batch: count it as failed so it stays retryable
                # instead of reporting success while the ticks are dropped.
                failed += len(ok_syms)
                errors.append("parquet_store does not support save_auction")
                for sym in ok_syms:
                    self.duckdb_store.record_sync_failure(
                        "auction", sym, "parquet_store does not support save_auction"
                    )
            else:
                try:
                    written = await asyncio.to_thread(
                        self.parquet_store.save_auction, batch_ticks
                    )
                    ticks_written += written
                    completed += len(ok_syms)
                    for sym in ok_syms:
                        self.duckdb_store.clear_sync_failure("auction", sym)
                except (OSError, ValueError, RuntimeError) as exc:
                    failed += len(ok_syms)
                    errors.append(f"batch save failed: {exc}")
                    for sym in ok_syms:
                        self.duckdb_store.record_sync_failure(
                            "auction", sym, f"batch save failed: {exc}"
                        )
                except Exception as exc:
                    # Unexpected persistence failure: record it and keep consuming the
                    # queue, otherwise workers block on `flush_queue.put` forever.
                    failed += len(ok_syms)
                    errors.append(f"batch save failed: {exc!r}")
                    logger.exception(
                        "auction batch save failed unexpectedly: job_id={} symbols={}",
                        job_id,
                        ok_syms,
                    )
                    for sym in ok_syms:
                        self.duckdb_store.record_sync_failure(
                            "auction", sym, f"batch save failed: {exc!r}"
                        )

            await asyncio.to_thread(
                self.duckdb_store.update_job,
                job_id,
                completed_items=completed,
                failed_items=failed,
                message=f"progress: ticks={ticks_written}, ok={completed}, failed={failed}, skipped={skipped}",
            )

        async def _worker() -> None:
            nonlocal skipped
            while True:
                try:
                    sym = work_queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                if fatal_error is not None:
                    skipped += 1
                    work_queue.task_done()
                    continue

                async def _fetch_auction(provider: BaseProvider, target_sym: str = sym) -> list[AuctionTick]:
                    # Historical backfill must never be served by a same-day-only provider,
                    # even when the caller pinned one via ``preferred_provider``.
                    if (
                        is_historical_auction
                        and not getattr(provider, "supports_historical_auction", False)
                    ):
                        raise UnsupportedProviderError(
                            f"{provider.name} does not support historical auction date {eff_date}"
                        )
                    return await provider.fetch_auction(target_sym, trade_date=trade_date)

                try:
                    ticks = await self.router.execute(
                        "auction",
                        _fetch_auction,
                        preferred_provider=preferred_provider,
                        load_balance=(preferred_provider is None),
                    )
                    buffer.append((sym, ticks, None))
                except _INTRADAY_SYNC_ERRORS as exc:
                    buffer.append((sym, [], str(exc)))
                    await _handle_cooldown(exc)
                finally:
                    work_queue.task_done()
                if len(buffer) >= flush_size:
                    to_flush = list(buffer)
                    buffer.clear()
                    await flush_queue.put(to_flush)

        worker_count = min(self.auction_max_concurrency, len(target_symbols))
        flusher_task = asyncio.create_task(_flusher())
        workers = [asyncio.create_task(_worker()) for _ in range(worker_count)]
        try:
            await asyncio.gather(*workers)
            if buffer:
                to_flush = list(buffer)
                buffer.clear()
                await flush_queue.put(to_flush)
            await flush_queue.put(None)
            await flusher_task
        except BaseException as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                completed_items=completed,
                failed_items=failed,
                message=f"ticks={ticks_written}, ok={completed}, failed={failed}, skipped={skipped} | aborted: {exc}",
                finished=True,
            )
            raise
        finally:
            for task in (flusher_task, *workers):
                if not task.done():
                    task.cancel()
            await asyncio.gather(flusher_task, *workers, return_exceptions=True)

        if ticks_written > 0:
            await asyncio.to_thread(self.duckdb_store.refresh_views)

        status = "completed" if failed == 0 and fatal_error is None else ("partial" if completed > 0 else "failed")
        msg = f"ticks={ticks_written}, ok={completed}, failed={failed}"
        if skipped > 0:
            msg += f", skipped={skipped}"
        if already_synced > 0:
            msg += f", skipped_existing={already_synced}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        if fatal_error is not None:
            msg += f" | aborted early, no auction provider available: {fatal_error}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "ticks_written": ticks_written,
            "completed": completed,
            "failed": failed,
            "skipped": skipped,
            "skipped_existing": already_synced,
        }

    async def _run_retry_sub_job(
        self,
        parent_job_id: str,
        group: str,
        target_count: int,
        sync_method: Any,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Run one grouped sub-sync of ``retry_failed_items``.

        An expected error (see ``_RETRY_SUB_SYNC_ERRORS``) is logged with its group
        context and returned as a failed result so the remaining groups still run; the
        sub-syncs already record per-target failures in ``sync_failures``. Unexpected
        errors propagate.
        """
        try:
            return await sync_method(**kwargs)
        except _RETRY_SUB_SYNC_ERRORS:
            logger.exception(
                "retry_failed sub-sync raised: job_id={}, group={}, targets={}",
                parent_job_id,
                group,
                target_count,
            )
            return {"job_id": None, "completed": 0, "failed": target_count}

    def _default_index_symbols(self) -> list[str]:
        if hasattr(self.duckdb_store, "query_market_indices"):
            rows = self.duckdb_store.query_market_indices(enabled_only=True)
            if rows:
                return [str(r["symbol"]) for r in rows]
        return [idx.symbol for idx in DEFAULT_MARKET_INDICES]

    async def sync_market_indices_kline(
        self,
        symbols: list[str] | None = None,
        periods: list[KlinePeriod] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        incremental: bool = True,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Sync unadjusted (`none`) daily/weekly/monthly K-lines and indicators for market indices.

        Raises:
            ValueError: If any requested symbol is not a valid market index symbol.
        """
        raw_targets = symbols if symbols else self._default_index_symbols()
        targets: list[str] = []
        for s in raw_targets:
            norm = Symbol.from_any(s).standard
            if not is_index_symbol(norm):
                raise ValueError(f"Invalid market index symbol: {s!r}")
            if norm not in targets:
                targets.append(norm)

        target_periods = periods or [KlinePeriod.DAILY]
        end_dt = end_date or date.today()
        default_start = start_date or (end_dt - timedelta(days=365 * 3))
        tasks_spec: list[tuple[str, KlinePeriod]] = [
            (sym, period) for sym in targets for period in target_periods
        ]

        job_id = f"idxk-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "index_kline", len(tasks_spec))

        sem = asyncio.Semaphore(self.max_concurrency)
        completed = 0
        failed = 0
        bars_written = 0
        errors: list[str] = []
        updated_targets: set[tuple[str, KlinePeriod, AdjustType]] = set()
        latest_bars: list[KlineBar] = []

        async def _sync_one(sym: str, period: KlinePeriod) -> None:
            nonlocal completed, failed, bars_written
            async with sem:
                eff_start = default_start
                if incremental and start_date is None:
                    ckpt = self.duckdb_store.get_checkpoint(sym, period, AdjustType.NONE)
                    if ckpt is not None:
                        overlap_days = 7 if period == KlinePeriod.DAILY else 35
                        eff_start = max(default_start, ckpt - timedelta(days=overlap_days))
                try:
                    bars = await self.router.execute(
                        "kline",
                        lambda p: p.fetch_kline(sym, period, eff_start, end_dt, AdjustType.NONE),
                        preferred_provider=preferred_provider,
                        load_balance=(preferred_provider is None),
                    )
                    if bars:
                        bars_written += await asyncio.to_thread(self.parquet_store.save_klines, bars)
                        max_dt = max(b.trade_date for b in bars)
                        self.duckdb_store.update_checkpoint(sym, period, AdjustType.NONE, max_dt)
                        updated_targets.add((sym, period, AdjustType.NONE))
                        if period == KlinePeriod.DAILY:
                            latest_bars.extend(bars[-2:])
                    self.duckdb_store.clear_sync_failure(
                        "index_kline", sym, period=period.value, adjust=AdjustType.NONE.value
                    )
                    completed += 1
                except _MARKET_ITEM_SYNC_ERRORS as exc:
                    failed += 1
                    errors.append(f"{sym}({period.value}): {exc}")
                    self.duckdb_store.record_sync_failure(
                        "index_kline",
                        sym,
                        str(exc),
                        period=period.value,
                        adjust=AdjustType.NONE.value,
                    )
                    logger.warning(f"Failed index kline sync for {sym} {period.value}: {exc}")

        await asyncio.gather(*(_sync_one(sym, period) for sym, period in tasks_spec))

        if latest_bars and hasattr(self.duckdb_store, "upsert_stock_latest_klines"):
            await asyncio.to_thread(self.duckdb_store.upsert_stock_latest_klines, latest_bars)
        if bars_written > 0:
            await asyncio.to_thread(self.duckdb_store.refresh_views)

        indicator_rows = 0
        if (
            updated_targets
            and hasattr(self.parquet_store, "save_indicators")
            and hasattr(self.parquet_store, "kline_files")
        ):
            try:
                indicator_rows = await asyncio.to_thread(
                    self._compute_and_store_indicators_for_targets,
                    updated_targets,
                )
                if indicator_rows > 0:
                    await asyncio.to_thread(self.duckdb_store.refresh_views)
            except (OSError, ValueError, RuntimeError) as exc:
                logger.warning(f"Post-index-kline indicator calculation failed: {exc}")

        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"bars={bars_written}, indicators={indicator_rows}, ok={completed}, failed={failed}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "indices_processed": len(targets),
            "bars_written": bars_written,
            "indicator_rows": indicator_rows,
            "completed": completed,
            "failed": failed,
        }

    async def sync_market_indices_realtime(
        self,
        symbols: list[str] | None = None,
        preferred_provider: str | None = None,
    ) -> dict[str, object]:
        """Sync live quotes and same-day unadjusted daily K-lines for tracked market indices."""
        targets = symbols if symbols else self._default_index_symbols()
        return await self.sync_realtime(symbols=targets, preferred_provider=preferred_provider)

    async def sync_market_indices_intraday(
        self,
        symbols: list[str] | None = None,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Sync 1-minute intraday time-sharing bars for tracked market indices."""
        targets = symbols if symbols else self._default_index_symbols()
        return await self.sync_intraday(
            symbols=targets,
            include_stocks=False,
            include_boards=False,
            preferred_provider=preferred_provider,
        )

    async def sync_market_breadth(
        self,
        *,
        mode: str = "auto",
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> dict[str, Any]:
        """Compute and persist daily/live market breadth from local DuckDB/Parquet data."""
        job_id = f"breadth-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "market_breadth", 1)
        svc = MarketOverviewService(self.duckdb_store)
        try:
            written_days = 0
            if mode in ("history", "auto"):
                hist = await asyncio.to_thread(
                    svc.compute_historical_breadth,
                    start_date=start_date,
                    end_date=end_date,
                    persist=True,
                )
                written_days += len(hist)
            rt_item = None
            if mode in ("realtime", "auto"):
                rt_item = await asyncio.to_thread(svc.compute_realtime_breadth, persist=True)
                if rt_item is not None:
                    written_days = max(written_days, 1)
            msg = f"mode={mode}, days={written_days}"
            if rt_item is not None:
                msg += f", latest={rt_item.trade_date.isoformat()}({rt_item.up_count}↑/{rt_item.down_count}↓)"
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=1,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "mode": mode,
                "days_written": written_days,
                "latest_trade_date": rt_item.trade_date.isoformat() if rt_item else None,
            }
        except Exception as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=1,
                message=str(exc),
                finished=True,
            )
            raise

    async def sync_market_capital_flow(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 120,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Fetch and persist daily SH+SZ broad market capital flow."""
        job_id = f"mflow-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "market_capital_flow", 1)
        try:
            items = await self.router.execute(
                "market_capital_flow",
                lambda p: p.fetch_market_capital_flow(
                    start_date=start_date,
                    end_date=end_date,
                    limit=limit,
                ),
                preferred_provider=preferred_provider,
            )
            written = await asyncio.to_thread(self.duckdb_store.upsert_market_capital_flow, items)
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=1,
                message=f"days={written}",
                finished=True,
            )
            return {"job_id": job_id, "status": "completed", "days_written": written}
        except Exception as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=1,
                message=str(exc),
                finished=True,
            )
            raise

    async def sync_market_margin(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        limit: int = 250,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Fetch and persist daily SH+SZ margin trading & securities lending balances."""
        job_id = f"mmargin-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "market_margin", 1)
        try:
            items = await self.router.execute(
                "market_margin",
                lambda p: p.fetch_market_margin(
                    start_date=start_date,
                    end_date=end_date,
                    limit=limit,
                ),
                preferred_provider=preferred_provider,
            )
            written = await asyncio.to_thread(self.duckdb_store.upsert_market_margin, items)
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=1,
                message=f"days={written}",
                finished=True,
            )
            return {"job_id": job_id, "status": "completed", "days_written": written}
        except Exception as exc:
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                failed_items=1,
                message=str(exc),
                finished=True,
            )
            raise

    def _compute_daily_index_pb_from_realtime(self) -> dict[str, tuple[date, float]]:
        """Compute latest-day aggregate PB (market-cap weighted, fallback median) for broad indices.

        Only populates the latest realtime snapshot date (never backfills historical PB).
        """
        rows = self.duckdb_store.query_realtime_stock_quotes_for_breadth()
        if not rows:
            return {}

        def _agg_pb(subset: list[dict[str, Any]]) -> tuple[date, float] | None:
            valid = [
                r for r in subset
                if r.get("pb") is not None and 0.0 < float(r["pb"]) < 100.0
            ]
            if not valid:
                return None
            dates = [
                r["quote_time"].date()
                for r in valid
                if isinstance(r.get("quote_time"), datetime)
            ]
            if not dates:
                return None
            snap_dt = max(dates)
            weighted = [
                (float(r["total_mv"]), float(r["pb"]))
                for r in valid
                if r.get("total_mv") is not None and float(r["total_mv"]) > 0.0
            ]
            if weighted:
                total_mv = sum(mv for mv, _ in weighted)
                total_bv = sum(mv / pb for mv, pb in weighted)
                if total_bv > 0.0:
                    return (snap_dt, round(total_mv / total_bv, 4))
            pbs = sorted(float(r["pb"]) for r in valid)
            mid = len(pbs) // 2
            med = pbs[mid] if len(pbs) % 2 == 1 else (pbs[mid - 1] + pbs[mid]) / 2.0
            return (snap_dt, round(med, 4))

        out: dict[str, tuple[date, float]] = {}
        scopes: list[tuple[str, list[dict[str, Any]]]] = [
            ("000001.SH", [r for r in rows if str(r.get("market") or "").upper() == "SH"]),
            ("000985.SH", rows),
            ("899050.BJ", [r for r in rows if str(r.get("market") or "").upper() == "BJ"]),
        ]
        for sym, subset in scopes:
            res = _agg_pb(subset)
            if res is not None:
                out[sym] = res
        return out

    async def sync_index_valuation(
        self,
        *,
        symbols: list[str] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Fetch and persist daily PE-TTM, PB, dividend yield, and ROE for market indices."""
        targets = symbols if symbols else self._default_index_symbols()
        job_id = f"idxval-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "index_valuation", len(targets))
        completed = 0
        failed = 0
        rows_written = 0
        errors: list[str] = []
        daily_pb_map = await asyncio.to_thread(self._compute_daily_index_pb_from_realtime)

        for sym in targets:
            async def _fetch_val(provider: BaseProvider, target_sym: str = sym) -> Any:
                return await provider.fetch_index_valuation(
                    target_sym,
                    start_date=start_date,
                    end_date=end_date,
                )

            try:
                items = await self.router.execute(
                    "index_valuation",
                    _fetch_val,
                    preferred_provider=preferred_provider,
                )
                if items:
                    pb_info = daily_pb_map.get(sym)
                    if pb_info is not None:
                        snap_dt, pb_val = pb_info
                        latest = max(items, key=lambda x: x.trade_date)
                        if latest.pb is None and latest.trade_date == snap_dt:
                            latest.pb = pb_val
                    rows_written += await asyncio.to_thread(
                        self.duckdb_store.upsert_index_valuation, items
                    )
                completed += 1
            except _MARKET_ITEM_SYNC_ERRORS as exc:
                failed += 1
                errors.append(f"{sym}: {exc}")
                logger.warning(f"Failed index valuation sync for {sym}: {exc}")

        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"rows={rows_written}, ok={completed}, failed={failed}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "rows_written": rows_written,
            "completed": completed,
            "failed": failed,
        }

    async def sync_market_overview(
        self,
        *,
        symbols: list[str] | None = None,
        periods: list[KlinePeriod] | None = None,
        include_intraday: bool = True,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Run all broad-market sync sub-tasks with fault isolation."""
        job_id = f"mkt-{uuid.uuid4().hex[:8]}"
        target_periods = periods or [KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY]
        steps = [
            "index_realtime",
            "index_kline",
            *(["index_intraday"] if include_intraday else []),
            "market_breadth",
            "market_capital_flow",
            "market_margin",
            "index_valuation",
        ]
        self.duckdb_store.create_job(job_id, "market_overview", len(steps))
        results: dict[str, Any] = {}
        completed = 0
        failed = 0
        errors: list[str] = []

        async def _run_step(name: str, coro: Any) -> None:
            nonlocal completed, failed
            try:
                results[name] = await coro
                completed += 1
            except Exception as exc:
                failed += 1
                errors.append(f"{name}: {exc}")
                results[name] = {"status": "failed", "error": str(exc)}
                logger.warning(f"market_overview step {name} failed: {exc}")

        await _run_step(
            "index_realtime",
            self.sync_market_indices_realtime(symbols=symbols, preferred_provider=preferred_provider),
        )
        await _run_step(
            "index_kline",
            self.sync_market_indices_kline(
                symbols=symbols,
                periods=target_periods,
                incremental=True,
                preferred_provider=preferred_provider,
            ),
        )
        if include_intraday:
            await _run_step(
                "index_intraday",
                self.sync_market_indices_intraday(symbols=symbols, preferred_provider=preferred_provider),
            )
        await _run_step("market_breadth", self.sync_market_breadth(mode="auto"))
        await _run_step(
            "market_capital_flow",
            self.sync_market_capital_flow(preferred_provider=preferred_provider),
        )
        await _run_step(
            "market_margin",
            self.sync_market_margin(preferred_provider=preferred_provider),
        )
        await _run_step(
            "index_valuation",
            self.sync_index_valuation(symbols=symbols),
        )

        status = "completed" if failed == 0 else ("partial" if completed > 0 else "failed")
        msg = f"ok={completed}/{len(steps)}, failed={failed}"
        if errors:
            msg += f" | {'; '.join(errors[:3])}"
        self.duckdb_store.update_job(
            job_id,
            status=status,
            completed_items=completed,
            failed_items=failed,
            message=msg,
            finished=True,
        )
        return {
            "job_id": job_id,
            "status": status,
            "completed": completed,
            "failed": failed,
            "steps": results,
        }

    async def sync_shortline(
        self,
        *,
        include_touched: bool = True,
        theme_count: int = 30,
        preferred_provider: str | None = None,
    ) -> dict[str, Any]:
        """Sync daily shortline sentiment, limit-up ladder, and theme strength via FailoverRouter."""
        job_id = f"shortline-{uuid.uuid4().hex[:8]}"
        self.duckdb_store.create_job(job_id, "shortline", 1)

        try:
            snapshot = await self.router.execute(
                "shortline",
                lambda p: p.fetch_shortline_snapshot(
                    include_touched=include_touched,
                    theme_count=theme_count,
                ),
                preferred_provider=preferred_provider,
                load_balance=(preferred_provider is None),
            )
            counts = self.duckdb_store.upsert_shortline_snapshot(snapshot)
            msg = (
                f"date={snapshot.trade_date}, limit_up={snapshot.market_stat.limit_up_count}, "
                f"lianban={snapshot.market_stat.lianban_count}, "
                f"highest={snapshot.market_stat.highest_ladder}, "
                f"ladder={counts['ladder_rows']}, themes={counts['theme_rows']}"
            )
            self.duckdb_store.update_job(
                job_id,
                status="completed",
                completed_items=1,
                failed_items=0,
                message=msg,
                finished=True,
            )
            return {
                "job_id": job_id,
                "status": "completed",
                "trade_date": str(snapshot.trade_date),
                "ladder_rows": counts["ladder_rows"],
                "theme_rows": counts["theme_rows"],
                "limit_up_count": snapshot.market_stat.limit_up_count,
                "highest_ladder": snapshot.market_stat.highest_ladder,
            }
        except (ProviderError, TimeoutError, OSError) as exc:
            logger.exception(
                "shortline sentiment sync failed: job_id={} error={!r}",
                job_id,
                exc,
            )
            self.duckdb_store.update_job(
                job_id,
                status="failed",
                completed_items=0,
                failed_items=1,
                message=str(exc),
                finished=True,
            )
            return {"job_id": job_id, "status": "failed", "error": str(exc)}
