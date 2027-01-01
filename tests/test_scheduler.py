"""Unit tests for SyncScheduler daily, weekly, and monthly job splitting."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from ashare_crawler.models.market import KlinePeriod
from ashare_crawler.providers.base import ProviderError
from ashare_crawler.services.scheduler import SyncScheduler


def _make_scheduler() -> tuple[SyncScheduler, MagicMock, MagicMock]:
    sync_service = MagicMock()
    sync_service.sync_stock_list = AsyncMock()
    sync_service.sync_klines = AsyncMock()
    sync_service.sync_boards = AsyncMock()
    sync_service.sync_board_klines = AsyncMock()
    sync_service.sync_board_members = AsyncMock()
    sync_service.sync_intraday = AsyncMock()
    sync_service.sync_auction = AsyncMock()
    sync_service.sync_realtime = AsyncMock()
    sync_service.sync_market_indices_kline = AsyncMock()
    sync_service.sync_market_indices_realtime = AsyncMock()
    sync_service.sync_market_indices_intraday = AsyncMock()
    sync_service.sync_market_breadth = AsyncMock()
    sync_service.sync_market_overview = AsyncMock()
    sync_service.sync_shortline = AsyncMock()
    sync_service.retry_failed_items = AsyncMock()

    duckdb_store = MagicMock()
    duckdb_store.query_stocks.return_value = [
        {"symbol": "600519.SH"},
        {"symbol": "000001.SZ"},
    ]
    scheduler = SyncScheduler(sync_service=sync_service, duckdb_store=duckdb_store, enabled=True)
    return scheduler, sync_service, duckdb_store


@pytest.mark.asyncio
async def test_scheduler_registers_three_cron_jobs_with_expected_weekdays() -> None:
    scheduler, _, _ = _make_scheduler()
    scheduler.start()
    try:
        jobs = {job.id: job for job in scheduler._scheduler.get_jobs()}
        assert set(jobs) == {
            "realtime_sync",
            "intraday_sync",
            "auction_sync",
            "post_market_sync",
            "retry_failed_sync",
            "weekly_kline_sync",
            "monthly_kline_sync",
        }

        # Reference: Thursday 2026-12-17 16:30 UTC. Cron triggers use the local timezone, so this
        # instant must fall after the daily 16:15 slot in both UTC and Asia/Shanghai.
        ref = datetime(2026, 12, 17, 16, 30, tzinfo=UTC)
        rt_next = jobs["realtime_sync"].trigger.get_next_fire_time(None, ref)
        intra_next = jobs["intraday_sync"].trigger.get_next_fire_time(None, ref)
        daily_next = jobs["post_market_sync"].trigger.get_next_fire_time(None, ref)
        retry_next = jobs["retry_failed_sync"].trigger.get_next_fire_time(None, ref)
        weekly_next = jobs["weekly_kline_sync"].trigger.get_next_fire_time(None, ref)
        monthly_next = jobs["monthly_kline_sync"].trigger.get_next_fire_time(None, ref)

        assert rt_next is not None
        assert (rt_next.year, rt_next.month, rt_next.day, rt_next.hour, rt_next.minute) == (
            2026,
            12,
            18,
            9,
            0,
        )
        assert intra_next is not None
        assert (intra_next.year, intra_next.month, intra_next.day, intra_next.hour, intra_next.minute) == (
            2026,
            12,
            18,
            12,
            5,
        )
        intra_afternoon = jobs["intraday_sync"].trigger.get_next_fire_time(intra_next, intra_next)
        assert intra_afternoon is not None
        assert (intra_afternoon.hour, intra_afternoon.minute) == (15, 5)

        assert daily_next is not None
        assert (daily_next.year, daily_next.month, daily_next.day, daily_next.hour, daily_next.minute) == (
            2026,
            12,
            18,
            16,
            15,
        )
        assert retry_next is not None
        assert (retry_next.hour, retry_next.minute) == (19, 30)
        assert retry_next.weekday() in range(0, 5)
        # Next daily after Friday 16:15 must be Monday (skipping Saturday/Sunday)
        daily_after_fri = jobs["post_market_sync"].trigger.get_next_fire_time(daily_next, daily_next)
        assert daily_after_fri is not None
        assert daily_after_fri.weekday() == 0  # Monday

        assert weekly_next is not None
        assert weekly_next.weekday() == 5  # Saturday
        assert (weekly_next.hour, weekly_next.minute) == (2, 0)

        assert monthly_next is not None
        assert (monthly_next.day, monthly_next.hour, monthly_next.minute) == (1, 4, 0)
    finally:
        scheduler.shutdown()


@pytest.mark.asyncio
async def test_daily_sync_only_runs_daily_period() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_post_market_sync()

    sync_service.sync_stock_list.assert_awaited_once()
    sync_service.sync_klines.assert_awaited_once_with(
        symbols=["600519.SH", "000001.SZ"],
        periods=[KlinePeriod.DAILY],
        incremental=True,
    )
    sync_service.sync_boards.assert_awaited_once()
    sync_service.sync_board_klines.assert_awaited_once_with(
        periods=[KlinePeriod.DAILY],
        incremental=True,
    )
    sync_service.sync_board_members.assert_awaited_once()
    sync_service.sync_intraday.assert_awaited_once_with(
        include_stocks=True,
        include_boards=True,
    )
    sync_service.sync_market_overview.assert_awaited_once_with(include_intraday=True)
    sync_service.sync_shortline.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_daily_sync_skips_shortline_when_disabled() -> None:
    """Verify the post-market job does not run shortline sync when its switch is off."""
    scheduler, sync_service, _ = _make_scheduler()
    scheduler.shortline_sync_enabled = False
    await scheduler._run_post_market_sync()

    sync_service.sync_shortline.assert_not_awaited()


@pytest.mark.asyncio
async def test_daily_sync_skips_market_overview_when_disabled() -> None:
    """Verify the post-market job does not run the market overview sync when its switch is off."""
    scheduler, sync_service, _ = _make_scheduler()
    scheduler.market_sync_enabled = False
    await scheduler._run_post_market_sync()

    sync_service.sync_market_overview.assert_not_awaited()


@pytest.mark.asyncio
async def test_daily_sync_skips_intraday_when_disabled() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    scheduler.post_market_intraday_enabled = False
    await scheduler._run_post_market_sync()

    sync_service.sync_intraday.assert_not_awaited()


@pytest.mark.asyncio
async def test_retry_failed_sync_invokes_retry_failed_items() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_retry_failed_sync()

    sync_service.retry_failed_items.assert_awaited_once_with(max_attempts=3)


@pytest.mark.asyncio
async def test_weekly_sync_only_runs_weekly_period() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_weekly_sync()

    sync_service.sync_klines.assert_awaited_once_with(
        symbols=["600519.SH", "000001.SZ"],
        periods=[KlinePeriod.WEEKLY],
        incremental=True,
    )
    sync_service.sync_board_klines.assert_awaited_once_with(
        periods=[KlinePeriod.WEEKLY],
        incremental=True,
    )


@pytest.mark.asyncio
async def test_monthly_sync_only_runs_monthly_period() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_monthly_sync()

    sync_service.sync_klines.assert_awaited_once_with(
        symbols=["600519.SH", "000001.SZ"],
        periods=[KlinePeriod.MONTHLY],
        incremental=True,
    )
    sync_service.sync_board_klines.assert_awaited_once_with(
        periods=[KlinePeriod.MONTHLY],
        incremental=True,
    )


@pytest.mark.asyncio
async def test_realtime_sync_respects_trading_window() -> None:
    scheduler, sync_service, _ = _make_scheduler()

    # Outside trading hours (lunch break 12:00 and weekend) -> skipped
    await scheduler._run_realtime_sync(now=datetime(2026, 12, 24, 12, 0))
    await scheduler._run_realtime_sync(now=datetime(2026, 12, 26, 10, 0))
    sync_service.sync_realtime.assert_not_awaited()

    # Inside trading window (Thursday 10:15) -> runs full-market realtime sync
    await scheduler._run_realtime_sync(now=datetime(2026, 12, 24, 10, 15))
    sync_service.sync_realtime.assert_awaited_once_with(symbols=["600519.SH", "000001.SZ"])


@pytest.mark.asyncio
async def test_intraday_sync_runs_for_stocks_and_boards() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_intraday_sync()

    sync_service.sync_intraday.assert_awaited_once_with(
        include_stocks=True,
        include_boards=True,
    )
    sync_service.sync_market_indices_intraday.assert_awaited_once()


@pytest.mark.asyncio
async def test_auction_sync_runs_and_can_be_disabled() -> None:
    scheduler, sync_service, _ = _make_scheduler()
    await scheduler._run_auction_sync()
    sync_service.sync_auction.assert_awaited_once_with()

    scheduler.auction_sync_enabled = False
    scheduler.start()
    try:
        ids = {job.id for job in scheduler._scheduler.get_jobs()}
        assert "auction_sync" not in ids
    finally:
        scheduler.shutdown()


@pytest.mark.asyncio
async def test_realtime_and_intraday_jobs_can_be_disabled() -> None:
    scheduler, _, _ = _make_scheduler()
    scheduler.realtime_sync_enabled = False
    scheduler.intraday_sync_enabled = False
    scheduler.start()
    try:
        ids = {job.id for job in scheduler._scheduler.get_jobs()}
        assert "realtime_sync" not in ids
        assert "intraday_sync" not in ids
    finally:
        scheduler.shutdown()


@pytest.mark.asyncio
async def test_realtime_sync_logs_expected_failures_with_traceback_and_reraises_unexpected() -> None:
    scheduler, sync_service, _ = _make_scheduler()

    sync_service.sync_realtime = AsyncMock(side_effect=ProviderError("All providers failed"))
    await scheduler._run_realtime_sync(now=datetime(2026, 12, 24, 10, 15))

    sync_service.sync_realtime = AsyncMock(side_effect=RuntimeError("bug"))
    with pytest.raises(RuntimeError, match="bug"):
        await scheduler._run_realtime_sync(now=datetime(2026, 12, 24, 10, 15))


@pytest.mark.asyncio
async def test_intraday_sync_logs_expected_failures_with_traceback_and_reraises_unexpected() -> None:
    scheduler, sync_service, _ = _make_scheduler()

    sync_service.sync_intraday = AsyncMock(side_effect=httpx.ConnectError("down"))
    await scheduler._run_intraday_sync()

    sync_service.sync_intraday = AsyncMock(side_effect=RuntimeError("bug"))
    with pytest.raises(RuntimeError, match="bug"):
        await scheduler._run_intraday_sync()


@pytest.mark.asyncio
async def test_market_overview_syncs_log_expected_failures_and_reraise_unexpected() -> None:
    scheduler, sync_service, _ = _make_scheduler()

    # Market capital-flow failures surface as ProviderError from the provider layer.
    sync_service.sync_market_overview = AsyncMock(
        side_effect=ProviderError("Eastmoney market capital flow failed (SH: timeout)")
    )
    await scheduler._run_post_market_sync()
    sync_service.sync_market_overview.assert_awaited_once()

    sync_service.sync_market_overview = AsyncMock(side_effect=httpx.ConnectError("down"))
    await scheduler._run_post_market_sync()
    sync_service.sync_market_overview.assert_awaited_once()

    sync_service.sync_market_indices_kline = AsyncMock(side_effect=ProviderError("All providers failed"))
    await scheduler._run_weekly_sync()
    sync_service.sync_market_indices_kline.assert_awaited_once()

    sync_service.sync_market_overview = AsyncMock(side_effect=RuntimeError("bug"))
    with pytest.raises(RuntimeError, match="bug"):
        await scheduler._run_post_market_sync()


@pytest.mark.asyncio
async def test_shortline_sync_logs_expected_failures_and_reraises_unexpected() -> None:
    scheduler, sync_service, _ = _make_scheduler()

    sync_service.sync_shortline = AsyncMock(side_effect=ProviderError("eltdx timeout"))
    await scheduler._run_post_market_sync()
    sync_service.sync_shortline.assert_awaited_once()

    sync_service.sync_shortline = AsyncMock(side_effect=RuntimeError("bug"))
    with pytest.raises(RuntimeError, match="bug"):
        await scheduler._run_post_market_sync()


@pytest.mark.asyncio
async def test_scheduler_sets_misfire_grace_time_and_coalesce() -> None:
    scheduler, _, _ = _make_scheduler()
    scheduler.start()
    try:
        jobs = {job.id: job for job in scheduler._scheduler.get_jobs()}
        expected_grace = {
            "realtime_sync": 60,
            "intraday_sync": 300,
            "auction_sync": 600,
            "post_market_sync": 600,
            "retry_failed_sync": 600,
            "weekly_kline_sync": 3600,
            "monthly_kline_sync": 3600,
        }
        assert set(jobs) == set(expected_grace)
        for job_id, grace in expected_grace.items():
            assert jobs[job_id].misfire_grace_time == grace, job_id
            assert jobs[job_id].coalesce is True, job_id
            assert jobs[job_id].max_instances == 1, job_id
    finally:
        scheduler.shutdown()
