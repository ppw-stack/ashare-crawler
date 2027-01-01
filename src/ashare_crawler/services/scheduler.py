"""APScheduler wrapper for realtime, intraday, daily, weekly, and monthly stock synchronization."""

from datetime import datetime, time

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from ashare_crawler.models.market import KlinePeriod
from ashare_crawler.providers.base import ProviderError
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore

_MORNING_START = time(9, 25)
_MORNING_END = time(11, 35)
_AFTERNOON_START = time(12, 55)
_AFTERNOON_END = time(15, 5)


def _is_cn_trading_window(now: datetime) -> bool:
    """Return True when ``now`` falls inside A-share trading sessions (09:25-11:35 / 12:55-15:05)."""
    if now.weekday() >= 5:
        return False
    t = now.time()
    return (_MORNING_START <= t <= _MORNING_END) or (_AFTERNOON_START <= t <= _AFTERNOON_END)


class SyncScheduler:
    """Schedules realtime, intraday, daily post-market, weekly, and monthly syncs."""

    def __init__(
        self,
        sync_service: SyncService,
        duckdb_store: DuckDBStore,
        cron_expr: str = "15 16 * * mon-fri",
        realtime_cron_expr: str = "*/5 9-11,13-15 * * mon-fri",
        realtime_sync_enabled: bool = True,
        intraday_cron_expr: str = "5 12,15 * * mon-fri",
        intraday_sync_enabled: bool = True,
        auction_cron_expr: str = "15 17 * * mon-fri",
        auction_sync_enabled: bool = True,
        retry_failed_cron_expr: str = "30 19 * * mon-fri",
        retry_max_attempts: int = 3,
        weekly_cron_expr: str = "0 2 * * sat",
        monthly_cron_expr: str = "0 4 1 * *",
        enabled: bool = True,
        post_market_intraday_enabled: bool = True,
        market_sync_enabled: bool = True,
        shortline_sync_enabled: bool = True,
    ) -> None:
        self.sync_service = sync_service
        self.duckdb_store = duckdb_store
        self.cron_expr = cron_expr
        self.realtime_cron_expr = realtime_cron_expr
        self.realtime_sync_enabled = realtime_sync_enabled
        self.intraday_cron_expr = intraday_cron_expr
        self.intraday_sync_enabled = intraday_sync_enabled
        self.auction_cron_expr = auction_cron_expr
        self.auction_sync_enabled = auction_sync_enabled
        self.retry_failed_cron_expr = retry_failed_cron_expr
        self.retry_max_attempts = max(1, retry_max_attempts)
        self.weekly_cron_expr = weekly_cron_expr
        self.monthly_cron_expr = monthly_cron_expr
        self.enabled = enabled
        self.post_market_intraday_enabled = post_market_intraday_enabled
        self.market_sync_enabled = market_sync_enabled
        self.shortline_sync_enabled = shortline_sync_enabled
        self._scheduler = AsyncIOScheduler()

    def start(self) -> None:
        if not self.enabled:
            logger.info("Background sync scheduler disabled by configuration")
            return
        if self.realtime_sync_enabled:
            self._scheduler.add_job(
                self._run_realtime_sync,
                trigger=CronTrigger.from_crontab(self.realtime_cron_expr),
                id="realtime_sync",
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=60,
            )
        if self.intraday_sync_enabled:
            self._scheduler.add_job(
                self._run_intraday_sync,
                trigger=CronTrigger.from_crontab(self.intraday_cron_expr),
                id="intraday_sync",
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=300,
            )
        if self.auction_sync_enabled:
            self._scheduler.add_job(
                self._run_auction_sync,
                trigger=CronTrigger.from_crontab(self.auction_cron_expr),
                id="auction_sync",
                replace_existing=True,
                max_instances=1,
                coalesce=True,
                misfire_grace_time=600,
            )
        self._scheduler.add_job(
            self._run_post_market_sync,
            trigger=CronTrigger.from_crontab(self.cron_expr),
            id="post_market_sync",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=600,
        )
        self._scheduler.add_job(
            self._run_retry_failed_sync,
            trigger=CronTrigger.from_crontab(self.retry_failed_cron_expr),
            id="retry_failed_sync",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=600,
        )
        self._scheduler.add_job(
            self._run_weekly_sync,
            trigger=CronTrigger.from_crontab(self.weekly_cron_expr),
            id="weekly_kline_sync",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=3600,
        )
        self._scheduler.add_job(
            self._run_monthly_sync,
            trigger=CronTrigger.from_crontab(self.monthly_cron_expr),
            id="monthly_kline_sync",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=3600,
        )
        self._scheduler.start()
        logger.info(
            "Started sync scheduler with "
            f"realtime={self.realtime_cron_expr if self.realtime_sync_enabled else 'disabled'!r}, "
            f"intraday={self.intraday_cron_expr if self.intraday_sync_enabled else 'disabled'!r}, "
            f"auction={self.auction_cron_expr if self.auction_sync_enabled else 'disabled'!r}, "
            f"daily={self.cron_expr!r}, retry_failed={self.retry_failed_cron_expr!r}, "
            f"weekly={self.weekly_cron_expr!r}, monthly={self.monthly_cron_expr!r}"
        )

    def shutdown(self) -> None:
        if self._scheduler.running:
            self._scheduler.shutdown(wait=False)

    async def _run_post_market_sync(self) -> None:
        # 1. Refresh full stock universe daily to capture new listings / renames
        try:
            await self.sync_service.sync_stock_list()
        except Exception as exc:
            logger.warning(f"Post-market stock_list refresh failed, using cached universe: {exc}")

        stocks = self.duckdb_store.query_stocks(limit=10000)
        symbols = [s["symbol"] for s in stocks]

        # 2. Incremental daily K-line sync (all 3 adjust types)
        if symbols:
            try:
                await self.sync_service.sync_klines(
                    symbols=symbols,
                    periods=[KlinePeriod.DAILY],
                    incremental=True,
                )
            except Exception as exc:
                logger.warning(f"Post-market daily kline incremental sync failed: {exc}")

        # 3. Refresh industry & concept boards
        try:
            await self.sync_service.sync_boards()
        except Exception as exc:
            logger.warning(f"Post-market boards sync failed: {exc}")

        # 4. Incremental daily industry & concept board K-lines
        try:
            await self.sync_service.sync_board_klines(
                periods=[KlinePeriod.DAILY],
                incremental=True,
            )
        except Exception as exc:
            logger.warning(f"Post-market daily board kline incremental sync failed: {exc}")

        # 5. Refresh board constituent stock mappings
        try:
            await self.sync_service.sync_board_members()
        except Exception as exc:
            logger.warning(f"Post-market board_members sync failed: {exc}")

        # 6. Persist daily 1-minute intraday time-sharing data for stocks and THS boards
        if self.post_market_intraday_enabled:
            try:
                await self.sync_service.sync_intraday(
                    include_stocks=True,
                    include_boards=True,
                )
            except (httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                logger.warning(f"Post-market intraday sync failed: {exc}")

        # 7. Sync broad market indices, breadth, capital flow, margin, and index valuations
        if self.market_sync_enabled:
            try:
                await self.sync_service.sync_market_overview(
                    include_intraday=self.post_market_intraday_enabled,
                )
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                logger.exception(f"Post-market market_overview sync failed: {exc}")

        # 8. Sync daily shortline sentiment, limit-up ladder, and theme strength
        if self.shortline_sync_enabled:
            try:
                await self.sync_service.sync_shortline()
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                logger.exception(f"Post-market shortline sync failed: {exc}")

    async def _sync_periodic_klines(self, period: KlinePeriod, label: str) -> None:
        stocks = self.duckdb_store.query_stocks(limit=10000)
        symbols = [s["symbol"] for s in stocks]

        if symbols:
            try:
                await self.sync_service.sync_klines(
                    symbols=symbols,
                    periods=[period],
                    incremental=True,
                )
            except (httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                logger.warning(f"Scheduled {label} kline incremental sync failed: {exc}")

        try:
            await self.sync_service.sync_board_klines(
                periods=[period],
                incremental=True,
            )
        except (httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
            logger.warning(f"Scheduled {label} board kline incremental sync failed: {exc}")

        if self.market_sync_enabled:
            try:
                await self.sync_service.sync_market_indices_kline(
                    periods=[period],
                    incremental=True,
                )
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                logger.exception(f"Scheduled {label} market index kline sync failed: {exc}")

    async def _run_realtime_sync(
        self,
        *,
        now: datetime | None = None,
        ignore_trading_window: bool = False,
    ) -> None:
        current = now or datetime.now()
        if not ignore_trading_window and not _is_cn_trading_window(current):
            logger.debug(f"Skipping scheduled realtime sync outside trading window ({current.time()})")
            return
        stocks = self.duckdb_store.query_stocks(limit=10000, include_latest=False)
        symbols = [s["symbol"] for s in stocks]
        if symbols:
            try:
                await self.sync_service.sync_realtime(symbols=symbols)
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError):
                logger.exception("Scheduled realtime sync failed")

        if self.market_sync_enabled:
            try:
                await self.sync_service.sync_market_indices_realtime()
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError):
                logger.exception("Scheduled market index realtime sync failed")
            if symbols:
                try:
                    await self.sync_service.sync_market_breadth(mode="realtime")
                except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError):
                    logger.exception("Scheduled realtime market breadth sync failed")

    async def _run_intraday_sync(self) -> None:
        try:
            await self.sync_service.sync_intraday(
                include_stocks=True,
                include_boards=True,
            )
        except (httpx.HTTPError, TimeoutError, OSError, ValueError):
            logger.exception("Scheduled intraday sync failed")
        if self.market_sync_enabled:
            try:
                await self.sync_service.sync_market_indices_intraday()
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError):
                logger.exception("Scheduled market index intraday sync failed")

    async def _run_auction_sync(self) -> None:
        try:
            await self.sync_service.sync_auction()
        except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError):
            logger.exception("Scheduled auction sync failed")

    async def _run_retry_failed_sync(self) -> None:
        try:
            await self.sync_service.retry_failed_items(max_attempts=self.retry_max_attempts)
        except (httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
            logger.warning(f"Scheduled retry_failed sync failed: {exc}")

    async def _run_weekly_sync(self) -> None:
        await self._sync_periodic_klines(KlinePeriod.WEEKLY, "weekly")

    async def _run_monthly_sync(self) -> None:
        await self._sync_periodic_klines(KlinePeriod.MONTHLY, "monthly")
