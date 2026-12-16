"""APScheduler wrapper for post-market incremental stock synchronization."""

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from ashare_crawler.models.market import KlinePeriod
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore


class SyncScheduler:
    """Schedules daily post-market incremental K-line & board syncs."""

    def __init__(
        self,
        sync_service: SyncService,
        duckdb_store: DuckDBStore,
        cron_expr: str = "30 15 * * 1-5",
        enabled: bool = True,
    ) -> None:
        self.sync_service = sync_service
        self.duckdb_store = duckdb_store
        self.cron_expr = cron_expr
        self.enabled = enabled
        self._scheduler = AsyncIOScheduler()

    def start(self) -> None:
        if not self.enabled:
            logger.info("Background sync scheduler disabled by configuration")
            return
        trigger = CronTrigger.from_crontab(self.cron_expr)
        self._scheduler.add_job(
            self._run_post_market_sync,
            trigger=trigger,
            id="post_market_sync",
            replace_existing=True,
        )
        self._scheduler.start()
        logger.info(f"Started post-market scheduler with cron={self.cron_expr!r}")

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

        # 2. Incremental daily / weekly / monthly K-line sync (all 3 adjust types)
        if symbols:
            try:
                await self.sync_service.sync_klines(
                    symbols=symbols,
                    periods=[KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY],
                    incremental=True,
                )
            except Exception as exc:
                logger.warning(f"Post-market kline incremental sync failed: {exc}")

        # 3. Refresh industry & concept boards
        try:
            await self.sync_service.sync_boards_and_heat()
        except Exception as exc:
            logger.warning(f"Post-market boards sync failed: {exc}")

        # 4. Incremental industry & concept board K-lines
        try:
            await self.sync_service.sync_board_klines(
                periods=[KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY],
                incremental=True,
            )
        except Exception as exc:
            logger.warning(f"Post-market board kline incremental sync failed: {exc}")

        # 5. Refresh board constituent stock mappings
        try:
            await self.sync_service.sync_board_members()
        except Exception as exc:
            logger.warning(f"Post-market board_members sync failed: {exc}")
