"""APScheduler wrapper for post-market incremental A-share synchronization."""

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from ashare_crawler.models.market import AdjustType, KlinePeriod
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
        stocks = self.duckdb_store.query_stocks(limit=5000)
        if not stocks:
            await self.sync_service.sync_stock_list()
            stocks = self.duckdb_store.query_stocks(limit=5000)

        symbols = [s["symbol"] for s in stocks]
        if symbols:
            await self.sync_service.sync_klines(
                symbols=symbols,
                periods=[KlinePeriod.DAILY, KlinePeriod.WEEKLY, KlinePeriod.MONTHLY],
                adjust=AdjustType.QFQ,
                incremental=True,
            )
        await self.sync_service.sync_boards_and_heat()
