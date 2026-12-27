"""FastAPI application, lifespan wiring, and REST endpoints."""

import asyncio
import math
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from loguru import logger
from pydantic import BaseModel, Field

from ashare_crawler.config import Settings, get_settings
from ashare_crawler.models.market import AdjustType, BoardType, KlinePeriod
from ashare_crawler.models.portfolio import PortfolioTradeCreate
from ashare_crawler.models.symbol import (
    Symbol,
    is_board_code,
    is_index_symbol,
    normalize_kline_symbol,
)
from ashare_crawler.providers import (
    AsyncHttpClient,
    BaoStockProvider,
    ClashSubscriptionManager,
    CookieStore,
    EastmoneyProvider,
    EltdxProvider,
    ExchangeProvider,
    FailoverRouter,
    MarketValuationProvider,
    ProviderError,
    ProxyPoolClient,
    TencentProvider,
    THSProvider,
    XueqiuProvider,
)
from ashare_crawler.services.cyq import (
    DEFAULT_CYQ_BINS,
    DEFAULT_CYQ_DECAY,
    DEFAULT_CYQ_WINDOW,
    calculate_cyq,
)
from ashare_crawler.services.indicators import (
    INDICATOR_COLUMNS,
    INDICATOR_WARMUP_BARS,
    compute_indicators,
    parse_indicators_param,
)
from ashare_crawler.services.market_overview_service import MarketOverviewService
from ashare_crawler.services.portfolio_service import PortfolioService
from ashare_crawler.services.scheduler import SyncScheduler
from ashare_crawler.services.shortline_service import ShortlineService
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore

_WEB_INDEX = Path(__file__).resolve().parent.parent / "web" / "index.html"
_WEB_STATIC = Path(__file__).resolve().parent.parent / "web" / "static"


@dataclass
class AppContainer:
    settings: Settings
    client: httpx.AsyncClient
    proxy_pool: ProxyPoolClient
    clash_manager: ClashSubscriptionManager | None
    parquet_store: ParquetStore
    duckdb_store: DuckDBStore
    router: FailoverRouter
    sync_service: SyncService
    scheduler: SyncScheduler
    portfolio_service: PortfolioService | None = None
    market_overview_service: MarketOverviewService | None = None
    shortline_service: ShortlineService | None = None
    cookie_stores: dict[str, CookieStore] = field(default_factory=dict)


class ProviderCookieUpdateRequest(BaseModel):
    """Request body for ``POST /api/providers/{provider}/cookie``."""

    cookie: str = Field(..., min_length=1, description="Cookie header value (optional 'Cookie:' prefix accepted)")
    persist: bool = Field(default=True, description="Persist cookie to disk so it survives restarts")
    reset_breaker: bool = Field(default=True, description="Reset provider circuit-breaker cooldown immediately")


class PortfolioCsvImportRequest(BaseModel):
    csv_text: str = Field(..., min_length=1)


class SyncTriggerRequest(BaseModel):
    action: str = Field(
        ...,
        pattern="^(stock_list|kline|realtime|boards|board_members|board_kline|intraday|auction|retry_failed|cyq|indicators|market_overview|index_kline|market_breadth|market_capital_flow|market_margin|index_valuation|shortline)$",
    )
    symbols: list[str] = Field(default_factory=lambda: ["600519.SH", "000001.SZ"])
    periods: list[KlinePeriod] = Field(default_factory=lambda: [KlinePeriod.DAILY])
    adjust: AdjustType | None = None
    start_date: date | None = None
    end_date: date | None = None
    incremental: bool = True
    reverse_chronological: bool = False
    board_type: BoardType | None = None
    board_codes: list[str] | None = None
    include_stocks: bool = True
    include_boards: bool = True
    provider: str | None = None
    background: bool = False


def build_container(settings: Settings) -> AppContainer:
    settings.ensure_dirs()
    limits = httpx.Limits(
        max_connections=max(64, settings.max_concurrency * 4),
        max_keepalive_connections=max(32, settings.max_concurrency * 2),
    )
    client = httpx.AsyncClient(
        timeout=settings.request_timeout,
        follow_redirects=True,
        limits=limits,
    )
    proxy_providers = settings.parsed_proxy_providers()
    clash_sub_url = (settings.clash_sub_url or "").strip()
    static_proxy_urls = settings.parsed_proxy_urls()
    single_proxy_url = (settings.proxy_url or "").strip()

    if clash_sub_url:
        proxy_mode = "clash"
        initial_proxy_urls: list[str] = []
    elif static_proxy_urls:
        proxy_mode = "pool"
        initial_proxy_urls = static_proxy_urls
    elif single_proxy_url:
        proxy_mode = "single"
        initial_proxy_urls = [single_proxy_url]
    else:
        proxy_mode = "disabled"
        initial_proxy_urls = []

    proxy_pool = ProxyPoolClient(
        direct_client=client,
        mode=proxy_mode,
        proxy_urls=initial_proxy_urls,
        proxy_providers=proxy_providers,
        timeout=settings.request_timeout,
        fallback_direct=settings.proxy_fallback_direct,
        max_retries=settings.proxy_max_retries,
        failure_threshold=settings.proxy_failure_threshold,
        cooldown_seconds=settings.proxy_cooldown_seconds,
    )
    clash_manager: ClashSubscriptionManager | None = None
    if proxy_mode == "clash":
        clash_manager = ClashSubscriptionManager(
            proxy_pool=proxy_pool,
            sub_url=clash_sub_url,
            controller_url=settings.clash_controller_url,
            secret=settings.clash_secret,
            proxy_host=settings.clash_proxy_host,
            base_port=settings.clash_base_port,
            slot_count=settings.clash_slot_count,
            max_slots=settings.clash_max_slots,
            node_filter=settings.clash_node_filter,
            node_exclude_filter=settings.clash_node_exclude_filter,
            sub_update_interval=settings.clash_sub_update_interval,
            health_check_url=settings.clash_health_check_url,
        )

    def _client_for(provider_name: str) -> AsyncHttpClient:
        if proxy_mode != "disabled" and provider_name in proxy_providers:
            return proxy_pool
        return client

    ths_cookie_store = CookieStore(
        "ths",
        env_cookie=settings.ths_cookie,
        file_path=settings.ths_cookie_file or (settings.data_dir / "ths_cookie.txt"),
    )
    xueqiu_cookie_store = CookieStore(
        "xueqiu",
        env_cookie=settings.xueqiu_cookie,
        file_path=settings.xueqiu_cookie_file or (settings.data_dir / "xueqiu_cookie.txt"),
    )
    cookie_stores = {
        "ths": ths_cookie_store,
        "xueqiu": xueqiu_cookie_store,
    }

    providers = {
        "eastmoney": EastmoneyProvider(
            client=_client_for("eastmoney"),
            rate_per_sec=settings.default_rate_limit,
            auction_rate_per_sec=settings.auction_rate_limit,
            auction_jitter_sec=settings.auction_jitter_sec,
            auction_client=(
                proxy_pool
                if proxy_mode != "disabled"
                and ("auction" in proxy_providers or "eastmoney" in proxy_providers)
                else None
            ),
        ),
        "tencent": TencentProvider(
            client=_client_for("tencent"),
            rate_per_sec=settings.default_rate_limit,
            intraday_client=(
                proxy_pool
                if proxy_mode != "disabled"
                and ("intraday" in proxy_providers or "tencent" in proxy_providers)
                else None
            ),
        ),
        "xueqiu": XueqiuProvider(
            client=_client_for("xueqiu"),
            cookie_store=xueqiu_cookie_store,
            rate_per_sec=min(settings.default_rate_limit, 2.0),
        ),
        "ths": THSProvider(
            client=_client_for("ths"),
            cookie_store=ths_cookie_store,
            rate_per_sec=min(settings.default_rate_limit, 2.0),
            intraday_client=(
                proxy_pool
                if proxy_mode != "disabled"
                and ("intraday" in proxy_providers or "ths" in proxy_providers)
                else None
            ),
            clid_cache_path=settings.data_dir / "ths_clid_cache.json",
        ),
        "baostock": BaoStockProvider(
            client=client,
            rate_per_sec=settings.default_rate_limit,
            timeout=settings.request_timeout,
        ),
        "eltdx": EltdxProvider(
            client=client,
            rate_per_sec=settings.eltdx_rate_limit,
            timeout=settings.request_timeout,
        ),
        "exchange": ExchangeProvider(
            client=_client_for("exchange"),
            rate_per_sec=settings.default_rate_limit,
        ),
        "market_valuation": MarketValuationProvider(
            client=_client_for("market_valuation"),
            rate_per_sec=min(settings.default_rate_limit, 2.0),
        ),
    }
    router = FailoverRouter(
        providers=providers,
        load_balance_enabled=settings.load_balance_enabled,
    )
    for store in cookie_stores.values():
        store.set_on_change(router.reset_provider)
    parquet_store = ParquetStore(settings.parquet_dir)
    duckdb_store = DuckDBStore(settings.duckdb_path, parquet_store)
    sync_service = SyncService(
        router=router,
        parquet_store=parquet_store,
        duckdb_store=duckdb_store,
        max_concurrency=settings.max_concurrency,
        default_adjusts=settings.parsed_default_adjusts(),
        auction_max_concurrency=settings.auction_max_concurrency,
    )
    scheduler = SyncScheduler(
        sync_service=sync_service,
        duckdb_store=duckdb_store,
        cron_expr=settings.daily_sync_cron,
        realtime_cron_expr=settings.realtime_sync_cron,
        realtime_sync_enabled=settings.realtime_sync_enabled,
        intraday_cron_expr=settings.intraday_sync_cron,
        intraday_sync_enabled=settings.intraday_sync_enabled,
        auction_cron_expr=settings.auction_sync_cron,
        auction_sync_enabled=settings.auction_sync_enabled,
        retry_failed_cron_expr=settings.retry_failed_cron,
        retry_max_attempts=settings.retry_max_attempts,
        weekly_cron_expr=settings.weekly_sync_cron,
        monthly_cron_expr=settings.monthly_sync_cron,
        enabled=settings.scheduler_enabled,
        post_market_intraday_enabled=settings.post_market_intraday_enabled,
        market_sync_enabled=settings.market_sync_enabled,
        shortline_sync_enabled=settings.shortline_sync_enabled,
    )
    portfolio_service = PortfolioService(duckdb_store=duckdb_store)
    market_overview_service = MarketOverviewService(duckdb_store=duckdb_store)
    shortline_service = ShortlineService(duckdb_store=duckdb_store)
    return AppContainer(
        settings=settings,
        client=client,
        proxy_pool=proxy_pool,
        clash_manager=clash_manager,
        parquet_store=parquet_store,
        duckdb_store=duckdb_store,
        router=router,
        sync_service=sync_service,
        scheduler=scheduler,
        portfolio_service=portfolio_service,
        market_overview_service=market_overview_service,
        shortline_service=shortline_service,
        cookie_stores=cookie_stores,
    )


def create_app(custom_container: AppContainer | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        if custom_container is not None:
            app_instance.state.container = custom_container
            yield
            return

        settings = get_settings()
        container = build_container(settings)
        if container.clash_manager is not None:
            await container.clash_manager.start()
        container.scheduler.start()
        app_instance.state.container = container
        try:
            yield
        finally:
            container.scheduler.shutdown()
            if container.clash_manager is not None:
                try:
                    await container.clash_manager.stop()
                except Exception as exc:
                    logger.warning(f"Clash manager stop failed during shutdown: {exc}")
            try:
                await container.proxy_pool.aclose()
            except Exception as exc:
                logger.warning(f"Proxy pool close failed during shutdown: {exc}")
            baostock_provider = container.router.providers.get("baostock")
            if isinstance(baostock_provider, BaoStockProvider):
                try:
                    baostock_provider.close()
                except Exception as exc:
                    logger.warning(f"BaoStock logout failed during shutdown: {exc}")
            ths_provider = container.router.providers.get("ths")
            if isinstance(ths_provider, THSProvider):
                try:
                    ths_provider.flush_clid_cache()
                except Exception as exc:
                    logger.warning(f"THS clid cache flush failed during shutdown: {exc}")
            eltdx_provider = container.router.providers.get("eltdx")
            if isinstance(eltdx_provider, EltdxProvider):
                try:
                    eltdx_provider.close()
                except (OSError, RuntimeError, ProviderError) as exc:
                    logger.warning(f"ELTDX client close failed during shutdown: {exc}")
                except Exception:
                    # Unknown errors (e.g. programming mistakes) must not be swallowed as a
                    # routine shutdown warning: log the traceback and let it surface.
                    logger.exception("Unexpected error closing ELTDX client during shutdown")
                    # Still release the HTTP client and DuckDB file lock before surfacing it.
                    try:
                        await container.client.aclose()
                    finally:
                        container.duckdb_store.close()
                    raise
            await container.client.aclose()
            container.duckdb_store.close()

    api = FastAPI(
        title="股票多平台数据爬取与管理平台",
        version="0.1.0",
        lifespan=lifespan,
    )
    api.mount("/static", StaticFiles(directory=_WEB_STATIC), name="static")

    def _c() -> AppContainer:
        return api.state.container

    @api.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        if _WEB_INDEX.exists():
            return HTMLResponse(_WEB_INDEX.read_text(encoding="utf-8"))
        return HTMLResponse("<h1>Stock Crawler API</h1>")

    @api.get("/api/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "storage": _c().duckdb_store.get_storage_stats(),
        }

    @api.get("/api/providers/status")
    def providers_status() -> dict[str, Any]:
        return {"providers": _c().router.get_status()}

    def _get_cookie_store(provider: str) -> CookieStore:
        """Return the ``CookieStore`` registered for ``provider`` (case-insensitive).

        Raises:
            HTTPException: 404 if the provider does not support cookie hot-reload.
        """
        key = provider.strip().lower()
        store = _c().cookie_stores.get(key)
        if store is None:
            supported = ", ".join(sorted(_c().cookie_stores.keys())) or "none"
            raise HTTPException(
                status_code=404,
                detail=f"Provider {provider!r} does not support cookie hot-reload (supported: {supported})",
            )
        return store

    @api.get("/api/providers/{provider}/cookie")
    def get_provider_cookie_status(provider: str) -> dict[str, Any]:
        """Return the provider's cookie metadata (no secret value) and breaker health.

        Raises:
            HTTPException: 404 if the provider does not support cookie hot-reload.
        """
        key = provider.strip().lower()
        store = _get_cookie_store(key)
        cookie_status = store.get_status()
        health = _c().router.health.get(key)
        return {
            "cookie": cookie_status,
            "provider_health": health.to_dict() if health is not None else None,
        }

    @api.post("/api/providers/{provider}/cookie")
    def update_provider_cookie(provider: str, req: ProviderCookieUpdateRequest) -> dict[str, Any]:
        """Update a provider's cookie at runtime, optionally persisting it and resetting the breaker.

        Raises:
            HTTPException: 404 if the provider does not support cookie hot-reload;
                400 if the cookie value is invalid; 500 if persisting the cookie file fails.
        """
        key = provider.strip().lower()
        store = _get_cookie_store(key)
        try:
            cookie_status = store.set_cookie(
                req.cookie,
                persist=req.persist,
                notify=req.reset_breaker,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"Failed to persist cookie: {exc}") from exc
        health = _c().router.health.get(key)
        return {
            "status": "updated",
            "cookie": cookie_status,
            "provider_health": health.to_dict() if health is not None else None,
        }

    @api.delete("/api/providers/{provider}/cookie")
    def clear_provider_cookie(
        provider: str,
        remove_file: bool = Query(default=True, description="Also delete the persisted cookie file"),
    ) -> dict[str, Any]:
        """Clear a provider's active cookie and optionally delete the persisted cookie file.

        Raises:
            HTTPException: 404 if the provider does not support cookie hot-reload;
                500 if deleting the persisted cookie file fails.
        """
        key = provider.strip().lower()
        store = _get_cookie_store(key)
        try:
            cookie_status = store.clear_cookie(remove_file=remove_file)
        except OSError as exc:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to clear cookie file: {exc}",
            ) from exc
        health = _c().router.health.get(key)
        return {
            "status": "cleared",
            "cookie": cookie_status,
            "provider_health": health.to_dict() if health is not None else None,
        }

    @api.get("/api/proxy/status")
    def proxy_status() -> dict[str, Any]:
        container = _c()
        status = container.proxy_pool.get_status()
        status["clash"] = (
            container.clash_manager.get_status()
            if container.clash_manager is not None
            else None
        )
        return status

    @api.post("/api/proxy/refresh")
    async def proxy_refresh(
        force_reload: bool = Query(
            default=False,
            description="Force pushing Mihomo YAML config before reloading subscription",
        ),
    ) -> dict[str, Any]:
        container = _c()
        if container.clash_manager is None:
            raise HTTPException(
                status_code=400,
                detail="Clash subscription mode is not enabled (set ASHARE_CLASH_SUB_URL)",
            )
        try:
            await container.clash_manager.refresh(force_reload=force_reload)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Clash refresh failed: {exc}") from exc
        status = container.proxy_pool.get_status()
        status["clash"] = container.clash_manager.get_status()
        return status

    @api.get("/api/stocks")
    def list_stocks(
        q: str | None = Query(default=None, description="Search by symbol, code, or name"),
        board: str | None = Query(
            default=None,
            description="Optional board filter: main (主板), star (科创板), chinext (创业板), bse (北交所)",
        ),
        pct_filter: str | None = Query(
            default=None,
            description="Optional change filter: up, flat, down, limit_up, limit_down, up5, down5, or distribution bucket (e.g. <-9%, 0~3%, >9%)",
        ),
        include_delisted: bool = Query(
            default=False,
            description="Include delisted stocks in results (defaults to false)",
        ),
        sort_by: str | None = Query(
            default=None,
            description="Optional sort field: symbol, pct_change",
        ),
        sort_dir: str = Query(
            default="asc",
            description="Sort direction: asc or desc",
        ),
        limit: int = Query(default=50, ge=1, le=2000),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        store = _c().duckdb_store
        try:
            total = store.count_stocks(
                q=q,
                board=board,
                pct_filter=pct_filter,
                include_delisted=include_delisted,
            )
            items = store.query_stocks(
                q=q,
                board=board,
                pct_filter=pct_filter,
                limit=limit,
                offset=offset,
                include_delisted=include_delisted,
                sort_by=sort_by,
                sort_dir=sort_dir,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "items": items,
            "count": len(items),
            "total": total,
            "offset": offset,
            "limit": limit,
            "board": board,
            "pct_filter": pct_filter,
            "has_more": offset + len(items) < total,
        }

    @api.get("/api/kline")
    def get_kline(
        symbol: str = Query(..., description="Stock symbol (600519.SH) or board code (BK0477)"),
        period: KlinePeriod = Query(default=KlinePeriod.DAILY),
        adjust: AdjustType = Query(default=AdjustType.QFQ),
        ma: str = Query(default="5,10,20,60", description="Comma-separated MA periods"),
        indicators: str | None = Query(
            default=None,
            description="Optional comma-separated technical indicators (macd,kdj,rsi,boll)",
        ),
        start: date | None = Query(default=None),
        end: date | None = Query(default=None),
        limit: int = Query(default=300, ge=1, le=5000),
    ) -> dict[str, Any]:
        try:
            norm_symbol = normalize_kline_symbol(symbol)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        try:
            ma_periods = [int(x.strip()) for x in ma.split(",") if x.strip()]
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="Invalid ma parameter") from exc

        try:
            indicator_names = parse_indicators_param(indicators)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        eff_adjust = AdjustType.NONE if (is_board_code(norm_symbol) or is_index_symbol(norm_symbol)) else adjust
        if indicator_names:
            bars = _c().duckdb_store.query_klines_with_ma(
                symbol=norm_symbol,
                period=period,
                adjust=eff_adjust,
                start_date=start,
                end_date=end,
                ma_periods=ma_periods,
                limit=limit,
            )
            stored_ind: dict[date, dict[str, float | None]] = {}
            if bars and hasattr(_c().duckdb_store, "query_indicators"):
                stored_ind = _c().duckdb_store.query_indicators(
                    symbol=norm_symbol,
                    period=period,
                    adjust=eff_adjust,
                    start_date=bars[0].trade_date,
                    end_date=bars[-1].trade_date,
                    limit=len(bars),
                )
            if bars and all(b.trade_date in stored_ind for b in bars):
                selected_cols = [
                    col for name in indicator_names for col in INDICATOR_COLUMNS[name]
                ]
                items = [
                    {
                        **b.model_dump(mode="json"),
                        **{col: stored_ind[b.trade_date].get(col) for col in selected_cols},
                    }
                    for b in bars
                ]
            else:
                fetch_limit = limit + INDICATOR_WARMUP_BARS
                raw_bars = _c().duckdb_store.query_klines_with_ma(
                    symbol=norm_symbol,
                    period=period,
                    adjust=eff_adjust,
                    start_date=None,
                    end_date=end,
                    ma_periods=ma_periods,
                    limit=fetch_limit,
                )
                ind_rows = compute_indicators(raw_bars, indicator_names)
                paired = [
                    (b, ind)
                    for b, ind in zip(raw_bars, ind_rows, strict=True)
                    if start is None or b.trade_date >= start
                ][-limit:]
                items = [{**b.model_dump(mode="json"), **ind} for b, ind in paired]
        else:
            bars = _c().duckdb_store.query_klines_with_ma(
                symbol=norm_symbol,
                period=period,
                adjust=eff_adjust,
                start_date=start,
                end_date=end,
                ma_periods=ma_periods,
                limit=limit,
            )
            items = [b.model_dump(mode="json") for b in bars]

        return {
            "symbol": norm_symbol,
            "period": period.value,
            "adjust": eff_adjust.value,
            "ma_periods": ma_periods,
            "indicators": indicator_names,
            "count": len(items),
            "items": items,
        }

    @api.get("/api/cyq")
    def get_cyq(
        symbol: str = Query(..., description="Stock symbol (600519.SH or 600519)"),
        adjust: AdjustType = Query(default=AdjustType.QFQ, description="Price adjustment type"),
        start: date | None = Query(default=None, description="Start date filter (YYYY-MM-DD)"),
        end: date | None = Query(default=None, description="End date filter (YYYY-MM-DD)"),
        limit: int = Query(default=60, ge=1, le=500, description="Max number of daily CYQ records"),
        window: int = Query(default=210, ge=30, le=1000, description="Lookback trading-day window"),
        bins: int = Query(default=150, ge=50, le=500, description="Number of price buckets"),
        decay: float = Query(default=1.0, ge=0.1, le=2.0, description="Historical chip decay factor"),
        include_distribution: bool = Query(
            default=True,
            description="Include latest trading day price-bucket distribution histogram",
        ),
        recompute: bool = Query(
            default=False,
            description="Force on-the-fly calculation instead of reading stored CYQ from DuckDB",
        ),
    ) -> dict[str, Any]:
        if is_board_code(symbol) or is_index_symbol(symbol):
            raise HTTPException(status_code=400, detail="CYQ calculation only supports individual stocks")
        try:
            norm_symbol = Symbol.from_any(symbol).standard
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if start is not None and end is not None and start > end:
            raise HTTPException(status_code=400, detail="start must be on or before end")

        use_stored = (
            not recompute
            and window == DEFAULT_CYQ_WINDOW
            and bins == DEFAULT_CYQ_BINS
            and decay == DEFAULT_CYQ_DECAY
        )
        source_mode = "computed"
        result = None
        if use_stored:
            stored_result = _c().duckdb_store.query_stock_cyq(
                symbol=norm_symbol,
                adjust=adjust,
                start_date=start,
                end_date=end,
                limit=limit,
                include_distribution=include_distribution,
            )
            if stored_result is not None and stored_result.items:
                current_bars = _c().duckdb_store.query_klines_with_ma(
                    symbol=norm_symbol,
                    period=KlinePeriod.DAILY,
                    adjust=adjust,
                    start_date=start,
                    end_date=end,
                    ma_periods=[],
                    limit=limit,
                )
                current_close_by_date = {
                    b.trade_date: round(b.close, 4) for b in current_bars
                }
                is_consistent = (
                    bool(current_bars)
                    and stored_result.items[-1].trade_date == current_bars[-1].trade_date
                    and all(
                        item.trade_date in current_close_by_date
                        and math.isclose(
                            item.close,
                            current_close_by_date[item.trade_date],
                            rel_tol=0.0,
                            abs_tol=1e-4,
                        )
                        for item in stored_result.items
                    )
                )
                if is_consistent:
                    result = stored_result
                    source_mode = "database"
                else:
                    logger.warning(
                        "stored_cyq_inconsistent fallback=computed operation=get_cyq "
                        f"symbol={norm_symbol} adjust={adjust.value}"
                    )

        if result is None:
            if start is not None:
                warmup_start: date | None = start - timedelta(days=int(window * 1.8) + 45)
                query_limit = 5000
            else:
                warmup_start = None
                query_limit = limit + window - 1

            bars = _c().duckdb_store.query_klines_with_ma(
                symbol=norm_symbol,
                period=KlinePeriod.DAILY,
                adjust=adjust,
                start_date=warmup_start,
                end_date=end,
                ma_periods=[],
                limit=query_limit,
            )
            result = calculate_cyq(
                bars,
                start_date=start,
                end_date=end,
                limit=limit,
                window=window,
                bins=bins,
                decay=decay,
                include_distribution=include_distribution,
            )
        return {
            "symbol": norm_symbol,
            "adjust": adjust.value,
            "source": source_mode,
            "window": window,
            "bins": bins,
            "decay": decay,
            "count": len(result.items),
            "data_quality": result.data_quality.model_dump(mode="json"),
            "items": [item.model_dump(mode="json") for item in result.items],
            "distribution_date": (
                result.distribution_date.isoformat() if result.distribution_date else None
            ),
            "distribution": [b.model_dump(mode="json") for b in result.distribution],
        }

    @api.get("/api/auction")
    async def get_auction(
        symbol: str = Query(..., description="Stock symbol (600519.SH or 000001)"),
        trade_date: date | None = Query(default=None, description="Optional date filter (YYYY-MM-DD)"),
        limit: int = Query(default=200, ge=1, le=2000),
        refresh: bool = Query(default=False, description="Fetch latest auction ticks from upstream (eltdx/eastmoney)"),
    ) -> dict[str, Any]:
        try:
            norm_symbol = normalize_kline_symbol(symbol)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if is_board_code(norm_symbol) or is_index_symbol(norm_symbol):
            raise HTTPException(status_code=400, detail="Auction ticks are only supported for stocks")

        if refresh:
            try:
                await _c().sync_service.sync_auction(symbols=[norm_symbol], trade_date=trade_date)
            except (ProviderError, TimeoutError, OSError, ValueError) as exc:
                # Expected upstream/storage failure of this request: log the context and
                # traceback, then map to 502. Unexpected errors keep propagating.
                logger.exception(
                    "sync_auction_failed symbol={} operation=sync_auction error={}",
                    norm_symbol,
                    exc,
                )
                raise HTTPException(status_code=502, detail=str(exc)) from exc

        ticks = _c().duckdb_store.query_auction(
            symbol=norm_symbol,
            trade_date=trade_date,
            limit=limit,
        )
        resolved_date = ticks[-1].trade_date.isoformat() if ticks else (
            trade_date.isoformat() if trade_date is not None else None
        )
        return {
            "symbol": norm_symbol,
            "trade_date": resolved_date,
            "count": len(ticks),
            "items": [t.model_dump(mode="json") for t in ticks],
        }

    @api.get("/api/intraday")
    async def get_intraday(
        symbol: str = Query(..., description="Stock symbol (600519.SH) or THS board code (ths_881155)"),
        trade_date: date | None = Query(default=None, description="Specific trading date (YYYY-MM-DD)"),
        start: date | None = Query(default=None, description="Start date filter (YYYY-MM-DD)"),
        end: date | None = Query(default=None, description="End date filter (YYYY-MM-DD)"),
        refresh: bool = Query(default=False, description="Fetch latest intraday from upstream and persist"),
        provider: str | None = Query(default=None),
        limit: int = Query(default=2000, ge=1, le=20000),
    ) -> dict[str, Any]:
        try:
            norm_symbol = normalize_kline_symbol(symbol)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if refresh:
            # `sync_intraday` only raises for an invalid board code or a failed Parquet write;
            # both are upstream/storage failures of this request, so they map to 502.
            try:
                result = await _c().sync_service.sync_intraday(
                    symbols=[norm_symbol],
                    preferred_provider=provider,
                )
            except (ProviderError, TimeoutError, OSError, ValueError) as exc:
                # The sync is a write against upstream and storage; log the context and the
                # traceback before turning it into a 502. Only the exception message is
                # logged: it never carries request headers, so the THS cookie cannot leak.
                logger.exception(
                    "sync_intraday_failed symbol={} provider={} operation=sync_intraday error={}",
                    norm_symbol,
                    provider or "auto",
                    exc,
                )
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            if result["status"] != "completed":
                raise HTTPException(
                    status_code=502,
                    detail={"job_id": result["job_id"], "status": result["status"]},
                )

        bars = await asyncio.to_thread(
            _c().duckdb_store.query_intraday,
            norm_symbol,
            trade_date=trade_date,
            start_date=start,
            end_date=end,
            limit=limit,
        )
        resolved_date = (
            trade_date.isoformat()
            if trade_date is not None
            else (bars[-1].trade_date.isoformat() if bars else None)
        )
        return {
            "symbol": norm_symbol,
            "trade_date": resolved_date,
            "count": len(bars),
            "items": [b.model_dump(mode="json") for b in bars],
        }

    @api.get("/api/quotes/realtime")
    async def get_realtime(
        symbols: str | None = Query(default=None, description="Comma-separated symbols"),
        refresh: bool = Query(default=False),
        provider: str | None = Query(default=None),
    ) -> dict[str, Any]:
        sym_list: list[str] = []
        if symbols:
            try:
                sym_list = [Symbol.from_any(s).standard for s in symbols.split(",") if s.strip()]
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        if refresh:
            if not sym_list:
                raise HTTPException(status_code=400, detail="symbols required when refresh=true")
            await _c().sync_service.sync_realtime(sym_list, preferred_provider=provider)

        items = await asyncio.to_thread(_c().duckdb_store.query_realtime_quotes, sym_list or None)
        return {"count": len(items), "items": items}

    @api.get("/api/boards")
    def get_boards(
        board_type: BoardType | None = Query(default=None, description="industry or concept"),
        q: str | None = Query(default=None, description="Search by board name or code"),
        sort_by: str | None = Query(
            default=None,
            description="Optional sort field: pct_change, board_code",
        ),
        sort_dir: str = Query(
            default="desc",
            description="Sort direction: asc or desc",
        ),
        limit: int = Query(default=200, ge=1, le=2000),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        store = _c().duckdb_store
        try:
            total = store.count_boards(board_type=board_type, q=q)
            boards = store.query_boards(
                board_type=board_type,
                q=q,
                limit=limit,
                offset=offset,
                sort_by=sort_by,
                sort_dir=sort_dir,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "count": len(boards),
            "total": total,
            "offset": offset,
            "limit": limit,
            "has_more": offset + len(boards) < total,
            "boards": boards,
        }

    @api.get("/api/boards/{board_code}/members")
    def get_board_members(
        board_code: str,
        limit: int = Query(default=500, ge=1, le=2000),
    ) -> dict[str, Any]:
        items = _c().duckdb_store.query_board_members(board_code=board_code, limit=limit)
        return {"board_code": board_code, "count": len(items), "items": items}

    @api.get("/api/stocks/{symbol}/boards")
    def get_stock_boards(symbol: str) -> dict[str, Any]:
        try:
            norm_symbol = Symbol.from_any(symbol).standard
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        items = _c().duckdb_store.query_stock_boards(symbol=norm_symbol)
        return {"symbol": norm_symbol, "count": len(items), "items": items}

    @api.get("/api/jobs")
    def list_jobs(limit: int = Query(default=30, ge=1, le=200)) -> dict[str, Any]:
        return {"items": _c().duckdb_store.query_jobs(limit=limit)}

    @api.get("/api/sync/failures")
    def list_sync_failures(
        job_type: str | None = Query(default=None),
        max_retries: int | None = Query(default=None, ge=1, le=100),
        limit: int = Query(default=200, ge=1, le=2000),
    ) -> dict[str, Any]:
        items = _c().duckdb_store.query_sync_failures(
            max_retries=max_retries,
            job_type=job_type,
            limit=limit,
        )
        return {"count": len(items), "items": items}

    @api.post("/api/sync/trigger")
    async def trigger_sync(req: SyncTriggerRequest, bg: BackgroundTasks) -> dict[str, Any]:
        svc = _c().sync_service

        async def _run() -> dict[str, Any]:
            if req.action == "stock_list":
                return await svc.sync_stock_list(preferred_provider=req.provider)
            if req.action == "kline":
                target_symbols = req.symbols
                if not target_symbols or target_symbols == ["ALL"]:
                    target_symbols = [
                        s["symbol"]
                        for s in _c().duckdb_store.query_stocks(limit=10000, include_latest=False)
                    ]
                elif all(is_index_symbol(s) for s in target_symbols):
                    return await svc.sync_market_indices_kline(
                        symbols=target_symbols,
                        periods=req.periods,
                        start_date=req.start_date,
                        end_date=req.end_date,
                        incremental=req.incremental,
                        preferred_provider=req.provider,
                    )
                requested_adjusts = [req.adjust] if req.adjust is not None else None
                if req.reverse_chronological:
                    return await svc.backfill_daily_reverse(
                        symbols=target_symbols,
                        adjusts=requested_adjusts,
                        preferred_provider=req.provider,
                    )
                return await svc.sync_klines(
                    symbols=target_symbols,
                    periods=req.periods,
                    adjusts=requested_adjusts,
                    start_date=req.start_date,
                    end_date=req.end_date,
                    incremental=req.incremental,
                    preferred_provider=req.provider,
                )
            if req.action == "board_kline":
                return await svc.sync_board_klines(
                    board_codes=req.board_codes,
                    board_type=req.board_type,
                    periods=req.periods,
                    start_date=req.start_date,
                    end_date=req.end_date,
                    incremental=req.incremental,
                    preferred_provider=req.provider,
                )
            if req.action == "intraday":
                # `symbols` has a non-empty default for the kline/realtime actions; pass None
                # unless the caller set it explicitly so include_stocks/include_boards apply.
                symbols_arg = req.symbols if "symbols" in req.model_fields_set else None
                return await svc.sync_intraday(
                    symbols=symbols_arg,
                    board_codes=req.board_codes,
                    include_stocks=req.include_stocks,
                    include_boards=req.include_boards,
                    board_type=req.board_type,
                    preferred_provider=req.provider,
                )
            if req.action == "auction":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                return await svc.sync_auction(
                    symbols=symbols_arg,
                    preferred_provider=req.provider,
                    trade_date=req.start_date,
                )
            if req.action == "realtime":
                res = await svc.sync_realtime(req.symbols, preferred_provider=req.provider)
                return {"job_id": res["job_id"], "count": res["count"]}
            if req.action == "board_members":
                return await svc.sync_board_members(
                    board_codes=req.board_codes,
                    board_type=req.board_type,
                    preferred_provider=req.provider,
                )
            if req.action == "retry_failed":
                return await svc.retry_failed_items(
                    max_attempts=max(1, _c().settings.retry_max_attempts),
                    preferred_provider=req.provider,
                )
            if req.action == "cyq":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                requested_adjusts = [req.adjust] if req.adjust is not None else None
                return await svc.sync_cyq(
                    symbols=symbols_arg,
                    adjusts=requested_adjusts,
                    start_date=req.start_date,
                    end_date=req.end_date,
                )
            if req.action == "indicators":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                requested_periods = req.periods if "periods" in req.model_fields_set else None
                requested_adjusts = [req.adjust] if req.adjust is not None else None
                return await svc.sync_indicators(
                    symbols=symbols_arg,
                    periods=requested_periods,
                    adjusts=requested_adjusts,
                )
            if req.action == "market_overview":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                periods_arg = req.periods if "periods" in req.model_fields_set else None
                return await svc.sync_market_overview(
                    symbols=symbols_arg,
                    periods=periods_arg,
                    include_intraday=True,
                    preferred_provider=req.provider,
                )
            if req.action == "index_kline":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                return await svc.sync_market_indices_kline(
                    symbols=symbols_arg,
                    periods=req.periods,
                    start_date=req.start_date,
                    end_date=req.end_date,
                    incremental=req.incremental,
                    preferred_provider=req.provider,
                )
            if req.action == "market_breadth":
                return await svc.sync_market_breadth(
                    mode="auto",
                    start_date=req.start_date,
                    end_date=req.end_date,
                )
            if req.action == "market_capital_flow":
                return await svc.sync_market_capital_flow(
                    start_date=req.start_date,
                    end_date=req.end_date,
                    preferred_provider=req.provider,
                )
            if req.action == "market_margin":
                return await svc.sync_market_margin(
                    start_date=req.start_date,
                    end_date=req.end_date,
                    preferred_provider=req.provider,
                )
            if req.action == "index_valuation":
                symbols_arg = (
                    req.symbols
                    if ("symbols" in req.model_fields_set and req.symbols and req.symbols != ["ALL"])
                    else None
                )
                return await svc.sync_index_valuation(
                    symbols=symbols_arg,
                    start_date=req.start_date,
                    end_date=req.end_date,
                    preferred_provider=req.provider,
                )
            if req.action == "shortline":
                return await svc.sync_shortline(preferred_provider=req.provider)
            return await svc.sync_boards(
                board_type=req.board_type,
                preferred_provider=req.provider,
            )

        if req.background:
            bg.add_task(_run)
            return {"status": "accepted", "action": req.action}

        try:
            return await _run()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    # ---------- Broad Market Indicators Endpoints ----------

    def _market_overview() -> MarketOverviewService:
        svc = _c().market_overview_service
        if svc is None:
            svc = MarketOverviewService(_c().duckdb_store)
            _c().market_overview_service = svc
        return svc

    @api.get("/api/market/overview")
    async def get_market_overview(
        range: str = Query(default="3m", pattern="^(1m|3m|6m|1y|3y|all)$"),
        valuation_window: str = Query(default="5y", pattern="^(3y|5y|10y|all)$"),
    ) -> dict[str, Any]:
        """Return the unified broad-market dashboard payload."""
        return await asyncio.to_thread(
            _market_overview().get_overview,
            range_key=range,
            valuation_window=valuation_window,
        )

    @api.get("/api/market/indices")
    async def list_market_indices(
        q: str | None = Query(default=None, description="Search by index code or name"),
        category: str | None = Query(default=None, description="Filter by category: core or broad"),
    ) -> dict[str, Any]:
        """Return the tracked market indices, optionally filtered by search text and category."""
        items = await asyncio.to_thread(
            _c().duckdb_store.query_market_indices,
            q=q,
            category=category,
        )
        return {"count": len(items), "items": items}

    @api.get("/api/market/breadth")
    async def get_market_breadth(
        start: date | None = Query(default=None),
        end: date | None = Query(default=None),
        limit: int = Query(default=120, ge=1, le=5000),
    ) -> dict[str, Any]:
        """Return stored daily market breadth records."""
        items = await asyncio.to_thread(
            _c().duckdb_store.query_market_breadth,
            start_date=start,
            end_date=end,
            limit=limit,
        )
        latest = items[-1].model_dump(mode="json") if items else None
        return {
            "count": len(items),
            "latest": latest,
            "items": [i.model_dump(mode="json") for i in items],
        }

    @api.get("/api/market/capital-flow")
    async def get_market_capital_flow(
        mode: str = Query(default="daily", pattern="^(daily|intraday)$"),
        start: date | None = Query(default=None),
        end: date | None = Query(default=None),
        limit: int = Query(default=120, ge=1, le=5000),
        provider: str | None = Query(default=None),
    ) -> dict[str, Any]:
        """Return broad-market main capital flow, either stored daily records or live intraday records.

        Raises:
            HTTPException: 502 when the live intraday source fails.
        """
        if mode == "intraday":
            try:
                intraday_items = await _c().router.execute(
                    "market_capital_flow",
                    lambda p: p.fetch_market_capital_flow_intraday(),
                    preferred_provider=provider,
                )
            except (ProviderError, httpx.HTTPError, TimeoutError, OSError, ValueError) as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
            latest_item = intraday_items[-1].model_dump(mode="json") if intraday_items else None
            return {
                "mode": "intraday",
                "count": len(intraday_items),
                "latest": latest_item,
                "items": [i.model_dump(mode="json") for i in intraday_items],
            }
        items = await asyncio.to_thread(
            _c().duckdb_store.query_market_capital_flow,
            start_date=start,
            end_date=end,
            limit=limit,
        )
        latest = items[-1].model_dump(mode="json") if items else None
        return {
            "mode": "daily",
            "count": len(items),
            "latest": latest,
            "items": [i.model_dump(mode="json") for i in items],
        }

    @api.get("/api/market/margin")
    async def get_market_margin(
        start: date | None = Query(default=None),
        end: date | None = Query(default=None),
        limit: int = Query(default=250, ge=1, le=5000),
    ) -> dict[str, Any]:
        """Return stored daily SH+SZ margin trading balance records."""
        items = await asyncio.to_thread(
            _c().duckdb_store.query_market_margin,
            start_date=start,
            end_date=end,
            limit=limit,
        )
        latest = (
            {**items[-1].model_dump(mode="json"), "is_t_plus_1": True}
            if items
            else None
        )
        return {
            "count": len(items),
            "latest": latest,
            "items": [i.model_dump(mode="json") for i in items],
        }

    def _shortline() -> ShortlineService:
        svc = _c().shortline_service
        if svc is None:
            svc = ShortlineService(_c().duckdb_store)
            _c().shortline_service = svc
        return svc

    @api.get("/api/shortline/overview")
    def get_shortline_overview(
        trade_date: date | None = Query(default=None, description="Optional trading date (defaults to latest)"),
    ) -> dict[str, Any]:
        """Return persisted ELTDX shortline sentiment stats, limit-up ladder, and theme strength."""
        return _shortline().get_overview(trade_date)

    @api.get("/api/market/valuation")
    async def get_market_valuation(
        symbol: str | None = Query(default=None, description="Optional index symbol, e.g. 000300.SH"),
        window: str = Query(default="5y", pattern="^(3y|5y|10y|all)$"),
    ) -> dict[str, Any]:
        """Return the valuation percentile summary for all indices, or the detail of one index.

        Raises:
            HTTPException: 400 when ``symbol`` is malformed or is not a market index symbol.
        """
        if symbol:
            try:
                norm_sym = Symbol.from_any(symbol).standard
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            if not is_index_symbol(norm_sym):
                raise HTTPException(status_code=400, detail=f"Not a market index symbol: {symbol}")
            return await asyncio.to_thread(
                _market_overview().get_valuation_detail,
                norm_sym,
                window=window,
            )
        items = await asyncio.to_thread(
            _market_overview().get_valuation_summary,
            window=window,
        )
        return {"window": window, "count": len(items), "items": items}

    # ---------- Personal Portfolio Endpoints ----------

    def _portfolio() -> PortfolioService:
        svc = _c().portfolio_service
        if svc is None:
            svc = PortfolioService(_c().duckdb_store)
            _c().portfolio_service = svc
        return svc

    @api.get("/api/portfolio/overview")
    async def get_portfolio_overview(
        curve_range: str = Query(default="ytd", pattern="^(1m|3m|ytd|1y)$"),
    ) -> dict[str, Any]:
        return await asyncio.to_thread(_portfolio().get_overview, curve_range)

    @api.get("/api/portfolio/trades")
    async def list_portfolio_trades(
        search: str | None = Query(default=None),
        trade_type: str | None = Query(default=None, pattern="^(all|buy|sell|cash_in|cash_out|dividend|other)$"),
        date_range: str | None = Query(default=None),
        strategy_tag: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            _portfolio().list_trades,
            search=search,
            trade_type=trade_type,
            date_range=date_range,
            strategy_tag=strategy_tag,
            limit=limit,
            offset=offset,
        )

    @api.post("/api/portfolio/trades")
    async def create_portfolio_trade(req: PortfolioTradeCreate) -> dict[str, Any]:
        return await asyncio.to_thread(_portfolio().create_trade, req)

    @api.put("/api/portfolio/trades/{trade_id}")
    async def update_portfolio_trade(trade_id: int, req: PortfolioTradeCreate) -> dict[str, Any]:
        updated = await asyncio.to_thread(_portfolio().update_trade, trade_id, req)
        if not updated:
            raise HTTPException(status_code=404, detail=f"Portfolio trade {trade_id} not found")
        return {"id": trade_id, "status": "updated"}

    @api.delete("/api/portfolio/trades/{trade_id}")
    async def delete_portfolio_trade(trade_id: int) -> dict[str, Any]:
        deleted = await asyncio.to_thread(_portfolio().delete_trade, trade_id)
        if not deleted:
            raise HTTPException(status_code=404, detail=f"Portfolio trade {trade_id} not found")
        return {"id": trade_id, "status": "deleted"}

    @api.get("/api/portfolio/trades/export")
    async def export_portfolio_trades_csv() -> PlainTextResponse:
        csv_body = await asyncio.to_thread(_portfolio().export_trades_csv)
        return PlainTextResponse(
            content="\ufeff" + csv_body,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="fluke_portfolio_trades.csv"'},
        )

    @api.post("/api/portfolio/trades/import")
    async def import_portfolio_trades_csv(req: PortfolioCsvImportRequest) -> dict[str, Any]:
        try:
            result = await asyncio.to_thread(_portfolio().import_trades_csv, req.csv_text)
        except Exception:
            # csv_text is deliberately not logged: it holds the user's full trade history.
            logger.exception("portfolio_trades_import_failed operation=portfolio_trades_import")
            raise
        logger.bind(operation="portfolio_trades_import").info(
            "portfolio_trades_imported imported={} failed={}",
            result["imported"],
            result["failed"],
        )
        return result

    return api


app = create_app()


def main() -> None:
    settings = get_settings()
    uvicorn.run(
        "ashare_crawler.api.app:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=False,
    )
