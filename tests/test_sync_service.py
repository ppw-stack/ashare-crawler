import asyncio
from datetime import UTC, date, datetime
from unittest.mock import AsyncMock, patch

import duckdb
import httpx
import pytest

from ashare_crawler.models.market import (
    AdjustType,
    BoardType,
    ConceptBoard,
    HeatRank,
    IntradayBar,
    KlineBar,
    KlinePeriod,
    RealtimeQuote,
)
from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
)
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.services.sync_service import SyncService
from ashare_crawler.storage.duckdb_store import DuckDBStore
from ashare_crawler.storage.parquet_store import ParquetStore


class _FakeRouter:
    def __init__(self, results):
        self.results = results
        self.calls: list[tuple[str, str | None, bool]] = []

    async def execute(self, capability, fn, preferred_provider=None, load_balance=False):
        self.calls.append((capability, preferred_provider, load_balance))
        result = self.results[capability]
        if isinstance(result, Exception):
            raise result
        return result


class _FakeStore:
    def __init__(self, stocks=None):
        self.stocks = stocks or []
        self.heat_ranks = []

    def create_job(self, job_id, job_type, total_items):
        self.job = (job_id, job_type, total_items)

    def update_job(self, job_id, **kwargs):
        self.job_update = kwargs

    def upsert_boards(self, boards):
        return len(boards)

    def query_stocks(self, limit=50):
        return self.stocks[:limit]

    def replace_heat_ranks(self, ranks):
        self.heat_ranks = ranks
        return len(ranks)


@pytest.mark.asyncio
async def test_sync_heat_rank_enriches_missing_name_and_pct_change():
    rank = HeatRank(
        rank=1,
        symbol="000158.SZ",
        name="",
        score=2.0,
        pct_change=None,
        source="eastmoney",
    )
    quote = RealtimeQuote(
        symbol="000158.SZ",
        name="实时名称",
        price=10.0,
        pct_change=3.5,
        quote_time=datetime.now(UTC),
        source="sina",
    )
    store = _FakeStore(stocks=[{"symbol": "000158.SZ", "name": "本地名称"}])
    router = _FakeRouter(
        {
            "boards": [],
            "heat_rank": [rank],
            "realtime": [quote],
        }
    )
    service = SyncService(router=router, parquet_store=None, duckdb_store=store)

    result = await service.sync_boards_and_heat()

    assert result["heat_ranks"] == 1
    assert store.heat_ranks[0].name == "实时名称"
    assert store.heat_ranks[0].pct_change == 3.5
    assert router.calls == [
        ("boards", None, True),
        ("heat_rank", None, True),
        ("realtime", None, True),
    ]


@pytest.mark.asyncio
async def test_sync_heat_rank_keeps_original_when_enrichment_fails():
    rank = HeatRank(
        rank=1,
        symbol="000158.SZ",
        name="",
        score=2.0,
        pct_change=None,
        source="eastmoney",
    )
    store = _FakeStore(stocks=[{"symbol": "000158.SZ", "name": "本地名称"}])
    router = _FakeRouter(
        {
            "boards": [],
            "heat_rank": [rank],
            "realtime": RuntimeError("realtime unavailable"),
        }
    )
    service = SyncService(router=router, parquet_store=None, duckdb_store=store)

    result = await service.sync_boards_and_heat()

    assert result["heat_ranks"] == 1
    assert store.heat_ranks[0].name == "本地名称"
    assert store.heat_ranks[0].pct_change is None


@pytest.mark.asyncio
async def test_sync_heat_rank_respects_preferred_provider():
    rank = HeatRank(
        rank=1,
        symbol="000158.SZ",
        name="",
        score=2.0,
        pct_change=None,
        source="eastmoney",
    )
    quote = RealtimeQuote(
        symbol="000158.SZ",
        name="实时名称",
        price=10.0,
        pct_change=3.5,
        quote_time=datetime.now(UTC),
        source="eastmoney",
    )
    store = _FakeStore()
    router = _FakeRouter(
        {
            "boards": [],
            "heat_rank": [rank],
            "realtime": [quote],
        }
    )
    service = SyncService(router=router, parquet_store=None, duckdb_store=store)

    await service.sync_boards_and_heat(preferred_provider="eastmoney")

    assert router.calls == [
        ("boards", "eastmoney", False),
        ("heat_rank", "eastmoney", False),
        ("realtime", "eastmoney", False),
    ]


class _CountingKlineProvider(BaseProvider):
    name = "tencent"
    capabilities = ProviderCapabilities(kline=True)

    def __init__(self, client: httpx.AsyncClient) -> None:
        super().__init__(client=client, rate_per_sec=100.0)
        self.calls: list[tuple[str, KlinePeriod, AdjustType]] = []

    async def fetch_kline(self, symbol, period, start_date, end_date, adjust=AdjustType.QFQ):
        self.calls.append((symbol, period, adjust))
        return [
            KlineBar(
                symbol=symbol,
                period=period,
                adjust=adjust,
                trade_date=end_date,
                open=10.0,
                high=11.0,
                low=9.5,
                close=10.5,
                source=self.name,
            )
        ]


@pytest.mark.asyncio
async def test_sync_klines_pipeline_skips_up_to_date_and_respects_default_adjusts(tmp_path):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    target_end = date(2026, 12, 17)

    try:
        # Pre-seed 600519.SH qfq checkpoint as already up-to-date
        db_store.update_checkpoint("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, target_end)

        async with httpx.AsyncClient() as client:
            provider = _CountingKlineProvider(client=client)
            router = FailoverRouter(providers={"tencent": provider})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=4,
                default_adjusts=[AdjustType.QFQ],
            )

            res = await service.sync_klines(
                symbols=["600519.SH", "000001.SZ"],
                periods=[KlinePeriod.DAILY],
                end_date=target_end,
                incremental=True,
            )

        assert res["status"] == "completed"
        assert res["completed"] == 2
        assert res["skipped"] == 1
        assert res["failed"] == 0
        assert res["bars_written"] == 1
        # Only 000001.SZ (qfq) should have been fetched over the network
        assert provider.calls == [("000001.SZ", KlinePeriod.DAILY, AdjustType.QFQ)]
        assert db_store.get_checkpoint("000001.SZ", KlinePeriod.DAILY, AdjustType.QFQ) == target_end
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_klines_propagates_flusher_error_without_hanging(tmp_path, monkeypatch):
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)

    def failing_update_job(*args, **kwargs):
        raise RuntimeError("update_job failed")

    try:
        monkeypatch.setattr(db_store, "update_job", failing_update_job)
        async with httpx.AsyncClient() as client:
            provider = _CountingKlineProvider(client=client)
            router = FailoverRouter(providers={"tencent": provider})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=4,
                default_adjusts=[AdjustType.QFQ],
            )
            symbols = [f"{600000 + i:06d}.SH" for i in range(400)]

            with pytest.raises(RuntimeError, match="update_job failed"):
                await asyncio.wait_for(
                    service.sync_klines(
                        symbols=symbols,
                        periods=[KlinePeriod.DAILY],
                        end_date=date(2026, 12, 17),
                        incremental=False,
                    ),
                    timeout=5.0,
                )
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_intraday_all_stocks_and_ths_boards(tmp_path):
    from ashare_crawler.models.market import BoardType, ConceptBoard, IntradayBar, StockInfo

    class _FakeIntradayProvider(BaseProvider):
        name = "ths"
        capabilities = ProviderCapabilities(intraday=True)

        def __init__(self, client: httpx.AsyncClient) -> None:
            super().__init__(client=client, rate_per_sec=100.0)
            self.calls: list[str] = []

        async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
            self.calls.append(symbol)
            return [
                IntradayBar(
                    symbol=symbol,
                    trade_date=date(2026, 12, 21),
                    trade_time="09:30",
                    price=100.0,
                    avg_price=100.0,
                    prev_close=99.0,
                    volume=1000.0,
                    amount=100000.0,
                    pct_change=1.01,
                    source="ths",
                )
            ]

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_stocks(
            [
                StockInfo(
                    symbol="600519.SH",
                    code="600519",
                    name="贵州茅台",
                    market="SH",
                    source="eastmoney",
                )
            ]
        )
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="ths_881155",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="ths",
                ),
                ConceptBoard(
                    board_code="BK0475",
                    board_name="银行(东财)",
                    board_type=BoardType.INDUSTRY,
                    source="eastmoney",
                ),
            ]
        )
        async with httpx.AsyncClient() as client:
            provider = _FakeIntradayProvider(client=client)
            router = FailoverRouter(providers={"ths": provider})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=4,
            )
            res = await service.sync_intraday()

        assert res["status"] == "completed"
        assert res["targets_processed"] == 2
        assert res["bars_written"] == 2
        assert set(provider.calls) == {"600519.SH", "ths_881155"}
        assert len(db_store.query_intraday("600519.SH")) == 1
        assert len(db_store.query_intraday("ths_881155")) == 1
    finally:
        db_store.close()


def _bar(symbol: str) -> IntradayBar:
    return IntradayBar(
        symbol=symbol,
        trade_date=date(2026, 12, 21),
        trade_time="09:30",
        price=100.0,
        source="ths",
    )


def _intraday_service(tmp_path, fetch):
    class _Provider(BaseProvider):
        name = "ths"
        capabilities = ProviderCapabilities(intraday=True)

        def __init__(self, client: httpx.AsyncClient) -> None:
            super().__init__(client=client, rate_per_sec=1000.0)

        async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
            return await fetch(symbol)

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    client = httpx.AsyncClient()
    router = FailoverRouter(providers={"ths": _Provider(client=client)})
    service = SyncService(router=router, parquet_store=pq_store, duckdb_store=db_store)
    return pq_store, db_store, service, client


async def _aclose(service) -> None:
    """Release the HTTP client behind the service's providers."""
    for provider in service.router.providers.values():
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_intraday_flush_keeps_bars_when_write_fails(tmp_path):
    writes = []

    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)
    original = pq_store.save_intraday

    def flaky_save(bars):
        writes.append(len(bars))
        if len(writes) == 1:
            raise OSError("disk full")
        return original(bars)

    pq_store.save_intraday = flaky_save
    try:
        res = await service.sync_intraday(symbols=["600519.SH"], flush_batch_size=1)

        # The failed write did not drop the bar: it is retried by the final flush.
        assert res["status"] == "completed"
        assert res["bars_written"] == 1
        assert len(db_store.query_intraday("600519.SH")) == 1
        assert db_store.query_jobs()[0]["status"] == "completed"
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_marks_job_finished_when_final_flush_fails(tmp_path):
    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)

    def failing_save(bars):
        raise OSError("disk full")

    pq_store.save_intraday = failing_save
    try:
        with patch("ashare_crawler.services.sync_service.logger") as svc_logger:
            with pytest.raises(OSError):
                await service.sync_intraday(symbols=["600519.SH"])

        job = db_store.query_jobs()[0]
        assert job["status"] == "failed"
        assert job["finished_at"] is not None
        assert "storage error" in job["message"]

        # The failed write is logged with its context and traceback before the error propagates.
        svc_logger.exception.assert_called_once()
        log_args, _ = svc_logger.exception.call_args
        assert log_args[0] == (
            "sync_intraday_flush_failed operation=sync_intraday job_id={} "
            "final=True targets={} bars={} error={}"
        )
        assert log_args[1:] == (job["job_id"], 1, 1, svc_logger.exception.call_args[0][4])
        assert "disk full" in str(log_args[4])
        svc_logger.warning.assert_not_called()
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_logs_intermediate_flush_failure(tmp_path):
    writes = []

    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)
    original = pq_store.save_intraday

    def flaky_save(bars):
        writes.append(len(bars))
        if len(writes) == 1:
            raise OSError("disk full")
        return original(bars)

    pq_store.save_intraday = flaky_save
    try:
        with patch("ashare_crawler.services.sync_service.logger") as svc_logger:
            res = await service.sync_intraday(symbols=["600519.SH"], flush_batch_size=1)

        assert res["status"] == "completed"
        svc_logger.exception.assert_not_called()
        svc_logger.warning.assert_called_once()
        log_args, _ = svc_logger.warning.call_args
        assert log_args[0] == (
            "sync_intraday_flush_failed operation=sync_intraday job_id={} "
            "final=False targets={} bars={} error={}"
        )
        assert log_args[1] == res["job_id"]
        assert log_args[2:] == (1, 1, svc_logger.warning.call_args[0][4])
        assert "disk full" in str(log_args[4])
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_does_not_drop_bars_appended_during_flush(tmp_path):
    """Bars buffered while a flush is writing must survive that flush's buffer trim."""

    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)
    original = pq_store.save_intraday
    first_write_started = asyncio.Event()

    def slow_first_save(bars):
        first_write_started.set()
        return original(bars)

    pq_store.save_intraday = slow_first_save
    try:
        # One symbol per flush, so the first flush starts while 600519 is still pending.
        run = asyncio.create_task(
            service.sync_intraday(symbols=["000001.SZ", "600519.SH"], flush_batch_size=1)
        )
        await asyncio.wait_for(first_write_started.wait(), timeout=5)
        res = await asyncio.wait_for(run, timeout=5)

        assert res["bars_written"] == 2
        assert len(db_store.query_intraday("000001.SZ")) == 1
        assert len(db_store.query_intraday("600519.SH")) == 1
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_stops_flushing_after_storage_error(tmp_path):
    """A failed intermediate write must not be retried once per remaining symbol."""
    writes = []

    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)

    def failing_save(bars):
        writes.append(len(bars))
        raise OSError("disk full")

    pq_store.save_intraday = failing_save
    try:
        with pytest.raises(OSError):
            await service.sync_intraday(symbols=[f"{i:06d}.SH" for i in range(50)], flush_batch_size=1)

        # The first flush, then only the single retry by the final flush.
        assert len(writes) == 2
        job = db_store.query_jobs()[0]
        assert job["status"] == "failed"
        assert "storage error" in job["message"]
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_stops_early_when_provider_is_cooling_down(tmp_path):
    calls: list[str] = []

    async def fetch(symbol: str) -> list[IntradayBar]:
        calls.append(symbol)
        raise AuthRequiredError("THS blocked intraday request (403)")

    _, db_store, service, _ = _intraday_service(tmp_path, fetch)
    try:
        res = await service.sync_intraday(symbols=[f"{i:06d}.SH" for i in range(50)])

        # Once the breaker trips the remaining targets are skipped instead of retried,
        # and reported as `skipped` rather than as failed requests.
        assert len(calls) < 50
        assert res["failed"] == len(calls)
        assert res["skipped"] == 50 - len(calls)
        assert res["status"] == "failed"
        job = db_store.query_jobs()[0]
        assert "aborted early" in job["message"]
        assert "skipped=" in job["message"]
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_waits_out_transient_cooldown_and_resumes(tmp_path):
    calls: list[str] = []

    async def fetch(symbol: str) -> list[IntradayBar]:
        calls.append(symbol)
        # First 3 requests fail with transient 502 to trip the circuit breaker;
        # after the brief cooldown expires, subsequent requests succeed.
        if len(calls) <= 3:
            raise ProviderError("THS request failed (502)")
        return [_bar(symbol)]

    _, db_store, service, _ = _intraday_service(tmp_path, fetch)
    service.router.cooldown_seconds = 0.05
    service.router.max_cooldown_seconds = 0.05
    service.max_concurrency = 1
    try:
        res = await service.sync_intraday(symbols=[f"{i:06d}.SH" for i in range(6)])
        assert res["failed"] == 3
        assert res["completed"] == 3
        assert res["skipped"] == 0
        assert res["status"] == "partial"
        assert len(calls) == 6
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_intraday_propagates_unexpected_storage_errors(tmp_path):
    async def fetch(symbol: str) -> list[IntradayBar]:
        return [_bar(symbol)]

    pq_store, db_store, service, _ = _intraday_service(tmp_path, fetch)

    def broken_save(bars):
        raise TypeError("programming error in storage")

    pq_store.save_intraday = broken_save
    try:
        # Unexpected (non-I/O) errors are not swallowed as a plain "failed" item.
        with pytest.raises(TypeError):
            await service.sync_intraday(symbols=["600519.SH"])
        assert db_store.query_jobs()[0]["status"] == "running"
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_sync_board_members_uses_ths_only_by_default(tmp_path):
    """Board member sync selects THS boards by default; explicit providers still work."""
    from ashare_crawler.models.market import BoardMember, BoardType, ConceptBoard

    class _FakeMemberProvider(BaseProvider):
        capabilities = ProviderCapabilities(board_members=True)

        def __init__(self, name: str, client: httpx.AsyncClient) -> None:
            self.name = name
            super().__init__(client=client, rate_per_sec=1000.0)
            self.calls: list[str] = []

        async def fetch_board_members(self, board_code: str, board_type: BoardType) -> list[BoardMember]:
            self.calls.append(board_code)
            return [
                BoardMember(
                    board_code=board_code,
                    board_type=board_type,
                    symbol="600519.SH",
                    stock_name="贵州茅台",
                    source=self.name,
                )
            ]

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="ths_881155",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="ths",
                ),
                ConceptBoard(
                    board_code="BK0475",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="eastmoney",
                ),
                ConceptBoard(
                    board_code="sina_new_jrhy",
                    board_name="金融行业",
                    board_type=BoardType.INDUSTRY,
                    source="sina",
                ),
            ]
        )
        async with httpx.AsyncClient() as client:
            p_ths = _FakeMemberProvider("ths", client=client)
            p_sina = _FakeMemberProvider("sina", client=client)
            p_em = _FakeMemberProvider("eastmoney", client=client)
            router = FailoverRouter(providers={"ths": p_ths, "sina": p_sina, "eastmoney": p_em})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=4,
            )

            # Default selects ths_* boards only
            res = await service.sync_board_members()
            assert res["status"] == "completed"
            assert p_ths.calls == ["ths_881155"]
            assert p_sina.calls == []
            assert p_em.calls == []

            # Explicit preferred_provider="eastmoney" still selects BK* boards
            res_em = await service.sync_board_members(preferred_provider="eastmoney")
            assert res_em["status"] == "completed"
            assert p_em.calls == ["BK0475"]

            # Explicit preferred_provider="sina" still selects sina_* boards
            res_sina = await service.sync_board_members(preferred_provider="sina")
            assert res_sina["status"] == "completed"
            assert p_sina.calls == ["sina_new_jrhy"]
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_retry_failed_items_records_clears_and_caps_retries(tmp_path):
    """Failed intraday targets are recorded, retried until cleared or max_attempts is reached."""
    attempts: dict[str, int] = {}

    async def fetch(symbol: str) -> list[IntradayBar]:
        attempts[symbol] = attempts.get(symbol, 0) + 1
        # 600519.SH succeeds on its second call (first retry); 000001.SZ always fails.
        if symbol == "600519.SH" and attempts[symbol] >= 2:
            return [_bar(symbol)]
        raise ProviderError("THS request failed (502)")

    _, db_store, service, _ = _intraday_service(tmp_path, fetch)
    service.router.failure_threshold = 100
    try:
        first = await service.sync_intraday(symbols=["600519.SH", "000001.SZ"])
        assert first["failed"] == 2
        failures = db_store.query_sync_failures()
        assert {(f["job_type"], f["target_key"], f["retry_count"]) for f in failures} == {
            ("intraday", "600519.SH", 0),
            ("intraday", "000001.SZ", 0),
        }

        # Retry #1: 600519.SH recovers and is cleared; 000001.SZ fails and increments retry_count -> 1.
        r1 = await service.retry_failed_items(max_attempts=2)
        assert r1["status"] == "partial"
        assert r1["completed"] == 1
        assert r1["failed"] == 1
        failures_after_1 = db_store.query_sync_failures()
        assert [(f["target_key"], f["retry_count"]) for f in failures_after_1] == [("000001.SZ", 1)]

        # Retry #2: 000001.SZ fails again -> retry_count == 2 (hits max_attempts cap).
        r2 = await service.retry_failed_items(max_attempts=2)
        assert r2["status"] == "failed"
        assert r2["failed"] == 1
        failures_after_2 = db_store.query_sync_failures()
        assert [(f["target_key"], f["retry_count"]) for f in failures_after_2] == [("000001.SZ", 2)]

        # Retry #3: nothing eligible under max_attempts=2, so no requests are made.
        r3 = await service.retry_failed_items(max_attempts=2)
        assert r3["total_items"] == 0
        assert attempts["000001.SZ"] == 3
    finally:
        db_store.close()
        await _aclose(service)


class _FakeBoardKlineProvider(BaseProvider):
    """THS stand-in whose `boards` fetch can be made to fail.

    When ``boards_fail`` is set, the inline `sync_boards_and_heat` refresh cannot
    produce any `ths_*` board, which is the state that used to be reported as a
    successful board K-line run.
    """

    capabilities = ProviderCapabilities(boards=True, board_kline=True)

    def __init__(self, client: httpx.AsyncClient, *, boards_fail: bool) -> None:
        self.name = "ths"
        self.boards_fail = boards_fail
        self.kline_calls: list[str] = []
        super().__init__(client=client, rate_per_sec=1000.0)

    async def fetch_boards(self, board_type=None):
        if self.boards_fail:
            raise ProviderError("THS 403 auth required")
        return [
            ConceptBoard(
                board_code="ths_881155",
                board_name="银行",
                board_type=BoardType.INDUSTRY,
                source="ths",
            )
        ]

    async def fetch_board_kline(self, board_code, period, start_date, end_date):
        self.kline_calls.append(board_code)
        return [
            KlineBar(
                symbol=board_code,
                period=period,
                adjust=AdjustType.NONE,
                trade_date=end_date,
                open=1.0,
                high=1.0,
                low=1.0,
                close=1.0,
                source="ths",
            )
        ]


@pytest.mark.asyncio
async def test_sync_board_klines_fails_when_no_ths_boards_can_be_loaded(tmp_path):
    """An empty target set is reported as failed, not as a successful empty run."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        async with httpx.AsyncClient() as client:
            # THS is down, so the inline board refresh yields no `ths_*` boards.
            provider = _FakeBoardKlineProvider(client, boards_fail=True)
            service = SyncService(
                router=FailoverRouter(providers={"ths": provider}),
                parquet_store=pq_store,
                duckdb_store=db_store,
            )

            res = await service.sync_board_klines()

            assert res["status"] == "failed"
            assert res["boards_processed"] == 0
            assert res["bars_written"] == 0
            assert "No supported boards (ths_*) found for board kline sync" in res["message"]
            assert provider.kline_calls == []
            job = db_store.query_jobs()[0]
            assert job["job_type"] == "board_kline"
            assert job["status"] == "failed"
            assert job["finished_at"] is not None

            # A healthy THS still completes as before.
            healthy = _FakeBoardKlineProvider(client, boards_fail=False)
            service.router = FailoverRouter(providers={"ths": healthy})
            res_ok = await service.sync_board_klines()

            assert res_ok["status"] == "completed"
            assert res_ok["boards_processed"] == 1
            assert healthy.kline_calls == ["ths_881155"]
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_retry_failed_items_clamps_non_positive_max_attempts(tmp_path):
    """A caller passing max_attempts <= 0 must not silently treat every failure as capped."""

    async def fetch(symbol: str) -> list[IntradayBar]:
        raise ProviderError("THS request failed (502)")

    _, db_store, service, _ = _intraday_service(tmp_path, fetch)
    service.router.failure_threshold = 100
    try:
        db_store.record_sync_failure("intraday", "600519.SH", "502")
        res = await service.retry_failed_items(max_attempts=0)

        assert res["status"] == "failed"
        assert res["total_items"] == 1
        assert res["failed"] == 1
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [OSError("disk full"), ProviderError("All providers failed"), duckdb.Error("lock")]
)
async def test_retry_failed_items_continues_when_sub_sync_fails(tmp_path, error):
    """An expected sub-sync failure is logged with its group and counted as failed; later groups still run."""
    _, db_store, service, _ = _intraday_service(tmp_path, lambda _s: None)
    try:
        db_store.record_sync_failure("board_members", "ths_881155", "502")
        db_store.record_sync_failure("intraday", "600519.SH", "502")
        db_store.record_sync_failure("unknown_job", "600519.SH", "502")

        members = AsyncMock(side_effect=error)
        intraday = AsyncMock(return_value={"job_id": "sub-intraday", "completed": 1, "failed": 0})
        service.sync_board_members = members  # type: ignore[method-assign]
        service.sync_intraday = intraday  # type: ignore[method-assign]

        with patch("ashare_crawler.services.sync_service.logger") as svc_logger:
            res = await service.retry_failed_items(max_attempts=3)

        assert res["status"] == "partial"
        assert res["failed"] == 1
        assert res["sub_jobs"] == {"board_members": None, "intraday": "sub-intraday"}
        members.assert_awaited_once()
        intraday.assert_awaited_once()
        svc_logger.exception.assert_called_once()
        log_args, _ = svc_logger.exception.call_args
        assert "board_members" in log_args
        skipped = [c.args for c in svc_logger.warning.call_args_list]
        assert any("unsupported job_type" in args[0] and "unknown_job" in args for args in skipped)
    finally:
        db_store.close()
        await _aclose(service)


@pytest.mark.asyncio
async def test_retry_failed_items_propagates_unexpected_sub_sync_errors(tmp_path):
    """A programming error in a sub-sync is not hidden behind a "failed" group count."""
    _, db_store, service, _ = _intraday_service(tmp_path, lambda _s: None)
    try:
        db_store.record_sync_failure("board_members", "ths_881155", "502")
        db_store.record_sync_failure("intraday", "600519.SH", "502")

        members = AsyncMock(side_effect=TypeError("programming error in storage"))
        intraday = AsyncMock(return_value={"job_id": "sub-intraday", "completed": 1, "failed": 0})
        service.sync_board_members = members  # type: ignore[method-assign]
        service.sync_intraday = intraday  # type: ignore[method-assign]

        with pytest.raises(TypeError, match="programming error in storage"):
            await service.retry_failed_items(max_attempts=3)

        members.assert_awaited_once()
        intraday.assert_not_awaited()
    finally:
        db_store.close()
        await _aclose(service)
