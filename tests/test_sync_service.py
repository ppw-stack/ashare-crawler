import asyncio
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import duckdb
import httpx
import pytest
from loguru import logger

from ashare_crawler.models.market import (
    AdjustType,
    BoardMember,
    BoardType,
    ConceptBoard,
    IntradayBar,
    KlineBar,
    KlinePeriod,
)
from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    UnsupportedProviderError,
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
            router = FailoverRouter(providers={"eastmoney": provider})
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
            router = FailoverRouter(providers={"eastmoney": provider})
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
            ]
        )
        async with httpx.AsyncClient() as client:
            p_ths = _FakeMemberProvider("ths", client=client)
            p_em = _FakeMemberProvider("eastmoney", client=client)
            router = FailoverRouter(providers={"ths": p_ths, "eastmoney": p_em})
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
            assert p_em.calls == []

            # Explicit preferred_provider="eastmoney" still selects BK* boards
            res_em = await service.sync_board_members(preferred_provider="eastmoney")
            assert res_em["status"] == "completed"
            assert p_em.calls == ["BK0475"]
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

    When ``boards_fail`` is set, the inline `sync_boards` refresh cannot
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
async def test_sync_board_klines_skips_up_to_date_incremental(tmp_path):
    """Incremental board K-line sync skips boards already checkpointed through end_date."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        async with httpx.AsyncClient() as client:
            provider = _FakeBoardKlineProvider(client, boards_fail=False)
            service = SyncService(
                router=FailoverRouter(providers={"ths": provider}),
                parquet_store=pq_store,
                duckdb_store=db_store,
            )
            target_day = date(2025, 1, 2)
            # First run populates boards and writes checkpoint=2025-01-02.
            first = await service.sync_board_klines(end_date=target_day, incremental=True)
            assert first["status"] == "completed"
            assert first["skipped"] == 0
            assert provider.kline_calls == ["ths_881155"]

            # Second incremental run for the same closed end_date skips the network request.
            provider.kline_calls.clear()
            db_store.record_sync_failure("board_kline", "ths_881155", "boom", period="1d")
            messages: list[str] = []
            sink_id = logger.add(messages.append, format="{message}")
            try:
                second = await service.sync_board_klines(end_date=target_day, incremental=True)
            finally:
                logger.remove(sink_id)
            assert second["status"] == "completed"
            assert second["completed"] == 1
            assert second["skipped"] == 1
            assert second["bars_written"] == 0
            assert provider.kline_calls == []
            # Clearing the stale failure record is auditable through a structured log record.
            assert db_store.query_sync_failures() == []
            assert [m.rstrip("\n") for m in messages] == [
                "board_kline_skipped_up_to_date board_code=ths_881155 period=1d end_date=2025-01-02"
            ]

            # Non-incremental run still forces a fresh fetch.
            forced = await service.sync_board_klines(end_date=target_day, incremental=False)
            assert forced["status"] == "completed"
            assert forced["skipped"] == 0
            assert provider.kline_calls == ["ths_881155"]
    finally:
        db_store.close()


class _FakeBoardSyncProvider(BaseProvider):
    """Minimal provider for board list/member/kline provider-selection tests."""

    capabilities = ProviderCapabilities(boards=True, board_members=True, board_kline=True)

    def __init__(
        self,
        name: str,
        client: httpx.AsyncClient,
        *,
        boards: list[ConceptBoard] | None = None,
        boards_error: bool = False,
    ) -> None:
        self.name = name
        self._boards = boards or []
        self._boards_error = boards_error
        self.member_calls: list[str] = []
        self.kline_calls: list[str] = []
        super().__init__(client=client, rate_per_sec=1000.0)

    async def fetch_boards(self, board_type=None):
        if self._boards_error:
            raise ProviderError(f"{self.name} boards failed")
        return self._boards

    def _ensure_owned(self, board_code: str) -> None:
        prefix = "tdx_" if self.name == "eltdx" else "ths_"
        if not board_code.lower().startswith(prefix):
            raise UnsupportedProviderError(f"{self.name} does not support {board_code}")

    async def fetch_board_members(self, board_code, board_type):
        self._ensure_owned(board_code)
        self.member_calls.append(board_code)
        return [
            BoardMember(
                board_code=board_code,
                board_type=board_type,
                symbol="600519.SH",
                stock_name="贵州茅台",
                source=self.name,
            )
        ]

    async def fetch_board_kline(self, board_code, period, start_date, end_date):
        self._ensure_owned(board_code)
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
                source=self.name,
            )
        ]


@pytest.mark.asyncio
async def test_sync_board_members_uses_ths_boards_when_eltdx_falls_back(tmp_path):
    """If eltdx board sync falls back to ths, member sync must use the stored ths_* boards."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        # A pre-existing BK board keeps the initial board list non-empty while leaving no
        # tdx_*/ths_* targets, forcing the eltdx refresh path.
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="BK0475",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="eastmoney",
                )
            ]
        )
        async with httpx.AsyncClient() as client:
            p_eltdx = _FakeBoardSyncProvider("eltdx", client, boards_error=True)
            p_ths = _FakeBoardSyncProvider(
                "ths",
                client,
                boards=[
                    ConceptBoard(
                        board_code="ths_881155",
                        board_name="银行",
                        board_type=BoardType.INDUSTRY,
                        source="ths",
                    )
                ],
            )
            router = FailoverRouter(providers={"eltdx": p_eltdx, "ths": p_ths})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )

            res = await service.sync_board_members()

            assert res["status"] == "completed"
            assert p_ths.member_calls == ["ths_881155"]
            assert p_eltdx.member_calls == []
            assert res["members_written"] == 1
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_board_klines_defaults_to_tdx_boards_when_eltdx_available(tmp_path):
    """Default board K-line sync prefers stored tdx_* boards instead of ignoring them."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="tdx_880515",
                    board_name="通达信88",
                    board_type=BoardType.CONCEPT,
                    source="eltdx",
                ),
                ConceptBoard(
                    board_code="ths_881155",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="ths",
                ),
            ]
        )
        async with httpx.AsyncClient() as client:
            p_eltdx = _FakeBoardSyncProvider("eltdx", client)
            p_ths = _FakeBoardSyncProvider("ths", client)
            router = FailoverRouter(providers={"eltdx": p_eltdx, "ths": p_ths})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )

            res = await service.sync_board_klines(
                end_date=date(2026, 12, 25),
                incremental=False,
            )

            assert res["status"] == "completed"
            assert p_eltdx.kline_calls == ["tdx_880515"]
            assert p_ths.kline_calls == []
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_board_klines_uses_ths_boards_when_eltdx_falls_back(tmp_path):
    """Default board K-line sync uses ths_* boards written by an eltdx->ths fallback."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="BK0475",
                    board_name="银行",
                    board_type=BoardType.INDUSTRY,
                    source="eastmoney",
                )
            ]
        )
        async with httpx.AsyncClient() as client:
            p_eltdx = _FakeBoardSyncProvider("eltdx", client, boards_error=True)
            p_ths = _FakeBoardSyncProvider(
                "ths",
                client,
                boards=[
                    ConceptBoard(
                        board_code="ths_881155",
                        board_name="银行",
                        board_type=BoardType.INDUSTRY,
                        source="ths",
                    )
                ],
            )
            router = FailoverRouter(providers={"eltdx": p_eltdx, "ths": p_ths})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )

            res = await service.sync_board_klines(
                end_date=date(2026, 12, 25),
                incremental=False,
            )

            assert res["status"] == "completed"
            assert p_ths.kline_calls == ["ths_881155"]
            assert p_eltdx.kline_calls == []
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_board_klines_routes_by_prefix_without_cross_provider_calls(tmp_path):
    """Board K-line sync routes tdx_*/ths_*/BK* directly to owning provider with zero wasted hops."""

    class _CountingBoardProvider(_FakeBoardSyncProvider):
        def __init__(self, name: str, client: httpx.AsyncClient) -> None:
            super().__init__(name, client)
            self.raw_kline_attempts: list[str] = []

        def _ensure_owned(self, board_code: str) -> None:
            """Assert this provider owns the board, per its code prefix.

            Raises:
                UnsupportedProviderError: If ``board_code`` does not start with
                    this provider's registered prefix.
            """
            prefix = {"eltdx": "tdx_", "ths": "ths_", "eastmoney": "bk"}[self.name]
            if not board_code.lower().startswith(prefix):
                raise UnsupportedProviderError(f"{self.name} does not support {board_code}")

        async def fetch_board_kline(self, board_code, period, start_date, end_date):
            self.raw_kline_attempts.append(board_code)
            return await super().fetch_board_kline(board_code, period, start_date, end_date)

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code="tdx_880515",
                    board_name="通达信88",
                    board_type=BoardType.CONCEPT,
                    source="eltdx",
                ),
                ConceptBoard(
                    board_code="tdx_880513",
                    board_name="海峡西岸",
                    board_type=BoardType.CONCEPT,
                    source="eltdx",
                ),
            ]
        )
        async with httpx.AsyncClient() as client:
            p_eltdx = _CountingBoardProvider("eltdx", client)
            p_ths = _CountingBoardProvider("ths", client)
            p_em = _CountingBoardProvider("eastmoney", client)
            router = FailoverRouter(
                providers={"eltdx": p_eltdx, "ths": p_ths, "eastmoney": p_em},
                load_balance_enabled=True,
            )
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )

            # Multiple tdx_* boards must go straight to eltdx without hitting ths
            res_tdx = await service.sync_board_klines(
                end_date=date(2026, 12, 25),
                incremental=False,
            )
            assert res_tdx["status"] == "completed"
            assert sorted(p_eltdx.raw_kline_attempts) == ["tdx_880513", "tdx_880515"]
            assert p_ths.raw_kline_attempts == []

            # Explicit BK* board code routes directly to eastmoney without explicit preferred_provider
            res_bk = await service.sync_board_klines(
                board_codes=["BK0475"],
                end_date=date(2026, 12, 25),
                incremental=False,
            )
            assert res_bk["status"] == "completed"
            assert p_em.raw_kline_attempts == ["BK0475"]
            assert p_ths.raw_kline_attempts == []

            # Empty-target message reflects registered providers (tdx_*/ths_*) rather than hardcoding ths_*
            db_store._conn.execute("DELETE FROM concept_boards")
            p_eltdx._boards_error = True
            p_ths._boards_error = True
            res_empty = await service.sync_board_klines()
            assert res_empty["status"] == "failed"
            assert "No supported boards (tdx_*/ths_*) found for board kline sync" in res_empty["message"]

            res_empty_eltdx = await service.sync_board_members(preferred_provider="eltdx")
            assert res_empty_eltdx["status"] == "failed"
            assert "No supported boards (tdx_*) found for member sync" in res_empty_eltdx["message"]
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_board_klines_batches_parquet_writes(tmp_path):
    """sync_board_klines buffers bars and flushes to Parquet in batches instead of once per board."""
    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    save_calls: list[int] = []
    orig_save = pq_store.save_klines

    def _spy_save(bars):
        save_calls.append(len(bars))
        return orig_save(bars)

    pq_store.save_klines = _spy_save  # type: ignore[method-assign]
    try:
        codes = [f"tdx_88050{i}" for i in range(5)]
        db_store.upsert_boards(
            [
                ConceptBoard(
                    board_code=c,
                    board_name=f"板块{i}",
                    board_type=BoardType.CONCEPT,
                    source="eltdx",
                )
                for i, c in enumerate(codes)
            ]
        )
        async with httpx.AsyncClient() as client:
            p_eltdx = _FakeBoardSyncProvider("eltdx", client)
            router = FailoverRouter(providers={"eltdx": p_eltdx})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )
            res = await service.sync_board_klines(
                board_codes=codes,
                periods=[KlinePeriod.DAILY],
                incremental=False,
                flush_batch_size=3,
            )
            assert res["status"] == "completed"
            assert res["completed"] == 5
            assert res["failed"] == 0
            # 5 boards with flush_batch_size=3 -> at most 2 Parquet writes, not 5
            assert len(save_calls) == 2
            assert sum(save_calls) == res["bars_written"]
            for c in codes:
                assert db_store.get_checkpoint(c, KlinePeriod.DAILY, AdjustType.NONE) is not None
    finally:
        db_store.close()


@pytest.mark.asyncio
async def test_sync_intraday_defaults_to_tdx_boards_and_isolates_stock_abort(tmp_path):
    """Default intraday sync fetches tdx_* boards via eltdx and still aborts stocks when stock providers fail."""
    from ashare_crawler.models.market import StockInfo

    class _ScopedIntradayProvider(BaseProvider):
        capabilities = ProviderCapabilities(intraday=True)

        def __init__(self, name: str, client: httpx.AsyncClient, *, auth_fail: bool = False) -> None:
            self.name = name
            self.auth_fail = auth_fail
            self.calls: list[str] = []
            super().__init__(client=client, rate_per_sec=1000.0)

        async def fetch_intraday(self, symbol: str) -> list[IntradayBar]:
            """Fetch intraday bars for a symbol from this scoped provider.

            Raises:
                UnsupportedProviderError: If the symbol is outside this provider's
                    supported scope (e.g. a board code this provider cannot serve).
                AuthRequiredError: If the provider is configured with ``auth_fail``.
            """
            self.calls.append(symbol)
            if self.name == "eltdx" and not symbol.lower().startswith("tdx_"):
                raise UnsupportedProviderError(f"eltdx only supports tdx_*: {symbol}")
            if self.name == "tencent" and symbol.lower().startswith(("tdx_", "ths_")):
                raise UnsupportedProviderError(f"tencent does not support boards: {symbol}")
            if self.auth_fail:
                raise AuthRequiredError(f"{self.name} blocked (403)")
            return [_bar(symbol)]

    pq_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "ashare.duckdb", pq_store)
    try:
        db_store.upsert_stocks(
            [
                StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="exchange"),
            ]
        )
        db_store.upsert_boards(
            [
                ConceptBoard(board_code="tdx_880515", board_name="通达信88", board_type=BoardType.CONCEPT, source="eltdx"),
                ConceptBoard(board_code="ths_881155", board_name="银行", board_type=BoardType.INDUSTRY, source="ths"),
                ConceptBoard(board_code="BK0475", board_name="银行(东财)", board_type=BoardType.INDUSTRY, source="eastmoney"),
            ]
        )
        async with httpx.AsyncClient() as client:
            p_tx = _ScopedIntradayProvider("tencent", client)
            p_ths = _ScopedIntradayProvider("ths", client)
            p_eltdx = _ScopedIntradayProvider("eltdx", client)
            router = FailoverRouter(providers={"tencent": p_tx, "ths": p_ths, "eltdx": p_eltdx})
            service = SyncService(
                router=router,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )

            res = await service.sync_intraday(include_stocks=True, include_boards=True)
            assert res["status"] == "completed"
            assert res["completed"] == 2
            assert p_tx.calls == ["600519.SH"]
            assert p_eltdx.calls == ["tdx_880515"]
            assert p_ths.calls == []

            # Explicit preferred_provider="ths" selects ths_* boards
            res_ths = await service.sync_intraday(
                include_stocks=False,
                include_boards=True,
                preferred_provider="ths",
            )
            assert res_ths["status"] == "completed"
            assert p_ths.calls == ["ths_881155"]

            # Stock auth-block aborts remaining stocks early even though eltdx is healthy
            p_tx_bad = _ScopedIntradayProvider("tencent", client, auth_fail=True)
            p_eltdx_ok = _ScopedIntradayProvider("eltdx", client)
            router2 = FailoverRouter(
                providers={"tencent": p_tx_bad, "eltdx": p_eltdx_ok},
                priorities={"intraday": ["tencent", "eltdx"]},
            )
            service2 = SyncService(
                router=router2,
                parquet_store=pq_store,
                duckdb_store=db_store,
                max_concurrency=2,
            )
            res_abort = await service2.sync_intraday(
                symbols=[f"{i:06d}.SH" for i in range(20)],
            )
            assert len(p_tx_bad.calls) < 20
            assert res_abort["skipped"] > 0
            assert res_abort["status"] == "failed"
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


@pytest.mark.asyncio
async def test_sync_realtime_persists_same_day_daily_klines_and_skips_suspended(tmp_path):
    """sync_realtime writes active quotes as same-day 1d qfq/none K-lines while skipping suspended ones."""
    from datetime import datetime

    from ashare_crawler.models.market import RealtimeQuote

    class _RealtimeProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(realtime=True)

        async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
            return [
                RealtimeQuote(
                    symbol="000001.SZ",
                    name="平安银行",
                    price=12.10,
                    prev_close=12.00,
                    open=12.05,
                    high=12.20,
                    low=11.96,
                    volume=500000.0,
                    amount=605000000.0,
                    pct_change=0.83,
                    turnover_rate=0.42,
                    quote_time=datetime(2026, 12, 24, 13, 15, 0),
                    source="eastmoney",
                ),
                # Suspended stock: zero volume / open -> must not create synthetic K-line bar
                RealtimeQuote(
                    symbol="600519.SH",
                    name="贵州茅台",
                    price=1500.0,
                    prev_close=1500.0,
                    open=0.0,
                    high=0.0,
                    low=0.0,
                    volume=0.0,
                    amount=0.0,
                    quote_time=datetime(2026, 12, 24, 13, 15, 0),
                    source="eastmoney",
                ),
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _RealtimeProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    try:
        res = await service.sync_realtime(["000001.SZ", "600519.SH"])
        assert res["count"] == 2
        assert res["kline_bars_written"] == 2  # qfq + none for 000001.SZ only
        assert res["indicator_rows"] == 2  # same-day indicators persisted for qfq + none

        qfq_ind = db_store.query_indicators("000001.SZ", KlinePeriod.DAILY, AdjustType.QFQ)
        assert date(2026, 12, 24) in qfq_ind
        assert qfq_ind[date(2026, 12, 24)]["macd_dif"] is not None
        assert qfq_ind[date(2026, 12, 24)]["kdj_k"] is not None

        qfq_bars = db_store.query_klines_with_ma("000001.SZ", KlinePeriod.DAILY, AdjustType.QFQ, limit=5)
        none_bars = db_store.query_klines_with_ma("000001.SZ", KlinePeriod.DAILY, AdjustType.NONE, limit=5)
        hfq_bars = db_store.query_klines_with_ma("000001.SZ", KlinePeriod.DAILY, AdjustType.HFQ, limit=5)
        suspended_bars = db_store.query_klines_with_ma("600519.SH", KlinePeriod.DAILY, AdjustType.QFQ, limit=5)

        assert len(qfq_bars) == 1
        assert len(none_bars) == 1
        assert len(hfq_bars) == 0
        assert len(suspended_bars) == 0
        bar = qfq_bars[0]
        assert bar.trade_date == date(2026, 12, 24)
        assert bar.open == 12.05
        assert bar.high == 12.20
        assert bar.low == 11.96
        assert bar.close == 12.10
        assert bar.change_amount == 0.10
        assert bar.pct_change == 0.83
        assert bar.amplitude == 2.0
        assert bar.turnover_rate == 0.42
        # First run: no indicator Parquet existed at the first refresh_views(), so the
        # view has to be created by the refresh that follows the indicator write.
        assert db_store._conn.execute("SELECT COUNT(*) FROM v_indicators").fetchone()[0] == 2
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_realtime_refreshes_views_again_only_after_indicator_write(tmp_path, monkeypatch):
    """A second view refresh must not run when no indicator row was persisted."""
    from datetime import datetime

    from ashare_crawler.models.market import RealtimeQuote

    class _RealtimeProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(realtime=True)

        async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
            return [
                RealtimeQuote(
                    symbol="000001.SZ",
                    name="平安银行",
                    price=12.10,
                    prev_close=12.00,
                    open=12.05,
                    high=12.20,
                    low=11.96,
                    volume=500000.0,
                    amount=605000000.0,
                    pct_change=0.83,
                    turnover_rate=0.42,
                    quote_time=datetime(2026, 12, 24, 13, 15, 0),
                    source="eastmoney",
                ),
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _RealtimeProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    refresh_calls: list[int] = []
    real_refresh = db_store.refresh_views

    def counting_refresh() -> None:
        refresh_calls.append(parquet_store.count_indicator_rows())
        real_refresh()

    monkeypatch.setattr(db_store, "refresh_views", counting_refresh)
    try:
        res = await service.sync_realtime(["000001.SZ"])
        assert res["indicator_rows"] > 0
        # (K-line persist, after indicator write); the view sees the new rows on the second call.
        assert len(refresh_calls) == 2
        assert refresh_calls == [0, res["indicator_rows"]]
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_realtime_rolls_back_latest_kline_when_view_refresh_fails(tmp_path, monkeypatch):
    """A failed view refresh must not leave stock_latest_kline ahead of the Parquet data."""
    from datetime import datetime

    from ashare_crawler.models.market import RealtimeQuote

    class _RealtimeProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(realtime=True)

        async def fetch_realtime(self, symbols: list[str]) -> list[RealtimeQuote]:
            return [
                RealtimeQuote(
                    symbol="000001.SZ",
                    name="平安银行",
                    price=12.10,
                    prev_close=12.00,
                    open=12.05,
                    high=12.20,
                    low=11.96,
                    volume=500000.0,
                    amount=605000000.0,
                    pct_change=0.83,
                    turnover_rate=0.42,
                    quote_time=datetime(2026, 12, 24, 13, 15, 0),
                    source="eastmoney",
                ),
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _RealtimeProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)

    def failing_refresh_views() -> None:
        raise RuntimeError("refresh_views failed")

    monkeypatch.setattr(db_store, "refresh_views", failing_refresh_views)
    try:
        with pytest.raises(RuntimeError, match="refresh_views failed"):
            await service.sync_realtime(["000001.SZ"])
        rows = db_store._conn.execute(
            "SELECT symbol, latest_trade_date FROM stock_latest_kline"
        ).fetchall()
        assert rows == []
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_persists_ticks_and_records_failures(tmp_path):
    """sync_auction writes pre-market call-auction ticks to Parquet and logs failures for retry."""
    from ashare_crawler.models.market import AuctionTick

    class _AuctionProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            if symbol == "600519.SH":
                raise ProviderError("upstream disconnect")
            return [
                AuctionTick(
                    symbol=symbol,
                    trade_date=date(2026, 12, 24),
                    trade_time="09:15:00",
                    price=12.08,
                    prev_close=12.10,
                    volume=572.0,
                    amount=690976.0,
                    deal_count=0,
                    bs_flag="N",
                    pct_change=-0.17,
                    source="eastmoney",
                ),
                AuctionTick(
                    symbol=symbol,
                    trade_date=date(2026, 12, 24),
                    trade_time="09:25:00",
                    price=12.08,
                    prev_close=12.10,
                    volume=5607.0,
                    amount=6773256.0,
                    deal_count=342,
                    bs_flag="S",
                    pct_change=-0.17,
                    source="eastmoney",
                ),
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _AuctionProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    try:
        res = await service.sync_auction(["000001.SZ", "600519.SH"])
        assert res["status"] == "partial"
        assert res["completed"] == 1
        assert res["failed"] == 1
        assert res["ticks_written"] == 2

        ticks = db_store.query_auction("000001.SZ", trade_date=date(2026, 12, 24))
        assert len(ticks) == 2
        assert ticks[0].trade_time == "09:15:00"
        assert ticks[1].trade_time == "09:25:00"
        assert ticks[1].deal_count == 342
        assert db_store.get_storage_stats()["auction_row_count"] == 2

        failures = db_store.query_sync_failures(job_type="auction")
        assert len(failures) == 1
        assert failures[0]["target_key"] == "600519.SH"
    finally:
        db_store.close()
        await provider.client.aclose()


def _auction_service(tmp_path):
    """Build a SyncService whose single provider returns one auction tick per symbol."""
    from ashare_crawler.models.market import AuctionTick

    class _Provider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            return [
                AuctionTick(
                    symbol=symbol,
                    trade_date=date(2026, 12, 24),
                    trade_time="09:15:00",
                    price=12.08,
                    prev_close=12.10,
                    volume=572.0,
                    amount=690976.0,
                    deal_count=0,
                    bs_flag="N",
                    pct_change=-0.17,
                    source="eastmoney",
                )
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _Provider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    return service, db_store, provider


@pytest.mark.asyncio
async def test_sync_auction_counts_batch_as_failed_when_store_cannot_persist(tmp_path):
    """Without save_auction the batch must be reported as failed and kept for retry, not dropped."""
    service, db_store, provider = _auction_service(tmp_path)
    # Duck-type a store without the persistence method at all.
    service.parquet_store = object()
    try:
        res = await asyncio.wait_for(service.sync_auction(["000001.SZ"]), timeout=10)

        assert res["status"] == "failed"
        assert res["completed"] == 0
        assert res["failed"] == 1
        assert res["ticks_written"] == 0

        failures = db_store.query_sync_failures(job_type="auction")
        assert [f["target_key"] for f in failures] == ["000001.SZ"]
        assert "save_auction" in failures[0]["last_error"]
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_worker_count_not_clamped_by_max_concurrency(tmp_path):
    """Auction workers follow auction_max_concurrency even when it exceeds max_concurrency."""
    service, db_store, provider = _auction_service(tmp_path)
    in_flight = 0
    peak = 0

    original_fetch = provider.fetch_auction

    async def _tracked_fetch(symbol, trade_date=None):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            await asyncio.sleep(0.05)
            return await original_fetch(symbol, trade_date)
        finally:
            in_flight -= 1

    provider.fetch_auction = _tracked_fetch
    service.max_concurrency = 2
    service.auction_max_concurrency = 6
    try:
        symbols = [f"{i:06d}.SZ" for i in range(1, 13)]
        res = await asyncio.wait_for(service.sync_auction(symbols), timeout=20)

        assert res["status"] == "completed"
        assert res["completed"] == len(symbols)
        # Six workers must all be in flight at once; the old clamp to max_concurrency capped this at 2.
        assert peak > service.max_concurrency
        assert peak <= service.auction_max_concurrency
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_unexpected_save_error_does_not_hang(tmp_path):
    """An unexpected save_auction error must not leave workers blocked on the flush queue."""
    service, db_store, provider = _auction_service(tmp_path)

    def _boom(*_args):
        raise AttributeError("unexpected storage failure")

    object.__setattr__(service.parquet_store, "save_auction", _boom)
    try:
        # Two full flush batches (50 symbols each) plus a remainder: enough to fill the
        # bounded flush queue if the flusher had died on the first batch.
        symbols = [f"{i:06d}.SZ" for i in range(1, 121)]
        res = await asyncio.wait_for(service.sync_auction(symbols), timeout=20)

        assert res["status"] == "failed"
        assert res["completed"] == 0
        assert res["failed"] == len(symbols)
        assert res["ticks_written"] == 0

        failures = db_store.query_sync_failures(job_type="auction")
        assert len(failures) == len(symbols)
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_skips_already_stored_symbols_on_full_market_resume(tmp_path):
    """Full-market sync_auction skips symbols already stored for the target trade date."""
    from ashare_crawler.models.market import AuctionTick, StockInfo

    # A same-day sync: the date must be today, otherwise the same-day-only provider below is refused.
    today = datetime.now(tz=timezone(timedelta(hours=8))).date()
    fetched: list[str] = []

    class _TrackingProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            fetched.append(symbol)
            return [
                AuctionTick(
                    symbol=symbol,
                    trade_date=today,
                    trade_time="09:15:00",
                    price=12.08,
                    prev_close=12.10,
                    volume=500.0,
                    amount=604000.0,
                    deal_count=10,
                    bs_flag="B",
                    pct_change=-0.17,
                    source="eastmoney",
                )
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    db_store.upsert_stocks(
        [
            StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", source="test"),
            StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="test"),
        ]
    )
    parquet_store.save_auction(
        [
            AuctionTick(
                symbol="000001.SZ",
                trade_date=today,
                trade_time="09:15:00",
                price=12.08,
                prev_close=12.10,
                volume=500.0,
                amount=604000.0,
                deal_count=10,
                bs_flag="B",
                pct_change=-0.17,
                source="eastmoney",
            )
        ]
    )
    provider = _TrackingProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    try:
        res = await service.sync_auction(trade_date=today)
        assert res["status"] == "completed"
        # completed counts only symbols fetched in this run; stored ones are reported separately.
        assert res["completed"] == 1
        assert res["failed"] == 0
        assert res["skipped_existing"] == 1
        assert fetched == ["600519.SH"]
        job = next(j for j in db_store.query_jobs() if j["job_id"] == res["job_id"])
        assert job["total_items"] == 2
        assert job["completed_items"] == 1
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.parametrize("exc", [OSError("disk I/O error"), ValueError("corrupt parquet")])
@pytest.mark.asyncio
async def test_sync_auction_falls_back_to_full_sync_when_existing_lookup_fails(tmp_path, exc):
    """A failed existing-symbols lookup must not abort the job; it falls back to syncing everything."""
    from ashare_crawler.models.market import AuctionTick, StockInfo

    # A same-day sync: the date must be today, otherwise the same-day-only provider below is refused.
    today = datetime.now(tz=timezone(timedelta(hours=8))).date()
    fetched: list[str] = []

    class _TrackingProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            fetched.append(symbol)
            return []

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    db_store.upsert_stocks(
        [
            StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", source="test"),
            StockInfo(symbol="600519.SH", code="600519", name="贵州茅台", market="SH", source="test"),
        ]
    )
    provider = _TrackingProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    try:
        with patch.object(parquet_store, "auction_symbols_for_date", side_effect=exc):
            res = await asyncio.wait_for(
                service.sync_auction(trade_date=today), timeout=10
            )
        assert res["status"] == "completed"
        assert res["skipped_existing"] == 0
        assert res["completed"] == 2
        assert sorted(fetched) == ["000001.SZ", "600519.SH"]
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_counts_all_existing_as_skipped_not_completed(tmp_path):
    """When every symbol is already stored, the run completes with completed=0 and no fetches."""
    from ashare_crawler.models.market import AuctionTick, StockInfo

    fetched: list[str] = []

    class _TrackingProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            fetched.append(symbol)
            return []

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    db_store.upsert_stocks([StockInfo(symbol="000001.SZ", code="000001", name="平安银行", market="SZ", source="test")])
    parquet_store.save_auction(
        [
            AuctionTick(
                symbol="000001.SZ",
                trade_date=date(2026, 12, 24),
                trade_time="09:15:00",
                price=12.08,
                prev_close=12.10,
                volume=500.0,
                amount=604000.0,
                deal_count=10,
                bs_flag="B",
                pct_change=-0.17,
                source="eastmoney",
            )
        ]
    )
    provider = _TrackingProvider(client=httpx.AsyncClient())
    router = FailoverRouter({"eastmoney": provider})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    try:
        res = await service.sync_auction(trade_date=date(2026, 12, 24))
        assert res["status"] == "completed"
        assert res["completed"] == 0
        assert res["ticks_written"] == 0
        assert res["skipped_existing"] == 1
        assert fetched == []
        job = next(j for j in db_store.query_jobs() if j["job_id"] == res["job_id"])
        assert job["status"] == "completed"
        assert job["completed_items"] == 0
        assert "skipped_existing=1" in job["message"]
    finally:
        db_store.close()
        await provider.client.aclose()


async def test_sync_auction_aborts_early_when_provider_trips_cooldown(tmp_path):
    """When Eastmoney trips circuit breaker and stays broken, remaining symbols are skipped, not failed."""
    from ashare_crawler.models.market import AuctionTick

    calls = 0

    class _BrokenProvider(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            nonlocal calls
            calls += 1
            raise ProviderError("Server disconnected without sending a response.")

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    provider = _BrokenProvider(client=httpx.AsyncClient())
    # Tiny cooldown so the bounded waits finish almost instantly in unit tests.
    router = FailoverRouter(
        {"eastmoney": provider},
        failure_threshold=2,
        cooldown_seconds=0.01,
        max_cooldown_seconds=0.02,
    )
    service = SyncService(
        router=router,
        parquet_store=parquet_store,
        duckdb_store=db_store,
        auction_max_concurrency=1,
    )
    try:
        symbols = [f"{i:06d}.SZ" for i in range(1, 21)]
        res = await asyncio.wait_for(service.sync_auction(symbols), timeout=10)
        assert res["status"] == "failed"
        assert res["completed"] == 0
        # 2 initial failures trip breaker -> wait 1 -> 1 failure -> wait 2 -> 1 failure -> abort.
        assert res["failed"] == 4
        assert res["skipped"] == 16
        assert calls == 4
        failures = db_store.query_sync_failures(job_type="auction")
        assert len(failures) == 4
    finally:
        db_store.close()
        await provider.client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_pinned_same_day_provider_refuses_historical_date(tmp_path):
    """A preferred_provider without historical support is skipped for a historical trade_date."""
    from ashare_crawler.models.market import AuctionTick

    em_dates: list[date | None] = []
    eltdx_dates: list[date | None] = []

    class _HistoricalEltdx(BaseProvider):
        name = "eltdx"
        capabilities = ProviderCapabilities(auction=True)
        supports_historical_auction = True

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            eltdx_dates.append(trade_date)
            return []

    class _SameDayEastmoney(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)
        supports_historical_auction = False

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            em_dates.append(trade_date)
            return []

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    client = httpx.AsyncClient()
    router = FailoverRouter(
        {"eltdx": _HistoricalEltdx(client=client), "eastmoney": _SameDayEastmoney(client=client)}
    )
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    target_date = date(2025, 12, 1)
    try:
        res = await service.sync_auction(
            symbols=["600519.SH"], preferred_provider="eastmoney", trade_date=target_date
        )
        assert res["status"] == "completed"
        assert em_dates == []
        assert eltdx_dates == [target_date]
        # Refusing an out-of-scope request must not trip the provider's circuit breaker.
        assert router.health["eastmoney"].failure_count == 0
    finally:
        db_store.close()
        await client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_historical_date_without_historical_provider_fails(tmp_path):
    """With no historical-capable provider, a historical trade_date fails instead of storing same-day data."""
    from ashare_crawler.models.market import AuctionTick

    class _SameDayEastmoney(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)
        supports_historical_auction = False

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            raise AssertionError("same-day-only provider must not be called for a historical date")

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    client = httpx.AsyncClient()
    router = FailoverRouter({"eastmoney": _SameDayEastmoney(client=client)})
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    target_date = date(2025, 12, 1)
    try:
        res = await service.sync_auction(symbols=["600519.SH"], trade_date=target_date)
        assert res["status"] == "failed"
        assert res["failed"] == 1
        failures = db_store.query_sync_failures(job_type="auction")
        assert len(failures) == 1
        assert "does not support historical auction date 2025-12-01" in failures[0]["last_error"]
        assert router.health["eastmoney"].failure_count == 0
    finally:
        db_store.close()
        await client.aclose()


@pytest.mark.asyncio
async def test_sync_auction_forwards_trade_date_and_skips_non_historical_fallback(tmp_path):
    """Historical sync_auction forwards trade_date to eltdx and refuses to fall back to same-day-only eastmoney."""
    from ashare_crawler.models.market import AuctionTick

    eltdx_dates: list[date | None] = []
    em_called = False

    class _HistoricalEltdx(BaseProvider):
        name = "eltdx"
        capabilities = ProviderCapabilities(auction=True)
        supports_historical_auction = True

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            eltdx_dates.append(trade_date)
            if symbol == "000002.SZ":
                raise ProviderError("tdx timeout")
            return [
                AuctionTick(
                    symbol=symbol,
                    trade_date=trade_date or date(2025, 12, 1),
                    trade_time="09:25:00",
                    price=1500.0,
                    prev_close=1490.0,
                    volume=200.0,
                    amount=30000000.0,
                    deal_count=50,
                    bs_flag="N",
                    pct_change=0.67,
                    source="eltdx",
                )
            ]

    class _SameDayEastmoney(BaseProvider):
        name = "eastmoney"
        capabilities = ProviderCapabilities(auction=True)
        supports_historical_auction = False

        async def fetch_auction(self, symbol: str, trade_date: date | None = None) -> list[AuctionTick]:
            nonlocal em_called
            em_called = True
            return []

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    client = httpx.AsyncClient()
    router = FailoverRouter(
        {"eltdx": _HistoricalEltdx(client=client), "eastmoney": _SameDayEastmoney(client=client)}
    )
    service = SyncService(router=router, parquet_store=parquet_store, duckdb_store=db_store)
    target_date = date(2025, 12, 1)
    try:
        res = await service.sync_auction(symbols=["600519.SH", "000002.SZ"], trade_date=target_date)
        assert res["status"] == "partial"
        assert res["completed"] == 1
        assert res["failed"] == 1
        assert eltdx_dates == [target_date, target_date]
        assert em_called is False
        assert router.health["eastmoney"].failure_count == 0
        ticks = db_store.query_auction("600519.SH", trade_date=target_date)
        assert len(ticks) == 1
        assert ticks[0].source == "eltdx"
        assert ticks[0].trade_date == target_date
    finally:
        db_store.close()
        await client.aclose()


@pytest.mark.asyncio
async def test_sync_klines_records_stale_adjusted_daily_bar_for_retry(tmp_path) -> None:
    """When unadjusted (none) checkpoint is ahead of returned qfq/hfq daily bars, record for retry."""

    class _StaleAdjustProvider(BaseProvider):
        name = "tencent"
        capabilities = ProviderCapabilities(kline=True)

        async def fetch_kline(
            self,
            symbol: str,
            period: KlinePeriod,
            start_date: date | None = None,
            end_date: date | None = None,
            adjust: AdjustType = AdjustType.NONE,
        ) -> list[KlineBar]:
            latest = date(2026, 12, 31) if adjust == AdjustType.NONE else date(2026, 12, 30)
            return [
                KlineBar(
                    symbol=symbol,
                    period=period,
                    adjust=adjust,
                    trade_date=latest,
                    open=10.0,
                    high=10.5,
                    low=9.8,
                    close=10.2,
                    volume=1000.0,
                    amount=10000.0,
                    source="tencent",
                )
            ]

    parquet_store = ParquetStore(tmp_path / "parquet")
    db_store = DuckDBStore(tmp_path / "test.duckdb", parquet_store)
    db_store.update_checkpoint("000001.SZ", KlinePeriod.DAILY, AdjustType.NONE, date(2026, 12, 31))
    db_store.update_checkpoint("000001.SZ", KlinePeriod.DAILY, AdjustType.HFQ, date(2026, 12, 29))
    client = httpx.AsyncClient()
    router = FailoverRouter({"tencent": _StaleAdjustProvider(client=client)})
    service = SyncService(
        router=router,
        parquet_store=parquet_store,
        duckdb_store=db_store,
        default_adjusts=[AdjustType.HFQ],
    )
    try:
        res = await service.sync_klines(
            symbols=["000001.SZ"],
            periods=[KlinePeriod.DAILY],
            adjusts=[AdjustType.HFQ],
            end_date=date(2026, 12, 31),
            incremental=True,
        )
        assert res["status"] == "completed"
        assert res["completed"] == 1
        assert res["failed"] == 0
        assert res["stale"] == 1
        failures = db_store.query_sync_failures(job_type="kline", limit=10)
        assert len(failures) == 1
        assert failures[0]["target_key"] == "000001.SZ"
        assert failures[0]["period"] == "1d"
        assert failures[0]["adjust"] == "hfq"
        assert "stale hfq daily kline" in failures[0]["last_error"]
        assert "2026-12-30" in failures[0]["last_error"]
        assert "2026-12-31" in failures[0]["last_error"]
    finally:
        db_store.close()
        await client.aclose()
