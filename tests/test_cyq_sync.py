"""Integration tests for the Parquet-backed fast CYQ path in ``SyncService``."""

from collections.abc import Sequence
from datetime import date, timedelta

import pytest

from ashare_crawler.api.app import build_container
from ashare_crawler.config import Settings
from ashare_crawler.models.market import AdjustType, KlineBar, KlinePeriod
from ashare_crawler.services import sync_service as sync_service_module
from ashare_crawler.services.cyq import calculate_cyq_records

_SYMBOLS: tuple[str, ...] = tuple(f"{600000 + idx:06d}.SH" for idx in range(70))


def _make_bars(symbol: str, start: date, count: int, base: float) -> list[KlineBar]:
    return [
        KlineBar(
            symbol=symbol,
            period=KlinePeriod.DAILY,
            adjust=AdjustType.QFQ,
            trade_date=start + timedelta(days=i),
            open=base + i * 0.1,
            high=base + 1.0 + i * 0.1,
            low=base - 1.0 + i * 0.1,
            close=base + 0.5 + i * 0.11,
            volume=1000.0,
            amount=10000.0,
            turnover_rate=2.0,
            source="tencent",
        )
        for i in range(count)
    ]


def _build_service(tmp_path):
    settings = Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "ashare.duckdb",
        parquet_dir=tmp_path / "data" / "parquet",
        scheduler_enabled=False,
    )
    container = build_container(settings)
    return container.sync_service, container.duckdb_store


def _targets(symbols: Sequence[str]) -> dict[tuple[str, AdjustType], tuple[None, None]]:
    return {(sym, AdjustType.QFQ): (None, None) for sym in symbols}


def _row_count(store) -> int:
    return int(store._conn.execute("SELECT COUNT(*) FROM stock_cyq").fetchone()[0])


async def test_fast_path_spans_two_year_partitions_and_matches_reference(tmp_path):
    service, store = _build_service(tmp_path)
    try:
        bars: list[KlineBar] = []
        for idx, sym in enumerate(_SYMBOLS):
            bars.extend(_make_bars(sym, date(2025, 6, 2), 150, base=10.0 + idx))
            bars.extend(_make_bars(sym, date(2026, 1, 5), 40, base=10.0 + idx))
        service.parquet_store.save_klines(bars)

        written = service._compute_and_store_cyq_fast(_targets(_SYMBOLS))
        assert written == len(_SYMBOLS) * 190

        sym = _SYMBOLS[0]
        reference = calculate_cyq_records(
            [b for b in bars if b.symbol == sym],
            symbol=sym,
            adjust=AdjustType.QFQ,
        )
        stored = store.query_stock_cyq(sym, AdjustType.QFQ, limit=500)
        assert stored is not None
        assert [item.trade_date for item in stored.items] == [rec.summary.trade_date for rec in reference]
        assert [item.benefit_part for item in stored.items] == pytest.approx(
            [rec.summary.benefit_part for rec in reference]
        )
        assert [item.avg_cost for item in stored.items] == pytest.approx(
            [rec.summary.avg_cost for rec in reference]
        )
    finally:
        store.close()


async def test_corrupt_parquet_file_fails_before_writing_or_deleting(tmp_path):
    service, store = _build_service(tmp_path)
    try:
        bars: list[KlineBar] = []
        for idx, sym in enumerate(_SYMBOLS):
            bars.extend(_make_bars(sym, date(2026, 1, 5), 40, base=10.0 + idx))
        service.parquet_store.save_klines(bars)
        files = service.parquet_store.kline_files(period=KlinePeriod.DAILY, adjust=AdjustType.QFQ)
        files[0].write_bytes(b"not a parquet file")

        with pytest.raises(RuntimeError, match="failed to read parquet file"):
            service._compute_and_store_cyq_fast(_targets(_SYMBOLS))
        assert _row_count(store) == 0
    finally:
        store.close()


async def test_worker_exception_rolls_back_pending_deletes(tmp_path):
    service, store = _build_service(tmp_path)
    original = sync_service_module.compute_cyq_worker_task
    try:
        symbols = _SYMBOLS[:10]  # below the process-pool threshold: runs in-process
        bars: list[KlineBar] = []
        for idx, sym in enumerate(symbols):
            bars.extend(_make_bars(sym, date(2026, 1, 5), 40, base=10.0 + idx))
        service.parquet_store.save_klines(bars)
        assert service._compute_and_store_cyq_fast(_targets(symbols)) == len(symbols) * 40

        # Without turnover every date is skipped, so a successful run deletes all rows.
        service.parquet_store.save_klines([bar.model_copy(update={"turnover_rate": None}) for bar in bars])
        calls = {"count": 0}

        def failing_worker(task):
            calls["count"] += 1
            if calls["count"] == 5:
                raise RuntimeError("boom")
            return original(task)

        sync_service_module.compute_cyq_worker_task = failing_worker
        with pytest.raises(RuntimeError, match="boom"):
            service._compute_and_store_cyq_fast(_targets(symbols))
        assert _row_count(store) == len(symbols) * 40

        # A clean rerun commits the deletions.
        sync_service_module.compute_cyq_worker_task = original
        assert service._compute_and_store_cyq_fast(_targets(symbols)) == 0
        assert _row_count(store) == 0
    finally:
        sync_service_module.compute_cyq_worker_task = original
        store.close()
