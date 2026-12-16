from datetime import UTC, datetime

import pytest

from ashare_crawler.models.market import HeatRank, RealtimeQuote
from ashare_crawler.services.sync_service import SyncService


class _FakeRouter:
    def __init__(self, results):
        self.results = results

    async def execute(self, capability, fn, preferred_provider=None):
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
