from datetime import date

import httpx
import pytest

from ashare_crawler.models.market import AdjustType, BoardType, KlineBar, KlinePeriod
from ashare_crawler.providers.base import (
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    UnsupportedProviderError,
)
from ashare_crawler.providers.router import FailoverRouter


class _BrokenProvider(BaseProvider):
    name = "eastmoney"
    capabilities = ProviderCapabilities(kline=True)

    async def fetch_kline(self, symbol, period, start_date, end_date, adjust=AdjustType.QFQ):
        raise ProviderError("timeout")


class _HealthyFallbackProvider(BaseProvider):
    name = "tencent"
    capabilities = ProviderCapabilities(kline=True)

    async def fetch_kline(self, symbol, period, start_date, end_date, adjust=AdjustType.QFQ):
        return [
            KlineBar(
                symbol=symbol,
                period=period,
                adjust=adjust,
                trade_date=date(2026, 12, 15),
                open=10.0,
                high=11.0,
                low=9.5,
                close=10.5,
                source=self.name,
            )
        ]


@pytest.mark.asyncio
async def test_router_failover_and_circuit_breaker():
    async with httpx.AsyncClient() as client:
        p1 = _BrokenProvider(client=client)
        p2 = _HealthyFallbackProvider(client=client)
        router = FailoverRouter(
            providers={"eastmoney": p1, "tencent": p2},
            priorities={"kline": ["eastmoney", "tencent"]},
            failure_threshold=2,
            cooldown_seconds=60.0,
        )

        # 1st & 2nd calls: eastmoney fails, falls back to tencent
        for _ in range(2):
            bars = await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
            )
            assert len(bars) == 1
            assert bars[0].source == "tencent"

        # Circuit breaker should now be open for eastmoney
        assert router.health["eastmoney"].is_open is True

        # 3rd call: eastmoney is skipped completely, tencent serves directly
        bars = await router.execute(
            "kline",
            lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
        )
        assert bars[0].source == "tencent"
        assert router.health["eastmoney"].total_requests == 2
        assert router.health["tencent"].total_requests == 3


@pytest.mark.asyncio
async def test_router_falls_back_to_cooling_provider_when_healthy_fails():
    async with httpx.AsyncClient() as client:
        p_fail = _BrokenProvider(client=client)
        p_fail.name = "xueqiu"
        p_cooling = _HealthyFallbackProvider(client=client)
        p_cooling.name = "eastmoney"
        router = FailoverRouter(
            providers={"xueqiu": p_fail, "eastmoney": p_cooling},
            priorities={"kline": ["xueqiu", "eastmoney"]},
            failure_threshold=2,
            cooldown_seconds=60.0,
        )
        # Put eastmoney in cooldown while xueqiu is still healthy
        router.health["eastmoney"].cooldown_until = 1e18

        bars = await router.execute(
            "kline",
            lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
        )
        assert len(bars) == 1
        assert bars[0].source == "eastmoney"
        assert router.health["eastmoney"].is_open is False


class _UnsupportedBoardProvider(BaseProvider):
    name = "sina"
    capabilities = ProviderCapabilities(board_members=True)

    async def fetch_board_members(self, board_code, board_type):
        raise UnsupportedProviderError(f"Sina does not support Eastmoney board code: {board_code}")


@pytest.mark.asyncio
async def test_router_ignores_unsupported_errors_for_health():
    async with httpx.AsyncClient() as client:
        p_em = _BrokenProvider(client=client)
        p_em.name = "eastmoney"
        p_em.capabilities = ProviderCapabilities(board_members=True)

        async def fail_members(board_code, board_type):
            raise ProviderError("upstream failure")

        p_em.fetch_board_members = fail_members  # type: ignore[method-assign]
        p_sina = _UnsupportedBoardProvider(client=client)
        router = FailoverRouter(
            providers={"eastmoney": p_em, "sina": p_sina},
            priorities={"board_members": ["eastmoney", "sina"]},
            failure_threshold=2,
            cooldown_seconds=60.0,
        )

        for _ in range(3):
            with pytest.raises(ProviderError):
                await router.execute(
                    "board_members",
                    lambda p: p.fetch_board_members("BK0477", BoardType.INDUSTRY),
                )

        assert router.health["sina"].failure_count == 0
        assert router.health["sina"].total_requests == 0
        assert router.health["sina"].is_open is False


def test_router_default_kline_priority_prefers_tencent_with_eastmoney_fallback():
    assert FailoverRouter.DEFAULT_PRIORITIES["kline"] == ["tencent", "eastmoney"]
    assert FailoverRouter.DEFAULT_PRIORITIES["stock_list"] == ["exchange"]
    assert FailoverRouter.DEFAULT_PRIORITIES["realtime"] == ["eastmoney", "tencent", "xueqiu"]


@pytest.mark.asyncio
async def test_router_exponential_backoff_and_reset():
    async with httpx.AsyncClient() as client:
        p1 = _BrokenProvider(client=client)
        p2 = _HealthyFallbackProvider(client=client)
        router = FailoverRouter(
            providers={"eastmoney": p1, "tencent": p2},
            priorities={"kline": ["eastmoney", "tencent"]},
            failure_threshold=2,
            cooldown_seconds=10.0,
            max_cooldown_seconds=35.0,
        )

        # Trip #1: 2 consecutive failures -> ~10s cooldown
        for _ in range(2):
            await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
            )
        assert router.health["eastmoney"].breaker_trips == 1
        assert 5.0 <= router.health["eastmoney"].to_dict()["cooldown_remaining_sec"] <= 10.5

        # Expire cooldown and fail again -> Trip #2: ~20s cooldown
        router.health["eastmoney"].cooldown_until = 0.0
        await router.execute(
            "kline",
            lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
        )
        assert router.health["eastmoney"].breaker_trips == 2
        assert 15.0 <= router.health["eastmoney"].to_dict()["cooldown_remaining_sec"] <= 20.5

        # Expire cooldown and fail again -> Trip #3: capped at max_cooldown_seconds=35s
        router.health["eastmoney"].cooldown_until = 0.0
        await router.execute(
            "kline",
            lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
        )
        assert router.health["eastmoney"].breaker_trips == 3
        assert 30.0 <= router.health["eastmoney"].to_dict()["cooldown_remaining_sec"] <= 35.5

        # Once eastmoney succeeds, breaker_trips resets to 0
        router.health["eastmoney"].cooldown_until = 0.0
        p1.fetch_kline = p2.fetch_kline  # type: ignore[method-assign]
        await router.execute(
            "kline",
            lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
        )
        assert router.health["eastmoney"].breaker_trips == 0
        assert router.health["eastmoney"].consecutive_failures == 0


@pytest.mark.asyncio
async def test_router_load_balance_round_robin_and_skips_cooling():
    async with httpx.AsyncClient() as client:
        p_tx = _HealthyFallbackProvider(client=client)
        p_tx.name = "tencent"
        p_sina = _HealthyFallbackProvider(client=client)
        p_sina.name = "sina"
        p_bs = _HealthyFallbackProvider(client=client)
        p_bs.name = "baostock"

        router = FailoverRouter(
            providers={"tencent": p_tx, "sina": p_sina, "baostock": p_bs},
            priorities={"kline": ["tencent", "sina", "baostock"]},
            load_balance_pools={"kline": ["tencent", "sina"]},
        )

        sources = []
        for _ in range(4):
            bars = await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
                load_balance=True,
            )
            sources.append(bars[0].source)

        assert sources == ["tencent", "sina", "tencent", "sina"]
        assert router.health["baostock"].total_requests == 0

        # When sina is cooling down, all load-balanced calls go to tencent
        router.health["sina"].cooldown_until = 1e18
        sources_after = []
        for _ in range(3):
            bars = await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
                load_balance=True,
            )
            sources_after.append(bars[0].source)
        assert sources_after == ["tencent", "tencent", "tencent"]


@pytest.mark.asyncio
async def test_router_boards_stays_on_priority_provider_instead_of_load_balancing():
    """Round-robin between eltdx/ths would duplicate tdx_*/ths_* rows in concept_boards."""
    async with httpx.AsyncClient() as client:
        p_eltdx = _HealthyFallbackProvider(client=client)
        p_eltdx.name = "eltdx"
        p_eltdx.capabilities = ProviderCapabilities(boards=True)
        p_ths = _HealthyFallbackProvider(client=client)
        p_ths.name = "ths"
        p_ths.capabilities = ProviderCapabilities(boards=True)
        router = FailoverRouter(providers={"eltdx": p_eltdx, "ths": p_ths})

        async def pick(provider):
            return provider.name

        picked = [
            await router.execute("boards", pick, load_balance=True)
            for _ in range(3)
        ]

        assert picked == ["eltdx", "eltdx", "eltdx"]
        assert router.health["ths"].total_requests == 0


@pytest.mark.asyncio
async def test_router_default_load_balance_pool_skips_unsafe_providers():
    assert FailoverRouter.LOAD_BALANCE_POOLS["stock_list"] == ["exchange"]
    assert FailoverRouter.LOAD_BALANCE_POOLS["kline"] == ["tencent"]
    assert FailoverRouter.LOAD_BALANCE_POOLS["realtime"] == ["eastmoney", "tencent", "xueqiu"]
    assert FailoverRouter.LOAD_BALANCE_POOLS["boards"] == []
    assert FailoverRouter.LOAD_BALANCE_POOLS["board_members"] == []
    assert FailoverRouter.LOAD_BALANCE_POOLS["board_kline"] == []
    assert FailoverRouter.LOAD_BALANCE_POOLS["intraday"] == ["tencent"]
    assert FailoverRouter.LOAD_BALANCE_POOLS["auction"] == ["eltdx"]
    assert FailoverRouter.DEFAULT_PRIORITIES["intraday"] == ["tencent", "eastmoney", "ths", "eltdx"]
    assert FailoverRouter.DEFAULT_PRIORITIES["auction"] == ["eltdx", "eastmoney"]
    assert FailoverRouter.DEFAULT_PRIORITIES["market_capital_flow"] == ["eastmoney"]
    assert FailoverRouter.DEFAULT_PRIORITIES["market_margin"] == ["eastmoney"]
    assert FailoverRouter.DEFAULT_PRIORITIES["index_valuation"] == ["market_valuation"]
    assert FailoverRouter.DEFAULT_PRIORITIES["shortline"] == ["eltdx"]
    assert FailoverRouter.DEFAULT_PRIORITIES["board_kline"] == ["eltdx", "ths"]
    assert "eltdx" in FailoverRouter.DEFAULT_PRIORITIES["boards"]
    assert "ths" in FailoverRouter.DEFAULT_PRIORITIES["boards"]

    async with httpx.AsyncClient() as client:
        names = ["eastmoney", "tencent", "xueqiu", "exchange"]
        providers: dict[str, BaseProvider] = {}
        for name in names:
            p = _HealthyFallbackProvider(client=client)
            p.name = name
            p.capabilities = ProviderCapabilities(kline=True, realtime=True)
            providers[name] = p

        router = FailoverRouter(providers=providers)

        expected = ["eastmoney", "tencent", "xueqiu"]
        sources = []
        for _ in range(len(expected)):
            bars = await router.execute(
                "realtime",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
                load_balance=True,
            )
            sources.append(bars[0].source)

        assert sources == expected
        for name in expected:
            assert router.health[name].total_requests == 1
        assert router.health["exchange"].total_requests == 0


@pytest.mark.asyncio
async def test_router_load_balance_disabled_uses_priority_order():
    async with httpx.AsyncClient() as client:
        p_tx = _HealthyFallbackProvider(client=client)
        p_tx.name = "tencent"
        p_sina = _HealthyFallbackProvider(client=client)
        p_sina.name = "sina"
        router = FailoverRouter(
            providers={"tencent": p_tx, "sina": p_sina},
            priorities={"kline": ["tencent", "sina"]},
            load_balance_enabled=False,
        )

        sources = []
        for _ in range(3):
            bars = await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
                load_balance=True,
            )
            sources.append(bars[0].source)

        assert sources == ["tencent", "tencent", "tencent"]
        assert router.health["sina"].total_requests == 0


@pytest.mark.asyncio
async def test_router_circuit_breaker_backoff_does_not_overflow():
    async with httpx.AsyncClient() as client:
        p1 = _BrokenProvider(client=client)
        router = FailoverRouter(
            providers={"eastmoney": p1},
            priorities={"kline": ["eastmoney"]},
            failure_threshold=1,
            cooldown_seconds=60.0,
            max_cooldown_seconds=600.0,
        )
        # Simulate thousands of prior breaker trips that previously caused OverflowError.
        router.health["eastmoney"].breaker_trips = 2000

        with pytest.raises(ProviderError):
            await router.execute(
                "kline",
                lambda p: p.fetch_kline("000001.SZ", KlinePeriod.DAILY, date(2026, 12, 1), date(2026, 12, 15)),
            )

        assert router.health["eastmoney"].breaker_trips == 2001
        assert router.health["eastmoney"].is_open is True


@pytest.mark.asyncio
async def test_router_reset_and_cookie_file_hot_reload_revives_auth_blocked_provider(tmp_path):
    from ashare_crawler.providers.base import AuthRequiredError
    from ashare_crawler.providers.cookie_store import CookieStore

    cookie_file = tmp_path / "ths_cookie.txt"
    store = CookieStore("ths", env_cookie="v=expired", file_path=cookie_file)

    class _CookieTHSProvider(BaseProvider):
        name = "ths"
        capabilities = ProviderCapabilities(boards=True)

        def __init__(self, client: httpx.AsyncClient) -> None:
            super().__init__(client=client)

        def reload_cookie(self) -> bool:
            return store.reload_if_changed()

        def get_cookie_status(self):
            return store.get_status()

        async def fetch_boards(self, board_type=None):
            if store.get_cookie() != "v=fresh":
                raise AuthRequiredError("THS blocked request (403)")
            return []

    async with httpx.AsyncClient() as client:
        provider = _CookieTHSProvider(client=client)
        router = FailoverRouter(providers={"ths": provider}, priorities={"boards": ["ths"]})
        store.set_on_change(router.reset_provider)

        # First call fails with 403 -> auth_blocked & open_cooldown
        with pytest.raises(ProviderError):
            await router.execute("boards", lambda p: p.fetch_boards())

        assert router.health["ths"].is_open is True
        assert router.health["ths"].auth_blocked is True
        status_before = router.get_status()[0]
        assert status_before["auth_blocked"] is True
        assert status_before["cookie"]["configured"] is True

        # Writing a fresh cookie file immediately revives the provider on get_status / execute
        cookie_file.write_text("v=fresh\n", encoding="utf-8")
        status_after = router.get_status()[0]
        assert status_after["state"] == "healthy"
        assert status_after["auth_blocked"] is False
        assert status_after["cookie"]["source"] == "file"

        res = await router.execute("boards", lambda p: p.fetch_boards())
        assert res == []
        assert router.health["ths"].is_open is False
        assert router.health["ths"].auth_blocked is False


@pytest.mark.asyncio
async def test_router_board_kline_and_members_do_not_round_robin_across_namespaces():
    """eltdx (tdx_*) and ths (ths_*) use disjoint codes and must not round-robin."""
    async with httpx.AsyncClient() as client:
        p_eltdx = _HealthyFallbackProvider(client=client)
        p_eltdx.name = "eltdx"
        p_eltdx.capabilities = ProviderCapabilities(board_members=True, board_kline=True, shortline=True)
        p_ths = _HealthyFallbackProvider(client=client)
        p_ths.name = "ths"
        p_ths.capabilities = ProviderCapabilities(board_members=True, board_kline=True)
        router = FailoverRouter(providers={"eltdx": p_eltdx, "ths": p_ths})

        async def pick(provider):
            return provider.name

        for cap in ("board_members", "board_kline"):
            picked = [await router.execute(cap, pick, load_balance=True) for _ in range(3)]
            assert picked == ["eltdx", "eltdx", "eltdx"]
        assert router.health["ths"].total_requests == 0

        status_by_name = {entry["name"]: entry for entry in router.get_status()}
        assert status_by_name["eltdx"]["capabilities"]["shortline"] is True
        assert status_by_name["ths"]["capabilities"]["shortline"] is False

