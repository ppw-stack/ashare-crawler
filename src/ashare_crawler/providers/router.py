"""Failover router with circuit breaker and per-provider health tracking."""

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from loguru import logger

from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderError,
    UnsupportedProviderError,
)

T = TypeVar("T")

# Providers kept out of default round-robin pools (still available as priority fallbacks):
# - baostock kline calls are serialized by a process-global lock
# - eastmoney kline frequently disconnects under high-concurrency batch syncs
# - exchange realtime fetches one symbol per HTTP request (no batching)
# - alternating eltdx/ths for boards would persist duplicate tdx_*/ths_* rows in concept_boards
# - eltdx (tdx_*) and ths (ths_*) use disjoint board code namespaces so round-robining
#   board_members or board_kline only causes wasted UnsupportedProviderError retries
_LOAD_BALANCE_EXCLUSIONS: dict[str, frozenset[str]] = {
    "kline": frozenset({"baostock", "eastmoney"}),
    "realtime": frozenset({"exchange"}),
    "boards": frozenset({"eltdx", "ths"}),
    "board_members": frozenset({"eltdx", "ths"}),
    "board_kline": frozenset({"eltdx", "ths"}),
    "intraday": frozenset({"eastmoney", "ths", "eltdx"}),
    "auction": frozenset({"eastmoney"}),
}


@dataclass
class ProviderHealth:
    """Tracks runtime health, circuit-breaker state, and request stats."""

    name: str
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    consecutive_failures: int = 0
    breaker_trips: int = 0
    cooldown_until: float = 0.0
    auth_blocked: bool = False
    last_error: str | None = None
    last_success_at: float | None = None

    @property
    def is_open(self) -> bool:
        """True when circuit breaker is open (provider temporarily skipped)."""
        return time.monotonic() < self.cooldown_until

    def to_dict(self) -> dict[str, Any]:
        remaining = max(0.0, self.cooldown_until - time.monotonic())
        return {
            "name": self.name,
            "state": "open_cooldown" if self.is_open else "healthy",
            "auth_blocked": self.auth_blocked,
            "cooldown_remaining_sec": round(remaining, 1),
            "total_requests": self.total_requests,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "consecutive_failures": self.consecutive_failures,
            "last_error": self.last_error,
        }


class FailoverRouter:
    """Routes requests across prioritized providers with automatic failover."""

    DEFAULT_PRIORITIES: dict[str, list[str]] = {
        "stock_list": ["exchange"],
        "kline": ["tencent", "eastmoney"],
        "realtime": ["eastmoney", "tencent", "xueqiu"],
        "adj_factor": ["eastmoney", "baostock"],
        "boards": ["eltdx", "ths"],
        "board_members": ["eltdx", "ths"],
        "board_kline": ["eltdx", "ths"],
        "intraday": ["tencent", "eastmoney", "ths", "eltdx"],
        "auction": ["eltdx", "eastmoney"],
        "market_capital_flow": ["eastmoney"],
        "market_margin": ["eastmoney"],
        "index_valuation": ["market_valuation"],
        "shortline": ["eltdx"],
    }

    LOAD_BALANCE_POOLS: dict[str, list[str]] = {
        cap: [p for p in providers if p not in _LOAD_BALANCE_EXCLUSIONS.get(cap, frozenset())]
        for cap, providers in DEFAULT_PRIORITIES.items()
    }

    def __init__(
        self,
        providers: dict[str, BaseProvider],
        priorities: dict[str, list[str]] | None = None,
        failure_threshold: int = 3,
        cooldown_seconds: float = 60.0,
        max_cooldown_seconds: float = 600.0,
        load_balance_pools: dict[str, list[str]] | None = None,
        load_balance_enabled: bool = True,
    ) -> None:
        self.providers = providers
        self.priorities = priorities or dict(self.DEFAULT_PRIORITIES)
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.max_cooldown_seconds = max(cooldown_seconds, max_cooldown_seconds)
        self.load_balance_pools = (
            load_balance_pools if load_balance_pools is not None else dict(self.LOAD_BALANCE_POOLS)
        )
        self.load_balance_enabled = load_balance_enabled
        self._rr_cursors: dict[str, int] = {}
        self.health: dict[str, ProviderHealth] = {
            name: ProviderHealth(name=name) for name in providers
        }

    def reset_provider(self, name: str) -> bool:
        """Clear cooldown and auth-block state for a provider (e.g. after cookie hot-reload)."""
        stat = self.health.get(name)
        if stat is None:
            return False
        stat.cooldown_until = 0.0
        stat.auth_blocked = False
        stat.consecutive_failures = 0
        stat.breaker_trips = 0
        stat.last_error = None
        logger.info("Reset circuit breaker health for provider %s", name)
        return True

    def get_status(self) -> list[dict[str, Any]]:
        """Return health status of all registered providers."""
        items: list[dict[str, Any]] = []
        for name, p in self.providers.items():
            p.reload_cookie()
            entry: dict[str, Any] = {
                **self.health[name].to_dict(),
                "capabilities": {
                    "stock_list": p.capabilities.stock_list,
                    "kline": p.capabilities.kline,
                    "realtime": p.capabilities.realtime,
                    "adj_factor": p.capabilities.adj_factor,
                    "boards": p.capabilities.boards,
                    "board_members": p.capabilities.board_members,
                    "board_kline": p.capabilities.board_kline,
                    "intraday": p.capabilities.intraday,
                    "auction": p.capabilities.auction,
                    "market_capital_flow": p.capabilities.market_capital_flow,
                    "market_margin": p.capabilities.market_margin,
                    "index_valuation": p.capabilities.index_valuation,
                    "shortline": p.capabilities.shortline,
                },
            }
            cookie_status = p.get_cookie_status()
            if cookie_status is not None:
                entry["cookie"] = cookie_status
            items.append(entry)
        return items

    async def execute(
        self,
        capability: str,
        fn: Callable[[BaseProvider], Awaitable[T]],
        preferred_provider: str | None = None,
        load_balance: bool = False,
    ) -> T:
        """Execute an operation against the first healthy provider that succeeds.

        Args:
            capability: Capability name used to look up provider priorities.
            fn: Coroutine function called with the selected provider.
            preferred_provider: Provider to try first; overrides priority order.
            load_balance: When True (and load balancing is enabled) and no
                ``preferred_provider`` is given, rotate healthy providers in
                ``load_balance_pools[capability]`` round-robin; cooling-down
                providers are only tried after all healthy ones fail.

        Returns:
            The value returned by ``fn`` for the first provider that succeeds.

        Raises:
            ProviderError: If no provider supports the capability, or every
                candidate fails.
        """
        order = list(self.priorities.get(capability, []))
        if preferred_provider and preferred_provider in self.providers:
            order = [preferred_provider] + [n for n in order if n != preferred_provider]

        candidates = [
            name
            for name in order
            if name in self.providers
            and getattr(self.providers[name].capabilities, capability, False)
        ]
        if not candidates:
            raise ProviderError(f"No provider registered for capability: {capability}")

        # Reload cookie files before checking cooldown so a fresh file immediately revives a provider.
        for name in candidates:
            self.providers[name].reload_cookie()

        # Prefer healthy providers first; fall back to cooling-down ones if all healthy fail
        healthy = [name for name in candidates if not self.health[name].is_open]
        if load_balance and self.load_balance_enabled and not preferred_provider:
            pool = set(self.load_balance_pools.get(capability, ()))
            lb_healthy = [name for name in healthy if name in pool]
            if len(lb_healthy) > 1:
                cursor = self._rr_cursors.get(capability, 0) % len(lb_healthy)
                self._rr_cursors[capability] = (cursor + 1) % len(lb_healthy)
                rotated = lb_healthy[cursor:] + lb_healthy[:cursor]
                other_healthy = [name for name in healthy if name not in pool]
                healthy = rotated + other_healthy
        cooling = [name for name in candidates if self.health[name].is_open]
        ordered_candidates = healthy + cooling

        errors: list[str] = []
        for name in ordered_candidates:
            provider = self.providers[name]
            stat = self.health[name]
            stat.total_requests += 1
            try:
                result = await fn(provider)
                stat.success_count += 1
                stat.consecutive_failures = 0
                stat.breaker_trips = 0
                stat.cooldown_until = 0.0
                stat.auth_blocked = False
                stat.last_error = None
                stat.last_success_at = time.monotonic()
                return result
            except UnsupportedProviderError as exc:
                # Input is outside this provider's scope; do not penalize its health.
                stat.total_requests -= 1
                logger.debug(f"Provider {name} does not support this request: {exc}")
                errors.append(f"{name}: {exc}")
            except AuthRequiredError as exc:
                stat.failure_count += 1
                stat.consecutive_failures += 1
                stat.auth_blocked = True
                stat.last_error = str(exc)
                stat.cooldown_until = time.monotonic() + self.cooldown_seconds * 5
                logger.warning(f"Provider {name} auth unavailable, cooling down: {exc}")
                errors.append(f"{name}: {exc}")
            except Exception as exc:
                stat.failure_count += 1
                stat.consecutive_failures += 1
                stat.last_error = str(exc)
                if stat.consecutive_failures >= self.failure_threshold:
                    stat.breaker_trips += 1
                    exponent = min(stat.breaker_trips - 1, 30)
                    backoff = min(
                        self.max_cooldown_seconds,
                        self.cooldown_seconds * (2**exponent),
                    )
                    stat.cooldown_until = time.monotonic() + backoff
                    logger.warning(
                        f"Provider {name} tripped circuit breaker for {backoff:.1f}s "
                        f"(trip #{stat.breaker_trips}): {exc}"
                    )
                else:
                    logger.debug(f"Provider {name} failed ({capability}): {exc}")
                errors.append(f"{name}: {exc}")

        raise ProviderError(f"All providers failed for {capability}: {'; '.join(errors)}")
