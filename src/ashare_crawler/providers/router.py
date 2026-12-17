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


@dataclass
class ProviderHealth:
    """Tracks runtime health, circuit-breaker state, and request stats."""

    name: str
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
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
        "stock_list": ["eastmoney", "sina", "exchange", "baostock"],
        "kline": ["eastmoney", "tencent", "sina", "baostock", "exchange"],
        "realtime": ["sina", "tencent", "eastmoney", "xueqiu", "exchange"],
        "adj_factor": ["eastmoney", "baostock"],
        "boards": ["eastmoney", "sina", "ths"],
        "board_members": ["eastmoney", "sina"],
        "board_kline": ["eastmoney"],
        "heat_rank": ["xueqiu", "eastmoney"],
    }

    def __init__(
        self,
        providers: dict[str, BaseProvider],
        priorities: dict[str, list[str]] | None = None,
        failure_threshold: int = 3,
        cooldown_seconds: float = 60.0,
    ) -> None:
        self.providers = providers
        self.priorities = priorities or dict(self.DEFAULT_PRIORITIES)
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.health: dict[str, ProviderHealth] = {
            name: ProviderHealth(name=name) for name in providers
        }

    def get_status(self) -> list[dict[str, Any]]:
        """Return health status of all registered providers."""
        return [
            {
                **self.health[name].to_dict(),
                "capabilities": {
                    "stock_list": p.capabilities.stock_list,
                    "kline": p.capabilities.kline,
                    "realtime": p.capabilities.realtime,
                    "adj_factor": p.capabilities.adj_factor,
                    "boards": p.capabilities.boards,
                    "board_members": p.capabilities.board_members,
                    "board_kline": p.capabilities.board_kline,
                    "heat_rank": p.capabilities.heat_rank,
                },
            }
            for name, p in self.providers.items()
        ]

    async def execute(
        self,
        capability: str,
        fn: Callable[[BaseProvider], Awaitable[T]],
        preferred_provider: str | None = None,
    ) -> T:
        """Execute an operation against the first healthy provider that succeeds."""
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

        # Prefer healthy providers first; fall back to cooling-down ones if all healthy fail
        healthy = [name for name in candidates if not self.health[name].is_open]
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
                stat.cooldown_until = 0.0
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
                stat.last_error = str(exc)
                stat.cooldown_until = time.monotonic() + self.cooldown_seconds * 5
                logger.warning(f"Provider {name} auth unavailable, cooling down: {exc}")
                errors.append(f"{name}: {exc}")
            except Exception as exc:
                stat.failure_count += 1
                stat.consecutive_failures += 1
                stat.last_error = str(exc)
                if stat.consecutive_failures >= self.failure_threshold:
                    stat.cooldown_until = time.monotonic() + self.cooldown_seconds
                    logger.warning(
                        f"Provider {name} tripped circuit breaker for {self.cooldown_seconds}s: {exc}"
                    )
                else:
                    logger.debug(f"Provider {name} failed ({capability}): {exc}")
                errors.append(f"{name}: {exc}")

        raise ProviderError(f"All providers failed for {capability}: {'; '.join(errors)}")
