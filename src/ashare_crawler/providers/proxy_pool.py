"""Multi-node proxy pool client and Clash/Mihomo subscription manager."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import httpx
import yaml
from loguru import logger

_SHANGHAI_TZ = timezone(timedelta(hours=8))

_RETRYABLE_PROXY_ERRORS: tuple[type[Exception], ...] = (
    httpx.ProxyError,
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ReadTimeout,
    httpx.WriteTimeout,
    httpx.PoolTimeout,
    httpx.RemoteProtocolError,
)

_NON_NODE_NAMES: frozenset[str] = frozenset(
    {"DIRECT", "REJECT", "REJECT-DROP", "COMPATIBLE", "PASS"}
)


def mask_proxy_url(url: str) -> str:
    """Mask embedded credentials and query params in a proxy or controller URL."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return "***"
    if not parts.scheme or not parts.hostname:
        return "***"
    host = parts.hostname
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = f"{host}:{parts.port}" if parts.port is not None else host
    if parts.username or parts.password:
        netloc = f"***@{netloc}"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def _extract_controller_port(controller_url: str) -> int:
    try:
        port = urlsplit(controller_url).port
        if port is not None and 1 <= port <= 65535:
            return port
    except ValueError:
        pass
    return 9090


@dataclass
class ProxySlot:
    """Represents a single proxy endpoint slot with independent health tracking."""

    slot_id: str
    proxy_url: str
    client: httpx.AsyncClient
    node_name: str | None = None
    latency_ms: int | None = None
    active: bool = True
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    consecutive_failures: int = 0
    breaker_trips: int = 0
    cooldown_until: float = 0.0
    last_error: str | None = None
    last_success_at: float | None = None

    @property
    def is_open(self) -> bool:
        """Return True while this slot is cooling down after failures or rate limits."""
        return time.monotonic() < self.cooldown_until

    def record_success(self) -> None:
        self.success_count += 1
        self.consecutive_failures = 0
        self.breaker_trips = 0
        self.cooldown_until = 0.0
        self.last_error = None
        self.last_success_at = time.monotonic()

    def record_failure(
        self,
        error: str,
        *,
        failure_threshold: int,
        cooldown_seconds: float,
        max_cooldown_seconds: float,
        immediate_trip: bool = False,
    ) -> bool:
        """Record a slot failure and return True if the circuit breaker tripped."""
        self.failure_count += 1
        self.consecutive_failures += 1
        self.last_error = error
        if immediate_trip or self.consecutive_failures >= failure_threshold:
            self.breaker_trips += 1
            exponent = min(self.breaker_trips - 1, 30)
            backoff = min(max_cooldown_seconds, cooldown_seconds * (2**exponent))
            self.cooldown_until = time.monotonic() + backoff
            return True
        return False

    def reset_health(self) -> None:
        """Clear circuit-breaker state when a fresh node is bound to this slot."""
        self.consecutive_failures = 0
        self.breaker_trips = 0
        self.cooldown_until = 0.0
        self.last_error = None

    def to_dict(self) -> dict[str, Any]:
        remaining = max(0.0, self.cooldown_until - time.monotonic())
        if not self.active:
            state = "inactive"
        elif self.is_open:
            state = "open_cooldown"
        else:
            state = "healthy"
        return {
            "slot_id": self.slot_id,
            "proxy": mask_proxy_url(self.proxy_url),
            "node_name": self.node_name,
            "latency_ms": self.latency_ms,
            "active": self.active,
            "state": state,
            "cooldown_remaining_sec": round(remaining, 1),
            "total_requests": self.total_requests,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "consecutive_failures": self.consecutive_failures,
            "last_error": self.last_error,
        }


class ProxyPoolClient:
    """Async HTTP client facade distributing requests concurrently across proxy slots."""

    def __init__(
        self,
        direct_client: httpx.AsyncClient,
        *,
        mode: str = "disabled",
        proxy_urls: list[str] | None = None,
        proxy_providers: frozenset[str] = frozenset(),
        timeout: float = 15.0,
        fallback_direct: bool = True,
        max_retries: int = 2,
        failure_threshold: int = 2,
        cooldown_seconds: float = 60.0,
        max_cooldown_seconds: float = 600.0,
        client_factory: Callable[[str], httpx.AsyncClient] | None = None,
        on_slot_tripped: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self.direct_client = direct_client
        self.mode = mode
        self.proxy_providers = proxy_providers
        self.timeout = timeout
        self.fallback_direct = fallback_direct
        self.max_retries = max(0, max_retries)
        self.failure_threshold = max(1, failure_threshold)
        self.cooldown_seconds = max(1.0, cooldown_seconds)
        self.max_cooldown_seconds = max(self.cooldown_seconds, max_cooldown_seconds)
        self._client_factory = client_factory or self._default_client_factory
        self._on_slot_tripped = on_slot_tripped

        self._slots: list[ProxySlot] = []
        self._cursor: int = 0
        self.direct_fallback_count: int = 0
        self._bg_tasks: set[asyncio.Task[Any]] = set()

        for idx, url in enumerate(proxy_urls or ()):
            self._slots.append(
                ProxySlot(
                    slot_id=f"proxy-{idx}",
                    proxy_url=url,
                    client=self._client_factory(url),
                    active=True,
                )
            )

    def _default_client_factory(self, proxy_url: str) -> httpx.AsyncClient:
        limits = httpx.Limits(
            max_connections=8,
            max_keepalive_connections=4,
            keepalive_expiry=30.0,
        )
        return httpx.AsyncClient(
            timeout=self.timeout,
            proxy=proxy_url,
            follow_redirects=True,
            limits=limits,
            trust_env=False,
        )

    def set_on_slot_tripped(
        self, callback: Callable[[str], Awaitable[None]] | None
    ) -> None:
        self._on_slot_tripped = callback

    @property
    def slots(self) -> list[ProxySlot]:
        return list(self._slots)

    def get_slot(self, slot_id: str) -> ProxySlot | None:
        for slot in self._slots:
            if slot.slot_id == slot_id:
                return slot
        return None

    async def sync_slots(
        self,
        slot_specs: list[tuple[str, str]],
        *,
        default_active: bool = False,
    ) -> None:
        """Dynamically reconcile proxy slots to match ``[(slot_id, proxy_url), ...]``.

        Preserves existing clients and stats for unchanged ``(slot_id, proxy_url)`` pairs,
        creates new clients for newly added slots, and closes removed slot clients.
        """
        existing_by_key = {(s.slot_id, s.proxy_url): s for s in self._slots}
        new_slots: list[ProxySlot] = []
        kept_keys: set[tuple[str, str]] = set()

        for slot_id, proxy_url in slot_specs:
            key = (slot_id, proxy_url)
            existing = existing_by_key.get(key)
            if existing is not None:
                new_slots.append(existing)
                kept_keys.add(key)
            else:
                new_slots.append(
                    ProxySlot(
                        slot_id=slot_id,
                        proxy_url=proxy_url,
                        client=self._client_factory(proxy_url),
                        active=default_active,
                    )
                )

        removed = [s for key, s in existing_by_key.items() if key not in kept_keys]
        self._slots = new_slots

        for slot in removed:
            try:
                await slot.client.aclose()
            except Exception as exc:
                logger.warning(f"Failed closing removed proxy slot {slot.slot_id}: {exc}")

    def _pick_slot(self, tried_ids: set[str]) -> ProxySlot | None:
        slots = list(self._slots)
        total = len(slots)
        if total == 0:
            return None
        start = self._cursor % total
        self._cursor = (self._cursor + 1) % total
        for offset in range(total):
            candidate = slots[(start + offset) % total]
            if candidate.active and not candidate.is_open and candidate.slot_id not in tried_ids:
                return candidate
        return None

    def _has_untried_healthy_slot(self, tried_ids: set[str]) -> bool:
        return any(
            s.active and not s.is_open and s.slot_id not in tried_ids
            for s in self._slots
        )

    def _schedule_slot_tripped(self, slot_id: str) -> None:
        if self._on_slot_tripped is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        callback = self._on_slot_tripped

        async def _runner() -> None:
            try:
                await callback(slot_id)
            except Exception as exc:
                logger.warning(f"on_slot_tripped handler failed for {slot_id}: {exc}")

        task = loop.create_task(_runner())
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return await self.request("GET", url, **kwargs)

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        if self.mode == "disabled":
            return await self.direct_client.request(method, url, **kwargs)

        tried_ids: set[str] = set()
        attempts = 1 + self.max_retries
        last_exc: Exception | None = None
        last_response: httpx.Response | None = None
        first_forbidden_slot: ProxySlot | None = None
        forbidden_retries = 0

        for attempt in range(attempts):
            slot = self._pick_slot(tried_ids)
            if slot is None:
                if last_response is not None:
                    return last_response
                if self.fallback_direct:
                    self.direct_fallback_count += 1
                    logger.debug(
                        f"No healthy proxy slot available for {method} {url}; falling back to direct"
                    )
                    return await self.direct_client.request(method, url, **kwargs)
                if last_exc is not None:
                    raise last_exc
                raise httpx.ProxyError("All proxy slots are unavailable or in cooldown")

            tried_ids.add(slot.slot_id)
            slot.total_requests += 1

            try:
                resp = await slot.client.request(method, url, **kwargs)
            except _RETRYABLE_PROXY_ERRORS as exc:
                error_msg = f"{type(exc).__name__}: {exc}"
                tripped = slot.record_failure(
                    error_msg,
                    failure_threshold=self.failure_threshold,
                    cooldown_seconds=self.cooldown_seconds,
                    max_cooldown_seconds=self.max_cooldown_seconds,
                )
                if tripped:
                    logger.warning(
                        f"Proxy slot {slot.slot_id} ({slot.node_name or mask_proxy_url(slot.proxy_url)}) "
                        f"tripped circuit breaker: {error_msg}"
                    )
                    self._schedule_slot_tripped(slot.slot_id)
                else:
                    logger.debug(
                        f"Proxy slot {slot.slot_id} failed ({attempt + 1}/{attempts}): {error_msg}"
                    )
                last_exc = exc
                continue

            if resp.status_code == 429:
                tripped = slot.record_failure(
                    "HTTP 429 Too Many Requests",
                    failure_threshold=self.failure_threshold,
                    cooldown_seconds=self.cooldown_seconds,
                    max_cooldown_seconds=self.max_cooldown_seconds,
                    immediate_trip=True,
                )
                if tripped:
                    logger.warning(
                        f"Proxy slot {slot.slot_id} ({slot.node_name or mask_proxy_url(slot.proxy_url)}) "
                        f"rate-limited (429), cooling down"
                    )
                    self._schedule_slot_tripped(slot.slot_id)
                if attempt < attempts - 1 and self._has_untried_healthy_slot(tried_ids):
                    await resp.aclose()
                    last_response = None
                    continue
                return resp

            if resp.status_code == 403:
                # Retry once on another distinct node to distinguish per-IP WAF blocks
                # from provider-wide auth/cookie failures (e.g., Xueqiu / THS missing cookie).
                if (
                    forbidden_retries == 0
                    and attempt < attempts - 1
                    and self._has_untried_healthy_slot(tried_ids)
                ):
                    first_forbidden_slot = slot
                    forbidden_retries += 1
                    await resp.aclose()
                    last_response = None
                    continue
                return resp

            if first_forbidden_slot is not None:
                # A second distinct node succeeded after the first returned 403 -> first IP is blocked.
                tripped = first_forbidden_slot.record_failure(
                    "HTTP 403 blocked on node (another node succeeded)",
                    failure_threshold=self.failure_threshold,
                    cooldown_seconds=self.cooldown_seconds,
                    max_cooldown_seconds=self.max_cooldown_seconds,
                    immediate_trip=True,
                )
                if tripped:
                    logger.warning(
                        f"Proxy slot {first_forbidden_slot.slot_id} "
                        f"({first_forbidden_slot.node_name or mask_proxy_url(first_forbidden_slot.proxy_url)}) "
                        "returned 403 while another node succeeded, cooling down"
                    )
                    self._schedule_slot_tripped(first_forbidden_slot.slot_id)

            slot.record_success()
            return resp

        if last_response is not None:
            return last_response
        if self.fallback_direct:
            self.direct_fallback_count += 1
            logger.debug(
                f"Proxy retries exhausted for {method} {url}; falling back to direct"
            )
            return await self.direct_client.request(method, url, **kwargs)
        if last_exc is not None:
            raise last_exc
        raise httpx.ProxyError("All proxy retries exhausted")

    def get_status(self) -> dict[str, Any]:
        slots = list(self._slots)
        active_slots = [s for s in slots if s.active]
        healthy_slots = [s for s in active_slots if not s.is_open]
        return {
            "mode": self.mode,
            "fallback_direct": self.fallback_direct,
            "proxy_providers": sorted(self.proxy_providers),
            "total_slots": len(slots),
            "active_slots": len(active_slots),
            "healthy_slots": len(healthy_slots),
            "direct_fallback_count": self.direct_fallback_count,
            "slots": [s.to_dict() for s in slots],
        }

    async def aclose(self) -> None:
        """Close all managed proxy slot clients (direct_client is closed by the caller)."""
        tasks = list(self._bg_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._bg_tasks.clear()

        for slot in list(self._slots):
            try:
                await slot.client.aclose()
            except Exception as exc:
                logger.warning(f"Failed closing proxy slot {slot.slot_id}: {exc}")


class ClashSubscriptionManager:
    """Manages a Clash/Mihomo core via its External Controller API for multi-node proxying.

    Supports dynamic slot expansion: discovers healthy nodes from the subscription first,
    then provisions ``min(healthy_nodes, max_slots)`` (or ``min(healthy_nodes, slot_count, max_slots)``
    when ``slot_count > 0``) independent Mihomo listener ports so concurrent requests fan out
    simultaneously across distinct proxy nodes.
    """

    PROVIDER_NAME = "sub"

    def __init__(
        self,
        proxy_pool: ProxyPoolClient,
        *,
        sub_url: str,
        controller_url: str = "http://mihomo:9090",
        secret: str = "",
        proxy_host: str = "mihomo",
        base_port: int = 10000,
        slot_count: int = 0,
        max_slots: int = 128,
        node_filter: str = "",
        node_exclude_filter: str = "",
        sub_update_interval: int = 3600,
        health_check_url: str = "https://www.gstatic.com/generate_204",
        startup_wait_seconds: float = 15.0,
        retry_interval_seconds: float = 30.0,
        controller_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.proxy_pool = proxy_pool
        self.sub_url = sub_url
        self.controller_url = controller_url.rstrip("/")
        self.secret = secret
        self.proxy_host = proxy_host
        self.base_port = base_port
        self.slot_count = max(0, slot_count)
        self.max_slots = max(1, max_slots)
        self.node_filter = node_filter
        self.node_exclude_filter = node_exclude_filter
        self.sub_update_interval = max(60, sub_update_interval)
        self.health_check_url = health_check_url
        self.startup_wait_seconds = max(0.0, startup_wait_seconds)
        self.retry_interval_seconds = max(1.0, retry_interval_seconds)

        headers: dict[str, str] = {}
        if self.secret:
            headers["Authorization"] = f"Bearer {self.secret}"
        self._owns_controller_client = controller_client is None
        self._controller = controller_client or httpx.AsyncClient(
            base_url=self.controller_url,
            headers=headers,
            timeout=httpx.Timeout(30.0, connect=5.0),
            trust_env=False,
        )

        self._refresh_lock = asyncio.Lock()
        self._swap_lock = asyncio.Lock()
        self._refresh_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

        self._initialized: bool = False
        self._provisioned_slots: int = 0
        self._available_nodes: int = 0
        self._spare_nodes: list[tuple[str, int | None]] = []
        self._last_refresh_at: str | None = None
        self._last_error: str | None = None

        self.proxy_pool.set_on_slot_tripped(self._handle_slot_tripped)

    def build_mihomo_config(self, slot_count: int) -> str:
        """Build a Mihomo YAML config with ``slot_count`` independent mixed listeners."""
        ctl_port = _extract_controller_port(self.controller_url)
        provider_cfg: dict[str, Any] = {
            "type": "http",
            "url": self.sub_url,
            "path": "./providers/sub.yaml",
            "interval": self.sub_update_interval,
            "health-check": {
                "enable": True,
                "url": self.health_check_url,
                "interval": 300,
                "timeout": 3000,
                "lazy": False,
            },
        }
        if self.node_filter:
            provider_cfg["filter"] = self.node_filter
        if self.node_exclude_filter:
            provider_cfg["exclude-filter"] = self.node_exclude_filter

        proxy_groups: list[dict[str, Any]] = []
        listeners: list[dict[str, Any]] = []
        for idx in range(max(0, slot_count)):
            group_name = f"slot-{idx}"
            proxy_groups.append(
                {
                    "name": group_name,
                    "type": "select",
                    "use": [self.PROVIDER_NAME],
                    "proxies": ["DIRECT"],
                }
            )
            listeners.append(
                {
                    "name": f"listener-{idx}",
                    "type": "mixed",
                    "listen": "0.0.0.0",
                    "port": self.base_port + idx,
                    "proxy": group_name,
                }
            )

        config: dict[str, Any] = {
            "mode": "rule",
            "allow-lan": True,
            "bind-address": "*",
            "log-level": "warning",
            "external-controller": f"0.0.0.0:{ctl_port}",
            "proxy-providers": {
                self.PROVIDER_NAME: provider_cfg,
            },
            "proxy-groups": proxy_groups,
            "listeners": listeners,
            "rules": ["MATCH,DIRECT"],
        }
        if self.secret:
            config["secret"] = self.secret

        return yaml.safe_dump(config, allow_unicode=True, sort_keys=False)

    async def _wait_for_controller(self) -> bool:
        deadline = time.monotonic() + self.startup_wait_seconds
        while True:
            try:
                resp = await self._controller.get("/version")
                if resp.status_code == 200:
                    return True
            except httpx.HTTPError:
                pass
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.5)

    async def _push_config(self, slot_count: int) -> None:
        payload = self.build_mihomo_config(slot_count)
        resp = await self._controller.put(
            "/configs",
            params={"force": "true"},
            json={"payload": payload},
        )
        resp.raise_for_status()

    async def _fetch_provider_nodes(self) -> list[tuple[str, int | None]]:
        """Query Mihomo's proxy provider and return prioritized ``(node_name, latency_ms)`` list."""
        resp = await self._controller.get(f"/providers/proxies/{self.PROVIDER_NAME}")
        resp.raise_for_status()
        data = resp.json()
        raw_proxies = data.get("proxies") or []

        healthy_with_delay: list[tuple[str, int]] = []
        alive_no_delay: list[tuple[str, None]] = []
        seen: set[str] = set()

        for item in raw_proxies:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name or name in _NON_NODE_NAMES or name in seen:
                continue
            seen.add(name)

            alive = item.get("alive")
            history = item.get("history") or []
            delay_ms: int | None = None
            for entry in reversed(history):
                if isinstance(entry, dict):
                    raw_delay = entry.get("delay")
                    if isinstance(raw_delay, (int, float)) and raw_delay > 0:
                        delay_ms = int(raw_delay)
                        break

            if alive is True and delay_ms is not None:
                healthy_with_delay.append((name, delay_ms))
            elif alive is not False:
                alive_no_delay.append((name, None))

        if healthy_with_delay:
            healthy_with_delay.sort(key=lambda pair: pair[1])
            return [(name, delay) for name, delay in healthy_with_delay]
        return list(alive_no_delay)

    def _compute_target_slots(self, available_count: int) -> int:
        if available_count <= 0:
            return 0
        if self.slot_count == 0:
            return min(available_count, self.max_slots)
        return min(available_count, self.slot_count, self.max_slots)

    async def _select_slot_node(self, slot_id: str, node_name: str) -> None:
        encoded_group = quote(slot_id, safe="")
        resp = await self._controller.put(
            f"/proxies/{encoded_group}",
            json={"name": node_name},
        )
        resp.raise_for_status()

    async def refresh(self, *, force_reload: bool = False) -> dict[str, Any]:
        """Synchronize subscription nodes from Mihomo and dynamically scale/bind proxy slots."""
        async with self._refresh_lock:
            try:
                needs_bootstrap = force_reload or not self._initialized
                if not needs_bootstrap:
                    probe = await self._controller.get(
                        f"/providers/proxies/{self.PROVIDER_NAME}"
                    )
                    if probe.status_code == 404:
                        needs_bootstrap = True
                        self._provisioned_slots = 0

                if needs_bootstrap:
                    await self._push_config(self._provisioned_slots)

                # On initial startup (not forced), reuse cached subscription nodes loaded
                # from Mihomo's persistent volume when available so deploys/restarts do not
                # hammer the upstream subscription endpoint and trigger rate limits.
                cached_nodes: list[tuple[str, int | None]] = []
                if not force_reload and not self._initialized:
                    cached_nodes = await self._fetch_provider_nodes()

                if cached_nodes:
                    logger.info(
                        f"Reusing {len(cached_nodes)} cached Mihomo subscription nodes "
                        "(skipping immediate upstream pull)"
                    )
                else:
                    # Update subscription from upstream; if upstream returns a transient
                    # error (e.g. 503/400 rate limit) while cached nodes already exist in
                    # Mihomo, keep serving the cached nodes instead of dropping all slots.
                    try:
                        update_resp = await self._controller.put(
                            f"/providers/proxies/{self.PROVIDER_NAME}"
                        )
                        update_resp.raise_for_status()
                    except httpx.HTTPError as exc:
                        fallback_nodes = await self._fetch_provider_nodes()
                        if fallback_nodes:
                            logger.warning(
                                f"Mihomo upstream subscription pull failed ({exc}); "
                                f"falling back to {len(fallback_nodes)} cached nodes"
                            )
                        else:
                            raise

                try:
                    hc_resp = await self._controller.get(
                        f"/providers/proxies/{self.PROVIDER_NAME}/healthcheck",
                        timeout=90.0,
                    )
                    if hc_resp.status_code >= 400:
                        logger.warning(
                            f"Mihomo provider healthcheck returned HTTP {hc_resp.status_code}"
                        )
                except httpx.HTTPError as exc:
                    logger.warning(f"Mihomo provider healthcheck failed (continuing): {exc}")

                nodes = await self._fetch_provider_nodes()
                target_slots = self._compute_target_slots(len(nodes))

                if target_slots > self._provisioned_slots:
                    logger.info(
                        f"Expanding Mihomo proxy slots from {self._provisioned_slots} to {target_slots} "
                        f"(available nodes={len(nodes)})"
                    )
                    await self._push_config(target_slots)
                    self._provisioned_slots = target_slots
                    # Ensure provider cache is loaded after config reload, while preserving
                    # the health-checked node list and measured latencies (PUT /configs clears
                    # Mihomo's in-memory delay history until the next healthcheck cycle).
                    post_nodes = await self._fetch_provider_nodes()
                    if not post_nodes:
                        await self._controller.put(f"/providers/proxies/{self.PROVIDER_NAME}")
                        post_nodes = await self._fetch_provider_nodes()
                    if post_nodes:
                        post_names = {name for name, _ in post_nodes}
                        preserved = [(n, d) for n, d in nodes if n in post_names]
                        if preserved:
                            nodes = preserved
                        else:
                            nodes = post_nodes
                        target_slots = min(
                            self._compute_target_slots(len(nodes)),
                            self._provisioned_slots,
                        )

                slot_specs = [
                    (f"slot-{idx}", f"http://{self.proxy_host}:{self.base_port + idx}")
                    for idx in range(self._provisioned_slots)
                ]
                await self.proxy_pool.sync_slots(slot_specs, default_active=False)

                assigned = nodes[:target_slots]
                spares = nodes[target_slots:]

                active_count = 0
                for idx in range(self._provisioned_slots):
                    slot_id = f"slot-{idx}"
                    slot = self.proxy_pool.get_slot(slot_id)
                    if slot is None:
                        continue
                    if idx < len(assigned):
                        node_name, latency_ms = assigned[idx]
                        try:
                            await self._select_slot_node(slot_id, node_name)
                        except httpx.HTTPError as exc:
                            logger.warning(
                                f"Failed binding node {node_name!r} to {slot_id}: {exc}"
                            )
                            slot.active = False
                            slot.node_name = None
                            slot.latency_ms = None
                            continue
                        changed = slot.node_name != node_name
                        slot.node_name = node_name
                        slot.latency_ms = latency_ms
                        slot.active = True
                        if changed:
                            slot.reset_health()
                        active_count += 1
                    else:
                        slot.active = False
                        slot.node_name = None
                        slot.latency_ms = None

                self._available_nodes = len(nodes)
                self._spare_nodes = list(spares)
                self._initialized = True
                self._last_refresh_at = datetime.now(tz=_SHANGHAI_TZ).isoformat()
                self._last_error = None

                logger.info(
                    f"Clash proxy pool refreshed: active_slots={active_count}, "
                    f"provisioned_slots={self._provisioned_slots}, "
                    f"available_nodes={self._available_nodes}, spare_nodes={len(self._spare_nodes)}"
                )
            except Exception as exc:
                self._last_error = f"{type(exc).__name__}: {exc}"
                logger.warning(f"Clash subscription refresh failed: {self._last_error}")
                raise

        return self.get_status()

    async def _handle_slot_tripped(self, slot_id: str) -> None:
        await self.swap_slot_node(slot_id)

    async def swap_slot_node(self, slot_id: str) -> bool:
        """Hot-swap a tripped slot to an unused healthy spare node if available."""
        async with self._swap_lock:
            slot = self.proxy_pool.get_slot(slot_id)
            if slot is None or not slot.active or not self._spare_nodes:
                return False

            in_use = {s.node_name for s in self.proxy_pool.slots if s.active and s.node_name}
            chosen_idx: int | None = None
            for idx, (candidate_name, _) in enumerate(self._spare_nodes):
                if candidate_name not in in_use:
                    chosen_idx = idx
                    break
            if chosen_idx is None:
                return False

            spare_name, spare_delay = self._spare_nodes.pop(chosen_idx)
            old_name = slot.node_name
            try:
                await self._select_slot_node(slot_id, spare_name)
            except httpx.HTTPError as exc:
                logger.warning(
                    f"Failed hot-swapping {slot_id} from {old_name!r} to {spare_name!r}: {exc}"
                )
                return False

            slot.node_name = spare_name
            slot.latency_ms = spare_delay
            slot.reset_health()
            logger.info(
                f"Hot-swapped tripped proxy slot {slot_id}: {old_name!r} -> {spare_name!r} "
                f"(remaining spares={len(self._spare_nodes)})"
            )
            return True

    async def start(self) -> None:
        """Start background initialization and periodic refresh loop without blocking app startup."""
        self._stop_event.clear()
        if self._refresh_task is None or self._refresh_task.done():
            self._refresh_task = asyncio.create_task(self._startup_and_refresh_loop())

    async def _startup_and_refresh_loop(self) -> None:
        ready = await self._wait_for_controller()
        if ready:
            try:
                await self.refresh(force_reload=True)
            except (httpx.HTTPError, ValueError, yaml.YAMLError) as exc:
                # Recoverable failures: controller unreachable or returning an HTTP
                # error status (httpx.HTTPError), a non-JSON controller body
                # (ValueError), or a config that cannot be serialized (yaml.YAMLError).
                # Log it here so every swallowed failure leaves a trace with its
                # exception, not only the latest get_status()["last_error"];
                # _refresh_loop keeps retrying. Any other error is unexpected and
                # propagates instead of being swallowed silently.
                controller_url = mask_proxy_url(self.controller_url)
                logger.opt(exception=exc).warning(
                    f"Startup Mihomo subscription refresh failed at {controller_url} "
                    f"(recoverable, will retry in background): {exc!r}"
                )
        else:
            self._last_error = f"Mihomo controller unreachable at {mask_proxy_url(self.controller_url)}"
            logger.warning(
                f"{self._last_error}; will keep retrying in background "
                f"(fallback_direct={self.proxy_pool.fallback_direct})"
            )

        await self._refresh_loop()

    async def _refresh_loop(self) -> None:
        while not self._stop_event.is_set():
            wait_sec = (
                self.sub_update_interval
                if self._initialized
                else self.retry_interval_seconds
            )
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=wait_sec)
                break
            except TimeoutError:
                pass
            try:
                await self.refresh(force_reload=not self._initialized)
            except (httpx.HTTPError, ValueError, yaml.YAMLError) as exc:
                # Recoverable: controller unreachable, HTTP error status, or a
                # non-JSON controller body. Log it here so every swallowed failure
                # leaves a trace with its exception, not only the latest
                # get_status()["last_error"]; the loop keeps retrying.
                controller_url = mask_proxy_url(self.controller_url)
                logger.opt(exception=exc).warning(
                    f"Periodic Mihomo subscription refresh failed at {controller_url} "
                    f"(recoverable, next retry in {wait_sec}s): {exc!r}"
                )

    async def stop(self) -> None:
        """Stop background refresh loop and close controller client."""
        self._stop_event.set()
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
            self._refresh_task = None
        if self._owns_controller_client:
            await self._controller.aclose()

    def get_status(self) -> dict[str, Any]:
        return {
            "controller_url": mask_proxy_url(self.controller_url),
            "configured": bool(self.sub_url),
            "initialized": self._initialized,
            "auto_scale": self.slot_count == 0,
            "configured_slot_count": self.slot_count,
            "max_slots": self.max_slots,
            "provisioned_slots": self._provisioned_slots,
            "available_nodes": self._available_nodes,
            "spare_nodes": len(self._spare_nodes),
            "last_refresh_at": self._last_refresh_at,
            "last_error": self._last_error,
        }
