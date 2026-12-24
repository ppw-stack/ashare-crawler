"""Tests for ProxyPoolClient and ClashSubscriptionManager."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
import yaml

from ashare_crawler.providers.proxy_pool import (
    ClashSubscriptionManager,
    ProxyPoolClient,
    mask_proxy_url,
)


def _make_mock_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def test_mask_proxy_url_hides_credentials_and_query():
    # Placeholder credentials are generated at runtime so no credential literal lives in source.
    user, password, token = (f"{prefix}-{uuid.uuid4().hex}" for prefix in ("user", "pw", "tok"))
    masked = mask_proxy_url(f"http://{user}:{password}@proxy.example.com:8080/path?token={token}")
    assert masked == "http://***@proxy.example.com:8080/path"
    assert user not in masked
    assert password not in masked
    assert token not in masked
    assert mask_proxy_url("socks5://127.0.0.1:1080") == "socks5://127.0.0.1:1080"
    assert mask_proxy_url("http://mihomo:9090") == "http://mihomo:9090"
    assert mask_proxy_url("not-a-url") == "***"


@pytest.mark.asyncio
async def test_proxy_pool_distributes_concurrent_requests_across_multiple_nodes():
    hits: dict[str, int] = {}

    def factory(proxy_url: str) -> httpx.AsyncClient:
        hits[proxy_url] = 0

        async def handler(request: httpx.Request) -> httpx.Response:
            hits[proxy_url] += 1
            await asyncio.sleep(0.01)
            return httpx.Response(200, json={"via": proxy_url})

        return _make_mock_client(handler)

    direct = _make_mock_client(lambda req: httpx.Response(200, json={"via": "direct"}))
    pool = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=[
            "http://mihomo:10000",
            "http://mihomo:10001",
            "http://mihomo:10002",
            "http://mihomo:10003",
        ],
        client_factory=factory,
    )
    try:
        responses = await asyncio.gather(
            *(pool.get(f"https://example.com/item/{i}") for i in range(12))
        )
        assert all(r.status_code == 200 for r in responses)
        assert hits == {
            "http://mihomo:10000": 3,
            "http://mihomo:10001": 3,
            "http://mihomo:10002": 3,
            "http://mihomo:10003": 3,
        }
        status = pool.get_status()
        assert status["mode"] == "pool"
        assert status["active_slots"] == 4
        assert status["healthy_slots"] == 4
        assert status["direct_fallback_count"] == 0
    finally:
        await pool.aclose()
        await direct.aclose()


@pytest.mark.asyncio
async def test_proxy_pool_429_cools_down_slot_triggers_callback_and_retries():
    tripped: list[str] = []

    async def on_tripped(slot_id: str) -> None:
        tripped.append(slot_id)

    def factory(proxy_url: str) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            if proxy_url.endswith(":10000"):
                return httpx.Response(429, text="rate limited")
            return httpx.Response(200, json={"ok": True, "via": proxy_url})

        return _make_mock_client(handler)

    direct = _make_mock_client(lambda req: httpx.Response(200, json={"via": "direct"}))
    pool = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=["http://mihomo:10000", "http://mihomo:10001"],
        max_retries=2,
        cooldown_seconds=60.0,
        client_factory=factory,
        on_slot_tripped=on_tripped,
    )
    try:
        resp = await pool.get("https://example.com/data")
        assert resp.status_code == 200
        assert resp.json()["via"] == "http://mihomo:10001"
        await asyncio.sleep(0)  # let background on_slot_tripped task run
        assert tripped == ["proxy-0"]
        slot0 = pool.get_slot("proxy-0")
        assert slot0 is not None
        assert slot0.is_open is True
        assert slot0.failure_count == 1
    finally:
        await pool.aclose()
        await direct.aclose()


@pytest.mark.asyncio
async def test_proxy_pool_403_distinguishes_auth_failure_from_single_ip_block():
    # Case 1: Both nodes return 403 (e.g. invalid cookie) -> returns 403 and does NOT trip slots.
    def all_403_factory(proxy_url: str) -> httpx.AsyncClient:
        return _make_mock_client(lambda req: httpx.Response(403, text="bad cookie"))

    direct = _make_mock_client(lambda req: httpx.Response(200))
    pool_auth = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=["http://mihomo:10000", "http://mihomo:10001", "http://mihomo:10002"],
        max_retries=2,
        client_factory=all_403_factory,
    )
    try:
        resp = await pool_auth.get("https://example.com/private")
        assert resp.status_code == 403
        # Only 2 nodes were tried (original + 1 retry), and neither was cooled down.
        total_attempts = sum(s.total_requests for s in pool_auth.slots)
        assert total_attempts == 2
        assert all(not s.is_open for s in pool_auth.slots)
    finally:
        await pool_auth.aclose()

    # Case 2: Only slot-0 returns 403 while slot-1 returns 200 -> slot-0 is cooled down as WAF-blocked.
    def single_ip_403_factory(proxy_url: str) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            if proxy_url.endswith(":10000"):
                return httpx.Response(403, text="waf blocked")
            return httpx.Response(200, json={"via": proxy_url})

        return _make_mock_client(handler)

    pool_waf = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=["http://mihomo:10000", "http://mihomo:10001"],
        max_retries=2,
        client_factory=single_ip_403_factory,
    )
    try:
        resp = await pool_waf.get("https://example.com/public")
        assert resp.status_code == 200
        assert resp.json()["via"] == "http://mihomo:10001"
        slot0 = pool_waf.get_slot("proxy-0")
        slot1 = pool_waf.get_slot("proxy-1")
        assert slot0 is not None and slot0.is_open is True
        assert slot1 is not None and slot1.is_open is False
    finally:
        await pool_waf.aclose()
        await direct.aclose()


@pytest.mark.asyncio
async def test_proxy_pool_transport_error_fallback_direct_and_strict_mode():
    def broken_factory(proxy_url: str) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError(f"cannot reach {proxy_url}")

        return _make_mock_client(handler)

    direct = _make_mock_client(lambda req: httpx.Response(200, json={"via": "direct"}))

    # fallback_direct=True -> falls back to direct client
    pool_fallback = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=["http://mihomo:10000", "http://mihomo:10001"],
        fallback_direct=True,
        max_retries=2,
        failure_threshold=1,
        client_factory=broken_factory,
    )
    try:
        resp = await pool_fallback.get("https://example.com/data")
        assert resp.status_code == 200
        assert resp.json()["via"] == "direct"
        assert pool_fallback.direct_fallback_count == 1
        assert all(s.is_open for s in pool_fallback.slots)
    finally:
        await pool_fallback.aclose()

    # fallback_direct=False -> raises error instead of leaking direct IP
    pool_strict = ProxyPoolClient(
        direct_client=direct,
        mode="pool",
        proxy_urls=["http://mihomo:10000"],
        fallback_direct=False,
        max_retries=1,
        failure_threshold=1,
        client_factory=broken_factory,
    )
    try:
        with pytest.raises(httpx.ConnectError):
            await pool_strict.get("https://example.com/data")
        # Subsequent call when all slots are open raises ProxyError
        with pytest.raises(httpx.ProxyError):
            await pool_strict.get("https://example.com/data")
        assert pool_strict.direct_fallback_count == 0
    finally:
        await pool_strict.aclose()
        await direct.aclose()


class _FakeMihomoController:
    """In-memory mock of Mihomo External Controller REST API."""

    def __init__(self, nodes: list[dict[str, Any]]) -> None:
        self.nodes = nodes
        self.pushed_configs: list[dict[str, Any]] = []
        self.selected: dict[str, str] = {}
        self.provider_updates = 0
        self.healthchecks = 0
        self.has_config = False

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/version":
            return httpx.Response(200, json={"version": "v1.19.0"})

        if request.method == "PUT" and path == "/configs":
            body = request.read().decode("utf-8")
            import json

            data = json.loads(body)
            parsed = yaml.safe_load(data["payload"])
            self.pushed_configs.append(parsed)
            self.has_config = True
            # Simulate real Mihomo behavior: PUT /configs clears in-memory healthcheck history
            # and leaves all provider proxies untested until the next /healthcheck call.
            self._history_cleared = True
            return httpx.Response(204)

        if request.method == "PUT" and path == "/providers/proxies/sub":
            if not self.has_config:
                return httpx.Response(404)
            self.provider_updates += 1
            return httpx.Response(204)

        if request.method == "GET" and path == "/providers/proxies/sub/healthcheck":
            if not self.has_config:
                return httpx.Response(404)
            self.healthchecks += 1
            self._history_cleared = False
            return httpx.Response(204)

        if request.method == "GET" and path == "/providers/proxies/sub":
            if not self.has_config:
                return httpx.Response(404)
            if getattr(self, "_history_cleared", False):
                untested = [
                    {"name": n["name"], "alive": True, "history": []}
                    for n in self.nodes
                ]
                return httpx.Response(200, json={"name": "sub", "proxies": untested})
            return httpx.Response(200, json={"name": "sub", "proxies": self.nodes})

        if request.method == "PUT" and path.startswith("/proxies/"):
            import json

            group_name = unquote(path.removeprefix("/proxies/"))
            node_name = json.loads(request.read().decode("utf-8"))["name"]
            self.selected[group_name] = node_name
            return httpx.Response(204)

        return httpx.Response(404, text=f"unhandled {request.method} {path}")


@pytest.mark.asyncio
async def test_clash_manager_dynamic_scaling_expansion_shrink_and_hot_swap():
    initial_nodes = [
        {"name": f"香港 {i:02d}", "alive": True, "history": [{"delay": 40 + i}]}
        for i in range(24)
    ] + [
        {"name": "离线节点", "alive": False, "history": [{"delay": 0}]},
        {"name": "DIRECT", "alive": True, "history": [{"delay": 1}]},
    ]
    fake = _FakeMihomoController(initial_nodes)
    ctl_client = httpx.AsyncClient(
        base_url="http://mihomo:9090",
        transport=httpx.MockTransport(fake.handler),
    )
    direct = _make_mock_client(lambda req: httpx.Response(200))
    pool = ProxyPoolClient(
        direct_client=direct,
        mode="clash",
        client_factory=lambda url: _make_mock_client(lambda req: httpx.Response(200)),
    )
    # Placeholder secrets are generated at runtime so no credential literal lives in source.
    sub_token, ctl_secret = (f"{prefix}-{uuid.uuid4().hex}" for prefix in ("tok", "ctl"))
    manager = ClashSubscriptionManager(
        proxy_pool=pool,
        sub_url=f"https://sub.example.com/clash?token={sub_token}",
        controller_url="http://mihomo:9090",
        secret=ctl_secret,
        proxy_host="mihomo",
        base_port=10000,
        slot_count=0,  # auto-scale dynamically!
        max_slots=30,
        node_filter="香港|新加坡",
        node_exclude_filter="剩余|到期",
        startup_wait_seconds=1.0,
        controller_client=ctl_client,
    )
    try:
        # 1. Verify generated YAML safely includes subscription, filters, secret, and listeners
        cfg = yaml.safe_load(manager.build_mihomo_config(3))
        assert cfg["external-controller"] == "0.0.0.0:9090"
        assert cfg["secret"] == ctl_secret
        assert cfg["proxy-providers"]["sub"]["filter"] == "香港|新加坡"
        assert cfg["proxy-providers"]["sub"]["exclude-filter"] == "剩余|到期"
        assert len(cfg["listeners"]) == 3
        assert [x["port"] for x in cfg["listeners"]] == [10000, 10001, 10002]
        assert [x["proxy"] for x in cfg["listeners"]] == ["slot-0", "slot-1", "slot-2"]

        # 2. First refresh: dynamically expands from 0 -> 24 slots (exceeding old static 16!)
        status = await manager.refresh(force_reload=True)
        assert status["initialized"] is True
        assert status["auto_scale"] is True
        assert status["provisioned_slots"] == 24
        assert status["available_nodes"] == 24
        assert status["spare_nodes"] == 0
        assert len(pool.slots) == 24
        assert all(s.active for s in pool.slots)
        assert all(s.latency_ms is not None and s.latency_ms > 0 for s in pool.slots)
        assert len({s.node_name for s in pool.slots}) == 24
        # Ensure secret token is never leaked in status
        assert sub_token not in str(status)
        assert ctl_secret not in str(status)

        # 3. Subscription grows to 36 healthy nodes -> dynamically expands to max_slots=30 + 6 spares!
        pushes_before_grow = len(fake.pushed_configs)
        fake.nodes = [
            {"name": f"新加坡 {i:02d}", "alive": True, "history": [{"delay": 30 + i}]}
            for i in range(36)
        ]
        status = await manager.refresh()
        assert len(fake.pushed_configs) == pushes_before_grow + 1
        assert status["provisioned_slots"] == 30
        assert status["available_nodes"] == 36
        assert status["spare_nodes"] == 6
        assert len(pool.slots) == 30
        assert len(fake.pushed_configs[-1]["listeners"]) == 30

        # 4. Hot-swap a tripped slot using one of the 6 spare nodes
        slot0 = pool.get_slot("slot-0")
        assert slot0 is not None
        old_node = slot0.node_name
        slot0.record_failure(
            "HTTP 429",
            failure_threshold=1,
            cooldown_seconds=60.0,
            max_cooldown_seconds=600.0,
            immediate_trip=True,
        )
        assert slot0.is_open is True
        swapped = await manager.swap_slot_node("slot-0")
        assert swapped is True
        assert slot0.node_name != old_node
        assert slot0.node_name == "新加坡 30"
        assert slot0.is_open is False
        assert fake.selected["slot-0"] == "新加坡 30"
        assert manager.get_status()["spare_nodes"] == 5

        # 5. Subscription shrinks to 10 healthy nodes -> zero config reload, deactivates extra slots
        pushes_before_shrink = len(fake.pushed_configs)
        fake.nodes = [
            {"name": f"香港 {i:02d}", "alive": True, "history": [{"delay": 50 + i}]}
            for i in range(10)
        ]
        status = await manager.refresh()
        assert len(fake.pushed_configs) == pushes_before_shrink  # zero reload!
        assert status["provisioned_slots"] == 30
        assert status["available_nodes"] == 10
        assert pool.get_status()["active_slots"] == 10
        assert sum(1 for s in pool.slots if not s.active) == 20
    finally:
        await manager.stop()
        await pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()


def _manager_with_controller(
    controller_status: int,
) -> tuple[ClashSubscriptionManager, httpx.AsyncClient, httpx.AsyncClient]:
    """Build a manager whose mock controller returns ``controller_status`` for every call.

    ``/version`` always answers 200 so the manager treats the controller as ready.
    """
    direct = _make_mock_client(lambda req: httpx.Response(200))
    pool = ProxyPoolClient(
        direct_client=direct,
        mode="clash",
        client_factory=lambda url: _make_mock_client(lambda req: httpx.Response(200)),
    )

    def controller_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/version":
            return httpx.Response(200, json={"version": "v1.19.0"})
        return httpx.Response(controller_status)

    ctl_client = httpx.AsyncClient(
        base_url="http://mihomo:9090",
        transport=httpx.MockTransport(controller_handler),
    )
    manager = ClashSubscriptionManager(
        proxy_pool=pool,
        sub_url="https://sub.example.com/clash",
        controller_url="http://mihomo:9090",
        startup_wait_seconds=1.0,
        retry_interval_seconds=1.0,
        controller_client=ctl_client,
    )
    return manager, ctl_client, direct


async def _raise_unexpected_error() -> list[tuple[str, int | None]]:
    raise RuntimeError("boom")


async def _raise_malformed_json() -> list[tuple[str, int | None]]:
    raise ValueError("invalid json")


@pytest.mark.asyncio
async def test_clash_refresh_loop_retries_malformed_controller_response():
    # A non-JSON controller body (ValueError) is treated as recoverable, like an HTTP
    # error: the startup path hands over to the retry loop instead of surfacing it.
    manager, ctl_client, direct = _manager_with_controller(204)
    try:
        manager._fetch_provider_nodes = _raise_malformed_json  # type: ignore[method-assign]
        loop = asyncio.create_task(manager._startup_and_refresh_loop())
        await asyncio.sleep(1.3)  # first refresh + at least one retry (retry interval is 1s)
        assert not loop.done()
        assert manager.get_status()["last_error"] == "ValueError: invalid json"
    finally:
        await manager.stop()
        await manager.proxy_pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()


@pytest.mark.asyncio
async def test_clash_refresh_loop_surfaces_only_recoverable_errors():
    # 1. The controller answers every call with HTTP 503: recoverable, so the startup
    #    path hands over to the retry loop, the loop keeps the task alive, and the
    #    failure stays visible in the status.
    manager, ctl_client, direct = _manager_with_controller(503)
    from loguru import logger

    records: list[tuple[str, bool]] = []
    sink_id = logger.add(
        lambda message: records.append((str(message), message.record["exception"] is not None)),
        level="WARNING",
    )
    try:
        loop = asyncio.create_task(manager._startup_and_refresh_loop())
        # startup refresh + at least one periodic retry (retry interval is 1s)
        await asyncio.sleep(1.3)
        assert not loop.done()
        assert manager.get_status()["last_error"].startswith("HTTPStatusError")
        # Both swallowing except blocks (startup + periodic loop) log each failure
        # with its exception attached, so past failures stay diagnosable after
        # `last_error` is overwritten.
        startup = [has_exc for msg, has_exc in records if "Startup Mihomo subscription refresh failed" in msg]
        periodic = [has_exc for msg, has_exc in records if "Periodic Mihomo subscription refresh failed" in msg]
        assert startup and all(startup)
        assert periodic and all(periodic)
    finally:
        logger.remove(sink_id)
        await manager.stop()
        await manager.proxy_pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()

    # 2. Unexpected (non-HTTP) error during the startup refresh: not recoverable, so
    #    it must surface instead of being swallowed on the way to the retry loop.
    manager, ctl_client, direct = _manager_with_controller(204)
    try:
        manager._fetch_provider_nodes = _raise_unexpected_error  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="boom"):
            await manager._startup_and_refresh_loop()
        assert manager.get_status()["last_error"] == "RuntimeError: boom"
    finally:
        await manager.stop()
        await manager.proxy_pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()

    # 3. Same for the periodic retry loop: an unexpected error ends the loop instead of
    #    being retried forever.
    manager, ctl_client, direct = _manager_with_controller(204)
    try:
        manager._initialized = True
        manager.sub_update_interval = 60
        manager._fetch_provider_nodes = _raise_unexpected_error  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="boom"):
            await manager._refresh_loop()
    finally:
        await manager.stop()
        await manager.proxy_pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()


@pytest.mark.asyncio
async def test_clash_manager_reuses_cached_nodes_on_startup_and_falls_back_on_503():
    """Startup skips upstream PUT when Mihomo has cached nodes; forced refresh falls back on 503."""
    provider_puts = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal provider_puts
        path = request.url.path
        if request.method == "PUT" and path == "/configs":
            return httpx.Response(204, request=request)
        if request.method == "PUT" and path == "/providers/proxies/sub":
            provider_puts += 1
            return httpx.Response(503, request=request)
        if request.method == "GET" and path == "/providers/proxies/sub/healthcheck":
            return httpx.Response(204, request=request)
        if request.method == "GET" and path == "/providers/proxies/sub":
            return httpx.Response(
                200,
                json={
                    "proxies": [
                        {"name": "HK-01", "history": [{"delay": 120}]},
                        {"name": "SG-01", "history": [{"delay": 150}]},
                    ]
                },
                request=request,
            )
        if request.method == "PUT" and path.startswith("/proxies/"):
            return httpx.Response(204, request=request)
        return httpx.Response(404, request=request)

    direct = httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, request=req)))
    ctl_client = httpx.AsyncClient(
        base_url="http://mihomo:9090",
        transport=httpx.MockTransport(_handler),
    )
    pool = ProxyPoolClient(
        direct_client=direct,
        mode="clash",
        client_factory=lambda _u: httpx.AsyncClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, request=req))
        ),
    )
    manager = ClashSubscriptionManager(
        proxy_pool=pool,
        sub_url="https://example.com/sub.yaml",
        controller_client=ctl_client,
        slot_count=0,
        max_slots=8,
    )
    try:
        # 1. Initial startup: cached nodes already loaded -> skips PUT /providers/proxies/sub
        status = await manager.refresh(force_reload=False)
        assert provider_puts == 0
        assert status["available_nodes"] == 2
        assert status["provisioned_slots"] == 2
        assert pool.get_status()["active_slots"] == 2

        # 2. Forced refresh: calls PUT /providers/proxies/sub, gets 503, falls back to cached nodes
        status2 = await manager.refresh(force_reload=True)
        assert provider_puts == 1
        assert status2["available_nodes"] == 2
        assert status2["last_error"] is None
    finally:
        await manager.stop()
        await pool.aclose()
        await ctl_client.aclose()
        await direct.aclose()
