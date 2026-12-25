"""Tests for hot-reloadable provider cookie store and provider integration."""

import os
import stat
from pathlib import Path

import httpx
import pytest
import respx

from ashare_crawler.providers.cookie_store import (
    CookieStore,
    extract_cookie_keys,
    mask_cookie,
    normalize_cookie,
)
from ashare_crawler.providers.ths import THSProvider
from ashare_crawler.providers.xueqiu import XueqiuProvider


def test_normalize_and_mask_cookie():
    assert normalize_cookie(None) is None
    assert normalize_cookie("   \n  ") is None
    assert normalize_cookie("Cookie:   ") is None
    assert normalize_cookie("  v=abc123; foo=bar  ") == "v=abc123; foo=bar"
    assert normalize_cookie("Cookie: v=abc123; foo=bar") == "v=abc123; foo=bar"
    assert normalize_cookie("cookie: v=abc123") == "v=abc123"

    with pytest.raises(ValueError, match="newline"):
        normalize_cookie("v=abc\r\nX-Injected: 1")
    with pytest.raises(ValueError, match="newline"):
        normalize_cookie("v=abc\nfoo=bar")

    assert extract_cookie_keys("v=secret1; u=secret2; v=dup") == ["v", "u"]
    masked = mask_cookie("v=secret1; u=secret2")
    assert masked == "v=***; u=***"
    assert "secret1" not in masked
    assert "secret2" not in masked
    assert mask_cookie("rawtokenwithoutequals") == "***"
    assert mask_cookie(None) is None


def test_cookie_store_file_precedence_and_hot_reload(tmp_path: Path):
    cookie_file = tmp_path / "ths_cookie.txt"
    changes: list[str] = []

    store = CookieStore(
        "ths",
        env_cookie="v=from_env",
        file_path=cookie_file,
        on_change=changes.append,
    )
    assert store.get_cookie() == "v=from_env"
    assert store.get_status()["source"] == "env"
    assert changes == []

    # Writing cookie file hot-reloads on next read and triggers on_change
    cookie_file.write_text("Cookie: v=from_file_1; userid=u1\n", encoding="utf-8")
    assert store.get_cookie() == "v=from_file_1; userid=u1"
    status = store.get_status()
    assert status["source"] == "file"
    assert status["configured"] is True
    assert status["keys"] == ["v", "userid"]
    assert status["masked"] == "v=***; userid=***"
    assert "from_file_1" not in str(status)
    assert changes == ["ths"]

    # Subsequent reads with unchanged file do not re-trigger on_change
    assert store.get_cookie() == "v=from_file_1; userid=u1"
    assert changes == ["ths"]

    # Updating file with a different value & bumped mtime hot-reloads again
    cookie_file.write_text("v=from_file_2_longer\n", encoding="utf-8")
    st = cookie_file.stat()
    os.utime(cookie_file, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
    assert store.get_cookie() == "v=from_file_2_longer"
    assert changes == ["ths", "ths"]

    # Removing the file falls back cleanly to env_cookie
    cookie_file.unlink()
    assert store.get_cookie() == "v=from_env"
    assert store.get_status()["source"] == "env"


def test_cookie_store_set_persist_permissions_and_clear(tmp_path: Path):
    cookie_file = tmp_path / "nested" / "ths_cookie.txt"
    changes: list[str] = []
    store = CookieStore(
        "ths",
        env_cookie="v=env_old",
        file_path=cookie_file,
        on_change=changes.append,
    )

    status = store.set_cookie("Cookie: v=runtime_secret", persist=True, notify=True)
    assert status["source"] == "file"
    assert status["configured"] is True
    assert "runtime_secret" not in str(status)
    assert cookie_file.exists()
    assert cookie_file.read_text(encoding="utf-8").strip() == "v=runtime_secret"
    assert changes == ["ths"]

    if os.name == "posix":
        mode = stat.S_IMODE(cookie_file.stat().st_mode)
        assert mode == 0o600

    # A new store instance picks up the persisted cookie over env_cookie
    restarted = CookieStore("ths", env_cookie="v=env_old", file_path=cookie_file)
    assert restarted.get_cookie() == "v=runtime_secret"
    assert restarted.get_status()["source"] == "file"

    # Runtime-only update does not overwrite disk file and is not immediately clobbered by old file
    rt_status = restarted.set_cookie("v=memory_only", persist=False, notify=False)
    assert rt_status["source"] == "runtime"
    assert restarted.get_cookie() == "v=memory_only"
    assert cookie_file.read_text(encoding="utf-8").strip() == "v=runtime_secret"

    # Clear removes file and active cookie
    cleared = restarted.clear_cookie(remove_file=True)
    assert cleared["configured"] is False
    assert cleared["source"] == "none"
    assert not cookie_file.exists()
    assert restarted.get_cookie() is None


def test_cookie_store_ignores_invalid_file_content(tmp_path: Path):
    cookie_file = tmp_path / "ths_cookie.txt"
    store = CookieStore("ths", env_cookie="v=good_env", file_path=cookie_file)
    cookie_file.write_text("v=bad\ninjected=1", encoding="utf-8")
    # Keeps existing valid cookie rather than breaking requests
    assert store.get_cookie() == "v=good_env"


@pytest.mark.asyncio
async def test_ths_and_xueqiu_providers_use_hot_reloaded_cookie(tmp_path: Path):
    ths_file = tmp_path / "ths_cookie.txt"
    xq_file = tmp_path / "xueqiu_cookie.txt"
    ths_store = CookieStore("ths", env_cookie="v=initial_ths", file_path=ths_file)
    xq_store = CookieStore("xueqiu", env_cookie="xq_a_token=initial_xq", file_path=xq_file)

    seen_ths_cookies: list[str | None] = []
    seen_xq_cookies: list[str | None] = []

    def _ths_handler(request: httpx.Request) -> httpx.Response:
        seen_ths_cookies.append(request.headers.get("Cookie"))
        return httpx.Response(
            200,
            text='quotebridge_v6_time_hs_600519_last({"hs_600519":{"date":"20261224","pre":"1500.0","data":"0930,1501.0,150100,1501.0,100"}})',
        )

    def _xq_handler(request: httpx.Request) -> httpx.Response:
        seen_xq_cookies.append(request.headers.get("Cookie"))
        return httpx.Response(
            200,
            json={
                "data": {
                    "items": [
                        {
                            "quote": {
                                "symbol": "SH600519",
                                "name": "贵州茅台",
                                "current": 1500.0,
                            }
                        }
                    ]
                }
            },
        )

    with respx.mock:
        respx.get("https://d.10jqka.com.cn/v6/time/hs_600519/last.js").mock(side_effect=_ths_handler)
        respx.get("https://stock.xueqiu.com/v5/stock/batch/quote.json").mock(side_effect=_xq_handler)

        async with httpx.AsyncClient() as client:
            ths = THSProvider(client=client, cookie_store=ths_store, rate_per_sec=100.0)
            xq = XueqiuProvider(client=client, cookie_store=xq_store, rate_per_sec=100.0)

            await ths.fetch_intraday("600519.SH")
            await xq.fetch_realtime(["600519.SH"])

            # Hot-reload THS via file, Xueqiu via set_cookie
            ths_file.write_text("v=reloaded_ths\n", encoding="utf-8")
            xq_store.set_cookie("xq_a_token=reloaded_xq", persist=True)

            await ths.fetch_intraday("600519.SH")
            await xq.fetch_realtime(["600519.SH"])

    assert seen_ths_cookies == ["v=initial_ths", "v=reloaded_ths"]
    assert seen_xq_cookies == ["xq_a_token=initial_xq", "xq_a_token=reloaded_xq"]
