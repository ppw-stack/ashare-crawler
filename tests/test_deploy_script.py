"""Tests for the remote command built by scripts/deploy-128.sh."""

import os
import subprocess
from pathlib import Path

import pytest

DEPLOY_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "deploy-128.sh"
OVERRIDE_KEYS = (
    "ASHARE_XUEQIU_COOKIE",
    "ASHARE_THS_COOKIE",
    "ASHARE_PROXY_URL",
    "ASHARE_PROXY_URLS",
    "ASHARE_PROXY_PROVIDERS",
    "ASHARE_PROXY_FALLBACK_DIRECT",
    "ASHARE_CLASH_SUB_URL",
    "ASHARE_CLASH_SECRET",
    "ASHARE_CLASH_SLOT_COUNT",
    "ASHARE_CLASH_MAX_SLOTS",
    "ASHARE_CLASH_NODE_FILTER",
    "ASHARE_CLASH_NODE_EXCLUDE_FILTER",
)


def build_remote_command(**overrides: str) -> str:
    """Source the deploy script with only the given overrides set and return the command."""
    env = {k: v for k, v in os.environ.items() if k not in OVERRIDE_KEYS}
    env.update(overrides)
    proc = subprocess.run(
        ["bash", "-c", 'source "$1" >/dev/null && build_remote_command', "bash", str(DEPLOY_SCRIPT)],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    return proc.stdout


def test_unset_overrides_are_omitted():
    command = build_remote_command()

    assert "ASHARE_PROD_PORT='8093'" in command
    for key in OVERRIDE_KEYS:
        assert key not in command
    assert command.rstrip().endswith(
        "docker compose -f docker-compose.prod.yml up -d --force-recreate"
    )


@pytest.mark.parametrize("key", OVERRIDE_KEYS)
def test_empty_override_is_passed_to_clear_the_remote_value(key):
    command = build_remote_command(**{key: ""})

    assert f" {key}=''" in command


@pytest.mark.parametrize("key", OVERRIDE_KEYS)
def test_set_override_is_shell_quoted(key):
    command = build_remote_command(**{key: "a'b; rm -rf /"})

    assert f" {key}='a'\\''b; rm -rf /'" in command


def test_other_unset_overrides_stay_omitted_when_one_is_set():
    command = build_remote_command(ASHARE_PROXY_URL="http://proxy:8080")

    assert " ASHARE_PROXY_URL='http://proxy:8080'" in command
    assert "ASHARE_XUEQIU_COOKIE" not in command
    assert "ASHARE_THS_COOKIE" not in command
