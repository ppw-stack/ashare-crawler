import pytest
from pydantic import ValidationError

from ashare_crawler.config import ALL_PROXY_PROVIDERS, Settings
from ashare_crawler.models.market import ALL_ADJUST_TYPES, AdjustType
from ashare_crawler.models.market_overview import DEFAULT_MARKET_INDICES


def test_parsed_default_adjusts_parses_valid_values():
    settings = Settings(default_adjusts="none, qfq, HFQ", _env_file=None)
    assert settings.parsed_default_adjusts() == [
        AdjustType.NONE,
        AdjustType.QFQ,
        AdjustType.HFQ,
    ]


def test_parsed_default_adjusts_falls_back_to_all_types_when_empty():
    settings = Settings(default_adjusts=" , ", _env_file=None)
    assert settings.parsed_default_adjusts() == list(ALL_ADJUST_TYPES)


@pytest.mark.parametrize("value", [0, -1, 11])
def test_retry_max_attempts_rejects_out_of_range_value(value):
    with pytest.raises(ValidationError, match="retry_max_attempts"):
        Settings(retry_max_attempts=value, _env_file=None)


def test_retry_max_attempts_accepts_boundary_values():
    for value in (1, 10):
        assert Settings(retry_max_attempts=value, _env_file=None).retry_max_attempts == value


@pytest.mark.parametrize("value", [1, 2, 8, 9, 64, 256])
def test_auction_max_concurrency_has_no_hard_upper_bound(value):
    # Multi-node proxy pools scale the cap with the number of healthy exit nodes, so the
    # only bound is the lower one; the request rate itself is capped by auction_rate_limit.
    assert Settings(auction_max_concurrency=value, _env_file=None).auction_max_concurrency == value


@pytest.mark.parametrize("value", [0, -1])
def test_auction_max_concurrency_rejects_values_below_one(value):
    with pytest.raises(ValidationError, match="auction_max_concurrency"):
        Settings(auction_max_concurrency=value, _env_file=None)


def test_parsed_default_adjusts_rejects_invalid_token():
    settings = Settings(default_adjusts="qfq,qf", _env_file=None)
    with pytest.raises(ValueError, match="invalid adjust type in default_adjusts: 'qf'"):
        settings.parsed_default_adjusts()


def test_parsed_market_indices_falls_back_to_defaults_when_setting_has_no_tokens():
    settings = Settings(market_indices=" , \n ,", _env_file=None)
    assert settings.parsed_market_indices() == [idx.symbol for idx in DEFAULT_MARKET_INDICES]


def test_parsed_proxy_urls_deduplicates_and_strips():
    settings = Settings(
        proxy_urls="http://p1:8080, socks5://p2:1080\nhttp://p1:8080 , ",
        _env_file=None,
    )
    assert settings.parsed_proxy_urls() == ["http://p1:8080", "socks5://p2:1080"]


def test_parsed_proxy_providers_modes_and_validation():
    assert Settings(proxy_providers="all", _env_file=None).parsed_proxy_providers() == frozenset(
        ALL_PROXY_PROVIDERS
    )
    assert Settings(proxy_providers="", _env_file=None).parsed_proxy_providers() == frozenset(
        ALL_PROXY_PROVIDERS
    )
    assert Settings(proxy_providers="none", _env_file=None).parsed_proxy_providers() == frozenset()
    assert Settings(
        proxy_providers="EastMoney, ths", _env_file=None
    ).parsed_proxy_providers() == frozenset({"eastmoney", "ths"})
    assert Settings(
        proxy_providers="auction", _env_file=None
    ).parsed_proxy_providers() == frozenset({"auction"})
    assert Settings(
        proxy_providers="auction,intraday", _env_file=None
    ).parsed_proxy_providers() == frozenset({"auction", "intraday"})

    with pytest.raises(ValueError, match="invalid provider in proxy_providers: 'unknown'"):
        Settings(proxy_providers="eastmoney,unknown", _env_file=None).parsed_proxy_providers()


def test_clash_port_range_validation():
    with pytest.raises(ValidationError, match="exceeds 65535"):
        Settings(clash_base_port=65500, clash_max_slots=128, _env_file=None)
    # Boundary that fits cleanly inside 65535 (65408 + 128 - 1 = 65535)
    ok = Settings(clash_base_port=65408, clash_max_slots=128, _env_file=None)
    assert ok.clash_max_slots == 128
