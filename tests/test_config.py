import pytest
from pydantic import ValidationError

from ashare_crawler.config import Settings
from ashare_crawler.models.market import ALL_ADJUST_TYPES, AdjustType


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


def test_parsed_default_adjusts_rejects_invalid_token():
    settings = Settings(default_adjusts="qfq,qf", _env_file=None)
    with pytest.raises(ValueError, match="invalid adjust type in default_adjusts: 'qf'"):
        settings.parsed_default_adjusts()