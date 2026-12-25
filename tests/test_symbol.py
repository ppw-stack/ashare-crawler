import pytest

from ashare_crawler.models.symbol import (
    Market,
    Symbol,
    is_board_code,
    is_index_symbol,
    normalize_board_code,
    normalize_kline_symbol,
)


def test_symbol_parsing_and_formatting():
    s1 = Symbol.from_any("600519.SH")
    assert s1.code == "600519"
    assert s1.market == Market.SH
    assert s1.to_eastmoney() == "1.600519"
    assert s1.to_sina() == "sh600519"
    assert s1.to_tencent() == "sh600519"
    assert s1.to_xueqiu() == "SH600519"
    assert s1.to_baostock() == "sh.600519"

    s2 = Symbol.from_any("sz000001")
    assert s2.standard == "000001.SZ"
    assert s2.to_eastmoney() == "0.000001"
    assert s2.to_baostock() == "sz.000001"
    assert Symbol.from_any("sh.600519").standard == "600519.SH"

    s3 = Symbol.from_any("0.300750")
    assert s3.standard == "300750.SZ"

    s4 = Symbol.from_any("830799")
    assert s4.standard == "830799.BJ"
    assert s4.to_eastmoney() == "0.830799"


def test_board_code_helpers():
    assert is_board_code("BK0477")
    assert is_board_code("90.bk0800")
    assert not is_board_code("600519.SH")
    assert normalize_board_code("90.bk0477") == "BK0477"
    assert normalize_kline_symbol("bk0800") == "BK0800"
    assert normalize_kline_symbol("600519") == "600519.SH"


def test_invalid_symbol_raises():
    with pytest.raises(ValueError):
        Symbol.from_any("AAPL")


def test_index_symbol_helpers():
    """Verify index symbols are recognized for SH/SZ/BJ while stocks and boards are not."""
    # SH / SZ / BJ index codes are distinguishable from individual stock codes
    assert is_index_symbol("000001.SH")
    assert is_index_symbol("1.000001")
    assert is_index_symbol("sh000300")
    assert is_index_symbol("399001.SZ")
    assert is_index_symbol("399006")
    assert is_index_symbol("899050.BJ")
    assert is_index_symbol("0.899050")

    # Individual stocks & boards must never match as market indices
    assert not is_index_symbol("000001.SZ")
    assert not is_index_symbol("000001")  # bare 000001 defaults to SZ stock (平安银行)
    assert not is_index_symbol("600519.SH")
    assert not is_index_symbol("300750.SZ")
    assert not is_index_symbol("830799.BJ")
    assert not is_index_symbol("BK0477")
    assert not is_index_symbol("ths_881155")

    assert Symbol.from_any("399001").standard == "399001.SZ"
    assert Symbol.from_any("899050").standard == "899050.BJ"
    assert Symbol.from_any("0.899050").standard == "899050.BJ"
    assert normalize_kline_symbol("000001.SH") == "000001.SH"
