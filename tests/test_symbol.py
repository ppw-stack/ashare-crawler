import pytest

from ashare_crawler.models.symbol import (
    Market,
    Symbol,
    is_board_code,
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
