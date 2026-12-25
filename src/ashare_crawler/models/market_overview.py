"""Domain models for broad market indices, breadth, capital flow, margin, and index valuation."""

from collections.abc import Mapping
from datetime import date, datetime
from types import MappingProxyType

from pydantic import BaseModel, Field


class MarketIndexInfo(BaseModel):
    """Metadata for a tracked A-share broad market index."""

    symbol: str
    code: str
    name: str
    market: str
    category: str = "core"
    display_order: int = 0
    enabled: bool = True


DEFAULT_MARKET_INDICES: tuple[MarketIndexInfo, ...] = (
    MarketIndexInfo(
        symbol="000001.SH",
        code="000001",
        name="上证指数",
        market="SH",
        category="core",
        display_order=1,
    ),
    MarketIndexInfo(
        symbol="399001.SZ",
        code="399001",
        name="深证成指",
        market="SZ",
        category="core",
        display_order=2,
    ),
    MarketIndexInfo(
        symbol="399006.SZ",
        code="399006",
        name="创业板指",
        market="SZ",
        category="core",
        display_order=3,
    ),
    MarketIndexInfo(
        symbol="000688.SH",
        code="000688",
        name="科创50",
        market="SH",
        category="core",
        display_order=4,
    ),
    MarketIndexInfo(
        symbol="899050.BJ",
        code="899050",
        name="北证50",
        market="BJ",
        category="core",
        display_order=5,
    ),
    MarketIndexInfo(
        symbol="000300.SH",
        code="000300",
        name="沪深300",
        market="SH",
        category="broad",
        display_order=6,
    ),
    MarketIndexInfo(
        symbol="000016.SH",
        code="000016",
        name="上证50",
        market="SH",
        category="broad",
        display_order=7,
    ),
    MarketIndexInfo(
        symbol="000905.SH",
        code="000905",
        name="中证500",
        market="SH",
        category="broad",
        display_order=8,
    ),
    MarketIndexInfo(
        symbol="000852.SH",
        code="000852",
        name="中证1000",
        market="SH",
        category="broad",
        display_order=9,
    ),
    MarketIndexInfo(
        symbol="000985.SH",
        code="000985",
        name="中证全指",
        market="SH",
        category="broad",
        display_order=10,
    ),
)

DEFAULT_INDEX_BY_SYMBOL: Mapping[str, MarketIndexInfo] = MappingProxyType(
    {idx.symbol: idx for idx in DEFAULT_MARKET_INDICES}
)


class MarketBreadthDaily(BaseModel):
    """Daily (or live intraday) market-wide breadth, turnover, and sentiment metrics."""

    trade_date: date
    up_count: int = 0
    down_count: int = 0
    flat_count: int = 0
    total_count: int = 0
    advance_ratio: float | None = None
    limit_up_count: int = 0
    limit_down_count: int = 0
    up_over_5_count: int = 0
    down_over_5_count: int = 0
    median_pct_change: float | None = None
    total_amount: float = 0.0
    sh_amount: float = 0.0
    sz_amount: float = 0.0
    bj_amount: float = 0.0
    amount_delta: float | None = None
    amount_delta_pct: float | None = None
    above_ma20_ratio: float | None = None
    above_ma60_ratio: float | None = None
    distribution: dict[str, int] = Field(default_factory=dict)
    source: str = "local"
    updated_at: datetime | None = None


class MarketCapitalFlowDaily(BaseModel):
    """Daily combined SH+SZ main and tiered capital net inflows (CNY)."""

    trade_date: date
    main_net: float = 0.0
    super_large_net: float = 0.0
    large_net: float = 0.0
    medium_net: float = 0.0
    small_net: float = 0.0
    main_ratio: float | None = None
    sh_main_net: float | None = None
    sz_main_net: float | None = None
    source: str = "eastmoney"
    updated_at: datetime | None = None


class MarketCapitalFlowIntraday(BaseModel):
    """Intraday 1-minute cumulative market capital net inflow snapshot (CNY)."""

    trade_date: date
    trade_time: str
    main_net: float = 0.0
    super_large_net: float = 0.0
    large_net: float = 0.0
    medium_net: float = 0.0
    small_net: float = 0.0
    source: str = "eastmoney"


class MarketMarginDaily(BaseModel):
    """Daily Shanghai + Shenzhen margin trading & securities lending summary (CNY)."""

    trade_date: date
    rz_balance: float = 0.0
    rz_buy: float = 0.0
    rz_repay: float = 0.0
    rz_net_buy: float = 0.0
    rq_balance: float = 0.0
    total_balance: float = 0.0
    balance_delta: float | None = None
    source: str = "eastmoney"
    updated_at: datetime | None = None


class IndexValuationDaily(BaseModel):
    """Daily valuation record (PE-TTM, PB, dividend yield, ROE) for a market index."""

    symbol: str
    trade_date: date
    pe_ttm: float | None = None
    pb: float | None = None
    dividend_yield: float | None = None
    roe: float | None = None
    source: str = "market_valuation"
    updated_at: datetime | None = None
