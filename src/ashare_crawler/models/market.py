"""Normalized Pydantic domain models for stock market data."""

from datetime import date, datetime
from enum import StrEnum

from pydantic import BaseModel, Field


class KlinePeriod(StrEnum):
    """Supported K-line periods (daily, weekly, monthly)."""

    DAILY = "1d"
    WEEKLY = "1w"
    MONTHLY = "1M"


class AdjustType(StrEnum):
    """Price adjustment types."""

    NONE = "none"
    QFQ = "qfq"  # 前复权
    HFQ = "hfq"  # 后复权


ALL_ADJUST_TYPES: tuple[AdjustType, ...] = (
    AdjustType.QFQ,
    AdjustType.HFQ,
    AdjustType.NONE,
)


class StockInfo(BaseModel):
    """Basic security metadata."""

    symbol: str
    code: str
    name: str
    market: str
    industry: str | None = None
    list_date: date | None = None
    status: str = "listed"
    source: str


class KlineBar(BaseModel):
    """Normalized OHLCV bar for daily, weekly, or monthly K-lines."""

    symbol: str
    period: KlinePeriod
    adjust: AdjustType
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    amount: float = 0.0
    amplitude: float | None = None
    pct_change: float | None = None
    change_amount: float | None = None
    turnover_rate: float | None = None
    source: str


class KlineWithMA(KlineBar):
    """K-line bar enriched with moving averages."""

    ma5: float | None = None
    ma10: float | None = None
    ma20: float | None = None
    ma60: float | None = None
    ma120: float | None = None
    ma250: float | None = None
    ma_custom: dict[str, float | None] = Field(default_factory=dict)


class IntradayBar(BaseModel):
    """Normalized 1-minute intraday time-sharing bar for a stock or board."""

    symbol: str
    trade_date: date
    trade_time: str
    price: float
    avg_price: float | None = None
    prev_close: float | None = None
    volume: float = 0.0
    amount: float = 0.0
    pct_change: float | None = None
    source: str


class AuctionTick(BaseModel):
    """Normalized pre-market call-auction snapshot/tick (09:15:00 - 09:29:59)."""

    symbol: str
    trade_date: date
    trade_time: str
    price: float
    prev_close: float | None = None
    volume: float = 0.0
    amount: float = 0.0
    deal_count: int = 0
    bs_flag: str = "N"
    pct_change: float | None = None
    source: str


class RealtimeQuote(BaseModel):
    """Normalized real-time market snapshot."""

    symbol: str
    name: str = ""
    price: float
    prev_close: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    volume: float = 0.0
    amount: float = 0.0
    pct_change: float | None = None
    turnover_rate: float | None = None
    pe_ttm: float | None = None
    pb: float | None = None
    total_mv: float | None = None
    quote_time: datetime
    source: str


class AdjFactor(BaseModel):
    """Ex-dividend / adjustment factor record."""

    symbol: str
    ex_date: date
    qfq_factor: float = 1.0
    hfq_factor: float = 1.0
    source: str


class BoardType(StrEnum):
    """Board classification: industry or concept."""

    INDUSTRY = "industry"
    CONCEPT = "concept"


class ConceptBoard(BaseModel):
    """Industry or concept board summary."""

    board_code: str
    board_name: str
    board_type: BoardType = BoardType.CONCEPT
    pct_change: float | None = None
    leading_stock: str | None = None
    leading_pct_change: float | None = None
    stock_count: int | None = None
    up_count: int | None = None
    down_count: int | None = None
    source: str


class BoardMember(BaseModel):
    """Constituent stock belonging to an industry or concept board."""

    board_code: str
    board_type: BoardType
    symbol: str
    stock_name: str = ""
    source: str


class CyqBin(BaseModel):
    """Single price bucket in a chip distribution histogram."""

    price: float
    percent: float


class CyqSummary(BaseModel):
    """Daily chip distribution (CYQ) summary metrics for a stock."""

    trade_date: date
    close: float
    benefit_part: float
    avg_cost: float
    cost_90_low: float
    cost_90_high: float
    concentration_90: float
    cost_70_low: float
    cost_70_high: float
    concentration_70: float


class CyqDataQuality(BaseModel):
    """Input data completeness metrics for local CYQ calculation."""

    total_input_bars: int
    valid_turnover_bars: int
    missing_turnover_bars: int
    turnover_coverage: float


class CyqResult(BaseModel):
    """Full local chip distribution calculation output."""

    items: list[CyqSummary] = Field(default_factory=list)
    distribution_date: date | None = None
    distribution: list[CyqBin] = Field(default_factory=list)
    data_quality: CyqDataQuality


class CyqRecord(BaseModel):
    """Persisted daily chip distribution record stored in DuckDB."""

    symbol: str
    adjust: AdjustType
    summary: CyqSummary
    distribution: list[CyqBin] = Field(default_factory=list)
    data_quality: CyqDataQuality
