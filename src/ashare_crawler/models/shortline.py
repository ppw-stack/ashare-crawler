"""Pydantic models for ELTDX shortline sentiment, limit-up ladder, and theme strength."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field


class ShortlineMarketStat(BaseModel):
    """Market-wide shortline breadth and limit-up/down summary for a trading day."""

    trade_date: date
    up_count: int = 0
    down_count: int = 0
    neutral_count: int = 0
    suspended_count: int = 0
    total_count: int = 0
    limit_up_count: int = 0
    limit_down_count: int = 0
    touched_count: int = 0
    lianban_count: int = 0
    highest_ladder: int = 0
    total_amount: float = 0.0
    total_volume: float = 0.0
    total_market_cap: float = 0.0
    source: str = "eltdx"


class LimitLadderRow(BaseModel):
    """One limit-up or touched stock on the shortline连板天梯 (limit-up ladder)."""

    trade_date: date
    symbol: str = Field(..., description="Normalized stock symbol (e.g. 002101.SZ)")
    stock_name: str = ""
    ladder_level: int = Field(default=1, ge=0)
    limit_board_text: str = ""
    limit_status: Literal["sealed", "touched", "other"] = "sealed"
    limit_up_streak_days: int = 0
    year_limit_up_days: int = 0
    pre_close: float | None = None
    open_price: float | None = None
    open_change_pct: float | None = None
    open_amount: float | None = None
    opening_rush: float | None = None
    open_volume_ratio: float | None = None
    seal_amount: float | None = None
    seal_to_amount_ratio: float | None = None
    seal_to_float_ratio: float | None = None
    float_market_value: float | None = None
    pe_ttm: float | None = None
    source: str = "eltdx"


class ThemeStrengthRow(BaseModel):
    """One ranked concept/theme in the shortline theme-strength leaderboard."""

    trade_date: date
    rank: int = Field(..., ge=1)
    topic_id: str
    topic_name: str
    limit_up_count: int = 0
    highest_ladder_level: int = 0
    lianban_count: int = 0
    total_seal_amount: float = 0.0
    leader_symbol: str | None = None
    leader_name: str = ""
    leader_ladder_level: int = 0
    source: str = "eltdx"


class ShortlineSnapshot(BaseModel):
    """Bundle returned by a single ELTDX shortline sentiment fetch."""

    trade_date: date
    market_stat: ShortlineMarketStat
    limit_ladder: list[LimitLadderRow] = Field(default_factory=list)
    theme_strength: list[ThemeStrengthRow] = Field(default_factory=list)
