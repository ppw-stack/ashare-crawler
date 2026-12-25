"""Data models for personal portfolio trades, holdings, and analytics."""

from datetime import date, datetime
from enum import StrEnum

from pydantic import BaseModel, Field, model_validator

from ashare_crawler.models.symbol import Symbol


class PortfolioTradeType(StrEnum):
    """Supported personal portfolio ledger event types."""

    BUY = "buy"
    SELL = "sell"
    CASH_IN = "cash_in"
    CASH_OUT = "cash_out"
    DIVIDEND = "dividend"


class PortfolioTradeCreate(BaseModel):
    """Payload to create or update a portfolio trade / cash flow entry."""

    trade_type: PortfolioTradeType
    symbol: str | None = None
    trade_date: date
    price: float = Field(ge=0.0, description="Execution price for buy/sell, or cash amount for transfer/dividend")
    quantity: float = Field(default=0.0, ge=0.0, description="Share count for buy/sell/bonus shares")
    fee: float = Field(default=0.0, ge=0.0, description="Total brokerage commission, transfer fee, and stamp duty")
    sync_cash: bool = True
    strategy_tag: str | None = Field(default=None, max_length=64)
    note: str | None = Field(default=None, max_length=256)

    @model_validator(mode="after")
    def _validate_by_type(self) -> "PortfolioTradeCreate":
        """Validate fields against ``trade_type`` and normalize the symbol and text fields.

        Raises:
            ValueError: If a required field is missing or not positive for the trade type:
                ``symbol``, ``price`` and ``quantity`` for buy/sell, a cash amount (``price``)
                or bonus shares (``quantity``) for dividend, or a positive amount (``price``)
                for cash_in/cash_out. Also raised when ``symbol`` is not a recognized
                A-share code format.
        """
        if self.trade_type in (PortfolioTradeType.BUY, PortfolioTradeType.SELL):
            if not self.symbol or not self.symbol.strip():
                raise ValueError("symbol is required for buy/sell trades")
            self.symbol = Symbol.from_any(self.symbol.strip()).standard
            if self.price <= 0:
                raise ValueError("price must be positive for buy/sell trades")
            if self.quantity <= 0:
                raise ValueError("quantity must be positive for buy/sell trades")
        elif self.trade_type == PortfolioTradeType.DIVIDEND:
            if not self.symbol or not self.symbol.strip():
                raise ValueError("symbol is required for dividend records")
            self.symbol = Symbol.from_any(self.symbol.strip()).standard
            if self.price <= 0 and self.quantity <= 0:
                raise ValueError("dividend requires positive cash amount (price) or bonus shares (quantity)")
        else:
            # cash_in / cash_out
            self.symbol = None
            self.quantity = 0.0
            if self.price <= 0:
                raise ValueError("amount (price) must be positive for cash_in/cash_out")

        if self.strategy_tag is not None:
            self.strategy_tag = self.strategy_tag.strip() or None
        if self.note is not None:
            self.note = self.note.strip() or None
        return self


class PortfolioTrade(BaseModel):
    """Persisted trade ledger record enriched with computed realized P&L and stock metadata."""

    id: int
    trade_type: PortfolioTradeType
    symbol: str | None = None
    stock_name: str | None = None
    board: str | None = None
    trade_date: date
    price: float
    quantity: float = 0.0
    amount: float = 0.0
    fee: float = 0.0
    sync_cash: bool = True
    realized_pnl: float | None = None
    strategy_tag: str | None = None
    note: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
