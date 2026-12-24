"""Application configuration via environment variables."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from ashare_crawler.models.market import ALL_ADJUST_TYPES, AdjustType


class Settings(BaseSettings):
    """Runtime settings loaded from environment or .env file."""

    model_config = SettingsConfigDict(
        env_prefix="ASHARE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    data_dir: Path = Path("data")
    duckdb_path: Path = Path("data/ashare.duckdb")
    parquet_dir: Path = Path("data/parquet")

    request_timeout: float = 15.0
    default_rate_limit: float = 4.0
    max_concurrency: int = 4
    load_balance_enabled: bool = True
    default_adjusts: str = "none,qfq,hfq"
    proxy_url: str | None = None

    xueqiu_cookie: str | None = None
    ths_cookie: str | None = None

    scheduler_enabled: bool = True
    post_market_intraday_enabled: bool = True
    realtime_sync_enabled: bool = True
    realtime_sync_cron: str = "*/5 9-11,13-15 * * mon-fri"
    intraday_sync_enabled: bool = True
    intraday_sync_cron: str = "5 12,15 * * mon-fri"
    auction_sync_enabled: bool = True
    auction_sync_cron: str = "15 17 * * mon-fri"
    daily_sync_cron: str = "15 16 * * mon-fri"
    retry_failed_cron: str = "30 19 * * mon-fri"
    retry_max_attempts: int = Field(default=3, ge=1, le=10)
    weekly_sync_cron: str = "0 2 * * sat"
    monthly_sync_cron: str = "0 4 1 * *"

    api_host: str = "127.0.0.1"
    api_port: int = 8000

    def parsed_default_adjusts(self) -> list[AdjustType]:
        """Parse comma-separated default adjust types, falling back to all types."""
        result: list[AdjustType] = []
        for raw in self.default_adjusts.split(","):
            token = raw.strip().lower()
            if not token:
                continue
            try:
                adj = AdjustType(token)
            except ValueError as exc:
                allowed = ", ".join(a.value for a in ALL_ADJUST_TYPES)
                raise ValueError(
                    f"invalid adjust type in default_adjusts: {token!r}; expected one of: {allowed}"
                ) from exc
            if adj not in result:
                result.append(adj)
        return result or list(ALL_ADJUST_TYPES)

    def ensure_dirs(self) -> None:
        """Create required data and parquet directories."""
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.parquet_dir.mkdir(parents=True, exist_ok=True)
        self.duckdb_path.parent.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    settings = Settings()
    settings.ensure_dirs()
    return settings
