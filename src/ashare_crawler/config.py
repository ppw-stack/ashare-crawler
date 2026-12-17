"""Application configuration via environment variables."""

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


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
    proxy_url: str | None = None

    xueqiu_cookie: str | None = None
    ths_cookie: str | None = None

    scheduler_enabled: bool = True
    daily_sync_cron: str = "30 15 * * mon-fri"
    weekly_sync_cron: str = "0 2 * * sat"
    monthly_sync_cron: str = "0 4 1 * *"

    api_host: str = "127.0.0.1"
    api_port: int = 8000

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
