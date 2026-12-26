"""Application configuration via environment variables."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from ashare_crawler.models.market import ALL_ADJUST_TYPES, AdjustType
from ashare_crawler.models.market_overview import DEFAULT_MARKET_INDICES
from ashare_crawler.models.symbol import Symbol, is_index_symbol

ALL_PROXY_PROVIDERS: tuple[str, ...] = (
    "eastmoney",
    "tencent",
    "xueqiu",
    "ths",
    "exchange",
    "market_valuation",
)
PROXY_SCOPES: tuple[str, ...] = ("auction", "intraday")
_DEFAULT_CLASH_EXCLUDE_FILTER = (
    "剩余|流量|到期|过期|重置|官网|套餐|网址|通知|群|客服|订阅|邀请|返利|距离|Expire|Traffic"
)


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
    auction_rate_limit: float = Field(default=1.5, gt=0.0)
    eltdx_rate_limit: float = Field(default=10.0, gt=0.0)
    auction_max_concurrency: int = Field(default=2, ge=1)
    auction_jitter_sec: float = Field(default=0.15, ge=0.0, le=5.0)
    load_balance_enabled: bool = True
    default_adjusts: str = "none,qfq,hfq"
    proxy_url: str | None = None
    proxy_urls: str | None = None
    proxy_providers: str = "all"
    proxy_fallback_direct: bool = True
    proxy_max_retries: int = Field(default=2, ge=0, le=5)
    proxy_failure_threshold: int = Field(default=2, ge=1, le=20)
    proxy_cooldown_seconds: float = Field(default=60.0, ge=5.0, le=3600.0)

    clash_sub_url: str | None = None
    clash_controller_url: str = "http://mihomo:9090"
    clash_secret: str = ""
    clash_proxy_host: str = "mihomo"
    clash_base_port: int = Field(default=10000, ge=1024, le=65535)
    clash_slot_count: int = Field(default=0, ge=0, le=256)
    clash_max_slots: int = Field(default=128, ge=1, le=256)
    clash_node_filter: str = ""
    clash_node_exclude_filter: str = _DEFAULT_CLASH_EXCLUDE_FILTER
    clash_sub_update_interval: int = Field(default=3600, ge=300, le=86400)
    clash_health_check_url: str = "https://www.gstatic.com/generate_204"

    xueqiu_cookie: str | None = None
    xueqiu_cookie_file: Path | None = None
    ths_cookie: str | None = None
    ths_cookie_file: Path | None = None

    scheduler_enabled: bool = True
    market_sync_enabled: bool = True
    shortline_sync_enabled: bool = True
    market_indices: str = ""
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

    @model_validator(mode="after")
    def _validate_clash_ports(self) -> "Settings":
        """Reject configs whose Clash listener port range would exceed 65535.

        Raises:
            pydantic.ValidationError: If ``clash_base_port + max(clash_max_slots,
                clash_slot_count) - 1`` exceeds 65535.
        """
        max_needed = max(self.clash_max_slots, self.clash_slot_count)
        if self.clash_base_port + max_needed - 1 > 65535:
            raise ValueError(
                f"clash_base_port ({self.clash_base_port}) + max slots ({max_needed}) exceeds 65535"
            )
        return self

    def parsed_proxy_urls(self) -> list[str]:
        """Parse comma/newline-separated static proxy URLs, deduplicating in order."""
        if not self.proxy_urls:
            return []
        result: list[str] = []
        for raw in self.proxy_urls.replace("\n", ",").split(","):
            url = raw.strip()
            if url and url not in result:
                result.append(url)
        return result

    def parsed_proxy_providers(self) -> frozenset[str]:
        """Parse provider names or task scopes allowed to use the proxy pool.

        Accepts ``all`` / ``*`` / blank (all HTTP providers), ``none`` (empty set),
        or a comma-separated subset of ``ALL_PROXY_PROVIDERS`` and ``PROXY_SCOPES``
        (such as ``auction`` to route only Eastmoney call-auction requests via proxy).

        Raises:
            ValueError: If ``proxy_providers`` contains a name that is not one of
                ``ALL_PROXY_PROVIDERS``, ``PROXY_SCOPES``, ``all``, ``*``, or ``none``.
        """
        raw_val = (self.proxy_providers or "").strip()
        if not raw_val:
            return frozenset(ALL_PROXY_PROVIDERS)
        lowered = raw_val.lower()
        if lowered in {"all", "*"}:
            return frozenset(ALL_PROXY_PROVIDERS)
        if lowered == "none":
            return frozenset()
        allowed = set(ALL_PROXY_PROVIDERS) | set(PROXY_SCOPES)
        result: set[str] = set()
        for raw in raw_val.split(","):
            token = raw.strip().lower()
            if not token:
                continue
            if token not in allowed:
                expected = ", ".join((*ALL_PROXY_PROVIDERS, *PROXY_SCOPES))
                raise ValueError(
                    f"invalid provider in proxy_providers: {token!r}; expected one of: {expected}, all, none"
                )
            result.add(token)
        return frozenset(result)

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

    def parsed_market_indices(self) -> list[str]:
        """Parse the configured market index symbols.

        Returns:
            De-duplicated index symbols in configured order, or the built-in
            ``DEFAULT_MARKET_INDICES`` symbols when the setting is empty or
            contains no index tokens (only whitespace/separators).

        Raises:
            ValueError: If any configured token is not a valid market index symbol.
        """
        raw = (self.market_indices or "").strip()
        if not raw:
            return [idx.symbol for idx in DEFAULT_MARKET_INDICES]
        result: list[str] = []
        for token in raw.replace("\n", ",").split(","):
            item = token.strip()
            if not item:
                continue
            sym = Symbol.from_any(item).standard
            if not is_index_symbol(sym):
                raise ValueError(f"invalid index symbol in market_indices: {item!r}")
            if sym not in result:
                result.append(sym)
        return result or [idx.symbol for idx in DEFAULT_MARKET_INDICES]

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
