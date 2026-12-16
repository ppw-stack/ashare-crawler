"""Multi-platform data providers and failover router."""

from ashare_crawler.providers.baostock import BaoStockProvider
from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    TokenBucketRateLimiter,
    UnsupportedProviderError,
)
from ashare_crawler.providers.eastmoney import EastmoneyProvider
from ashare_crawler.providers.exchange import ExchangeProvider
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.providers.sina import SinaProvider
from ashare_crawler.providers.tencent import TencentProvider
from ashare_crawler.providers.ths import THSProvider
from ashare_crawler.providers.xueqiu import XueqiuProvider

__all__ = [
    "AuthRequiredError",
    "BaoStockProvider",
    "BaseProvider",
    "EastmoneyProvider",
    "ExchangeProvider",
    "FailoverRouter",
    "ProviderCapabilities",
    "ProviderError",
    "RateLimitError",
    "SinaProvider",
    "THSProvider",
    "TencentProvider",
    "TokenBucketRateLimiter",
    "UnsupportedProviderError",
    "XueqiuProvider",
]
