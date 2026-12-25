"""Multi-platform data providers and failover router."""

from ashare_crawler.providers.baostock import BaoStockProvider
from ashare_crawler.providers.base import (
    AsyncHttpClient,
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
    RateLimitError,
    TokenBucketRateLimiter,
    UnsupportedProviderError,
)
from ashare_crawler.providers.cookie_store import (
    CookieStore,
    extract_cookie_keys,
    mask_cookie,
    normalize_cookie,
)
from ashare_crawler.providers.eastmoney import EastmoneyProvider
from ashare_crawler.providers.eltdx import EltdxProvider
from ashare_crawler.providers.exchange import ExchangeProvider
from ashare_crawler.providers.market_valuation import MarketValuationProvider
from ashare_crawler.providers.proxy_pool import (
    ClashSubscriptionManager,
    ProxyPoolClient,
    ProxySlot,
    mask_proxy_url,
)
from ashare_crawler.providers.router import FailoverRouter
from ashare_crawler.providers.tencent import TencentProvider
from ashare_crawler.providers.ths import THSProvider
from ashare_crawler.providers.xueqiu import XueqiuProvider

__all__ = [
    "AsyncHttpClient",
    "AuthRequiredError",
    "BaoStockProvider",
    "BaseProvider",
    "ClashSubscriptionManager",
    "CookieStore",
    "EastmoneyProvider",
    "EltdxProvider",
    "ExchangeProvider",
    "FailoverRouter",
    "MarketValuationProvider",
    "ProviderCapabilities",
    "ProviderError",
    "ProxyPoolClient",
    "ProxySlot",
    "RateLimitError",
    "THSProvider",
    "TencentProvider",
    "TokenBucketRateLimiter",
    "UnsupportedProviderError",
    "XueqiuProvider",
    "extract_cookie_keys",
    "mask_cookie",
    "mask_proxy_url",
    "normalize_cookie",
]
