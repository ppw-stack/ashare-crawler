"""Tonghuashun (同花顺) supplementary concept-board provider."""

import re

import httpx

from ashare_crawler.models.market import BoardType, ConceptBoard
from ashare_crawler.providers.base import (
    AuthRequiredError,
    BaseProvider,
    ProviderCapabilities,
    ProviderError,
)

_CONCEPT_BOARD_RE = re.compile(
    r'href="https?://q\.10jqka\.com\.cn/gn/detail/code/(\d+)/"[^>]*>([^<]+)</a>',
    re.IGNORECASE,
)
_INDUSTRY_BOARD_RE = re.compile(
    r'href="https?://q\.10jqka\.com\.cn/thshy/detail/code/(\d+)/"[^>]*>([^<]+)</a>',
    re.IGNORECASE,
)


class THSProvider(BaseProvider):
    """Supplementary provider for Tonghuashun industry and concept boards."""

    name = "ths"
    capabilities = ProviderCapabilities(
        boards=True,
    )

    def __init__(
        self,
        client: httpx.AsyncClient,
        cookie: str | None = None,
        rate_per_sec: float = 2.0,
    ) -> None:
        super().__init__(client=client, rate_per_sec=rate_per_sec)
        self.cookie = cookie

    async def _fetch_page(self, url: str, pattern: re.Pattern[str], btype: BoardType) -> list[ConceptBoard]:
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
            "Referer": "https://q.10jqka.com.cn/",
        }
        if self.cookie:
            headers["Cookie"] = self.cookie

        await self.limiter.acquire()
        resp = await self.client.get(url, headers=headers)
        if resp.status_code in (401, 403):
            raise AuthRequiredError(f"THS blocked request ({resp.status_code}); set ASHARE_THS_COOKIE")
        resp.raise_for_status()

        html = resp.content.decode("gbk", errors="replace")
        seen: set[str] = set()
        boards: list[ConceptBoard] = []
        for code, name in pattern.findall(html):
            if code in seen:
                continue
            seen.add(code)
            boards.append(
                ConceptBoard(
                    board_code=f"ths_{code}",
                    board_name=name.strip(),
                    board_type=btype,
                    source=self.name,
                )
            )
        return boards

    async def fetch_boards(self, board_type: BoardType | None = None) -> list[ConceptBoard]:
        targets = [board_type] if board_type is not None else [BoardType.INDUSTRY, BoardType.CONCEPT]
        boards: list[ConceptBoard] = []
        for btype in targets:
            if btype == BoardType.INDUSTRY:
                boards.extend(
                    await self._fetch_page("https://q.10jqka.com.cn/thshy/", _INDUSTRY_BOARD_RE, btype)
                )
            else:
                boards.extend(
                    await self._fetch_page("https://q.10jqka.com.cn/gn/", _CONCEPT_BOARD_RE, btype)
                )
        if not boards:
            raise ProviderError("THS returned no parsable boards (possible anti-bot page)")
        return boards
