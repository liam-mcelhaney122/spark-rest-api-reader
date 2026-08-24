"""
Pagination strategies: given the response to the request just made, decide
whether there's a next page and, if so, what the next request should look
like (either different query params against the same URL, or a whole new
URL as with RFC 5988 Link-header pagination).
"""

from __future__ import annotations

import httpx

from .config import ConfigError, PaginationConfig
from .formats import BodyParser
from .records import extract_records, get_by_dot_path


def _default_body_parser():
    return BodyParser("json")


class RequestSpec:
    """Describes one HTTP request: a URL plus query params."""

    __slots__ = ("url", "params")

    def __init__(self, url: str, params: dict):
        self.url = url
        self.params = params


class PaginationStrategy:
    body_parser: BodyParser | None = None

    def first(self, url: str, params: dict) -> RequestSpec:
        return RequestSpec(url, dict(params))

    def _parse_body(self, response: httpx.Response):
        """Parse the body per the configured response_format, or None if the
        body is unparseable (e.g. an empty 204 on the true last page)."""
        parser = self.body_parser or _default_body_parser()
        try:
            return parser(response)
        except ValueError:
            return None

    def next(
        self, prev: RequestSpec, response: httpx.Response, page_index: int
    ) -> RequestSpec | None:
        """Return the next RequestSpec, or None if there are no more pages."""
        return None


class NoPagination(PaginationStrategy):
    pass


class PageNumberPagination(PaginationStrategy):
    def __init__(
        self,
        page_param: str,
        start_page: int,
        page_size_param: str | None,
        page_size: int | None,
        records_path: str | None = None,
        body_parser: BodyParser | None = None,
    ):
        self.page_param = page_param
        self.start_page = start_page
        self.page_size_param = page_size_param
        self.page_size = page_size
        self.records_path = records_path
        self.body_parser = body_parser

    def first(self, url: str, params: dict) -> RequestSpec:
        params = dict(params)
        params[self.page_param] = self.start_page
        if self.page_size_param and self.page_size is not None:
            params[self.page_size_param] = self.page_size
        return RequestSpec(url, params)

    def next(
        self, prev: RequestSpec, response: httpx.Response, page_index: int
    ) -> RequestSpec | None:
        body = self._parse_body(response)
        if body is None or not extract_records(body, self.records_path):
            return None
        params = dict(prev.params)
        params[self.page_param] = int(prev.params.get(self.page_param, self.start_page)) + 1
        return RequestSpec(prev.url, params)


class OffsetLimitPagination(PaginationStrategy):
    def __init__(
        self,
        offset_param: str,
        limit_param: str,
        limit: int,
        start_offset: int,
        records_path: str | None = None,
        body_parser: BodyParser | None = None,
    ):
        self.offset_param = offset_param
        self.limit_param = limit_param
        self.limit = limit
        self.start_offset = start_offset
        self.records_path = records_path
        self.body_parser = body_parser

    def first(self, url: str, params: dict) -> RequestSpec:
        params = dict(params)
        params[self.offset_param] = self.start_offset
        params[self.limit_param] = self.limit
        return RequestSpec(url, params)

    def next(
        self, prev: RequestSpec, response: httpx.Response, page_index: int
    ) -> RequestSpec | None:
        body = self._parse_body(response)
        if body is None:
            return None
        records = extract_records(body, self.records_path)
        if len(records) < self.limit:
            return None
        params = dict(prev.params)
        params[self.offset_param] = (
            int(prev.params.get(self.offset_param, self.start_offset)) + self.limit
        )
        return RequestSpec(prev.url, params)


class CursorPagination(PaginationStrategy):
    def __init__(
        self, cursor_param: str, next_cursor_path: str, body_parser: BodyParser | None = None
    ):
        self.cursor_param = cursor_param
        self.next_cursor_path = next_cursor_path
        self.body_parser = body_parser

    def next(
        self, prev: RequestSpec, response: httpx.Response, page_index: int
    ) -> RequestSpec | None:
        body = self._parse_body(response)
        if body is None:
            return None
        next_cursor = get_by_dot_path(body, self.next_cursor_path)
        # Only a genuinely absent/empty cursor means "done" -- a falsy-but-real
        # value like 0 or False (a legitimate offset/id) must not stop early.
        # Deliberately not `next_cursor in (None, "", 0)`: `in` uses `==`, and
        # `False == 0` is True, so that form would wrongly stop on 0 or False.
        if next_cursor is None or next_cursor == "":
            return None
        params = dict(prev.params)
        params[self.cursor_param] = next_cursor
        return RequestSpec(prev.url, params)


class LinkHeaderPagination(PaginationStrategy):
    """Follows the standard `Link: <url>; rel="next"` response header."""

    def next(
        self, prev: RequestSpec, response: httpx.Response, page_index: int
    ) -> RequestSpec | None:
        next_url = response.links.get("next", {}).get("url") if hasattr(response, "links") else None
        if not next_url:
            return None
        return RequestSpec(next_url, {})


def build_pagination_strategy(
    config: PaginationConfig,
    records_path: str | None = None,
    body_parser: BodyParser | None = None,
) -> PaginationStrategy:
    t = config.pagination_type
    if t == "none":
        return NoPagination()
    if t == "page_number":
        return PageNumberPagination(
            config.page_param,
            config.start_page,
            config.page_size_param,
            config.page_size,
            records_path,
            body_parser,
        )
    if t == "offset_limit":
        return OffsetLimitPagination(
            config.offset_param,
            config.limit_param,
            config.limit,
            config.start_offset,
            records_path,
            body_parser,
        )
    if t == "cursor":
        assert config.next_cursor_path is not None  # enforced by parse_config
        return CursorPagination(config.cursor_param, config.next_cursor_path, body_parser)
    if t == "link_header":
        return LinkHeaderPagination()
    raise ConfigError(f"Unknown pagination_type: {t!r}")
