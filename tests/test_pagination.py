from spark_rest_api_reader.config import PaginationConfig
from spark_rest_api_reader.pagination import (
    CursorPagination,
    LinkHeaderPagination,
    NoPagination,
    OffsetLimitPagination,
    PageNumberPagination,
    build_pagination_strategy,
)


def test_no_pagination_never_has_next(response_factory):
    strategy = NoPagination()
    req = strategy.first("https://api.example.com/items", {})
    assert req.params == {}
    assert strategy.next(req, response_factory({"results": []}), 0) is None


def test_page_number_pagination_increments(response_factory):
    strategy = PageNumberPagination(
        page_param="page", start_page=1, page_size_param="size", page_size=50
    )
    req = strategy.first("https://api.example.com/items", {})
    assert req.params == {"page": 1, "size": 50}

    resp = response_factory({"results": [{"id": 1}]})
    next_req = strategy.next(req, resp, 0)
    assert next_req.params["page"] == 2


def test_page_number_pagination_stops_on_empty_page(response_factory):
    strategy = PageNumberPagination(
        page_param="page", start_page=1, page_size_param=None, page_size=None
    )
    req = strategy.first("https://api.example.com/items", {})
    resp = response_factory({"results": []})
    assert strategy.next(req, resp, 0) is None


def test_page_number_pagination_stops_on_empty_top_level_list(response_factory):
    strategy = PageNumberPagination(
        page_param="page", start_page=1, page_size_param=None, page_size=None
    )
    req = strategy.first("https://api.example.com/items", {})
    resp = response_factory([])
    assert strategy.next(req, resp, 0) is None


def test_page_number_pagination_stops_on_non_json_body(response_factory):
    # e.g. a 204/empty final page -- must stop, not keep incrementing forever.
    import httpx

    strategy = PageNumberPagination(
        page_param="page", start_page=1, page_size_param=None, page_size=None
    )
    req = strategy.first("https://api.example.com/items", {})
    resp = httpx.Response(200, content=b"")
    assert strategy.next(req, resp, 0) is None


def test_page_number_pagination_respects_records_path():
    strategy = PageNumberPagination(
        page_param="page",
        start_page=1,
        page_size_param=None,
        page_size=None,
        records_path="envelope.payload",
    )
    req = strategy.first("https://api.example.com/items", {})

    # Full nested page: must NOT be misread as empty just because the top
    # level / common wrapper keys don't hold anything.
    import json as _json

    import httpx

    full = httpx.Response(
        200, content=_json.dumps({"envelope": {"payload": [{"id": 1}, {"id": 2}]}}).encode()
    )
    next_req = strategy.next(req, full, 0)
    assert next_req is not None
    assert next_req.params["page"] == 2

    # Genuinely empty nested page: must stop.
    empty = httpx.Response(200, content=_json.dumps({"envelope": {"payload": []}}).encode())
    assert strategy.next(next_req, empty, 1) is None


def test_offset_limit_pagination_stops_on_short_page(response_factory):
    strategy = OffsetLimitPagination(
        offset_param="offset", limit_param="limit", limit=2, start_offset=0
    )
    req = strategy.first("https://api.example.com/items", {})
    assert req.params == {"offset": 0, "limit": 2}

    full_page = response_factory({"results": [{"id": 1}, {"id": 2}]})
    next_req = strategy.next(req, full_page, 0)
    assert next_req.params["offset"] == 2

    short_page = response_factory({"results": [{"id": 3}]})
    assert strategy.next(next_req, short_page, 1) is None


def test_offset_limit_pagination_respects_records_path():
    import json as _json

    import httpx

    strategy = OffsetLimitPagination(
        offset_param="offset",
        limit_param="limit",
        limit=2,
        start_offset=0,
        records_path="envelope.payload",
    )
    req = strategy.first("https://api.example.com/items", {})

    # A full page nested under a custom envelope must NOT be misread as a
    # short page just because extract_records(body, None) would've wrapped
    # the whole envelope as a single "record".
    full = httpx.Response(
        200, content=_json.dumps({"envelope": {"payload": [{"id": 1}, {"id": 2}]}}).encode()
    )
    next_req = strategy.next(req, full, 0)
    assert next_req is not None
    assert next_req.params["offset"] == 2

    short = httpx.Response(
        200, content=_json.dumps({"envelope": {"payload": [{"id": 3}]}}).encode()
    )
    assert strategy.next(next_req, short, 1) is None


def test_cursor_pagination_follows_next_cursor(response_factory):
    strategy = CursorPagination(cursor_param="cursor", next_cursor_path="meta.next")
    req = strategy.first("https://api.example.com/items", {})

    resp = response_factory({"meta": {"next": "abc"}, "results": [{"id": 1}]})
    next_req = strategy.next(req, resp, 0)
    assert next_req.params["cursor"] == "abc"

    final_resp = response_factory({"meta": {"next": None}, "results": [{"id": 2}]})
    assert strategy.next(next_req, final_resp, 1) is None


def test_cursor_pagination_does_not_stop_on_zero_or_false_cursor(response_factory):
    strategy = CursorPagination(cursor_param="cursor", next_cursor_path="meta.next")
    req = strategy.first("https://api.example.com/items", {})

    zero_resp = response_factory({"meta": {"next": 0}, "results": [{"id": 1}]})
    next_req = strategy.next(req, zero_resp, 0)
    assert next_req is not None
    assert next_req.params["cursor"] == 0

    false_resp = response_factory({"meta": {"next": False}, "results": [{"id": 1}]})
    next_req2 = strategy.next(req, false_resp, 0)
    assert next_req2 is not None
    assert next_req2.params["cursor"] is False


def test_cursor_pagination_stops_on_empty_string_cursor(response_factory):
    strategy = CursorPagination(cursor_param="cursor", next_cursor_path="meta.next")
    req = strategy.first("https://api.example.com/items", {})
    resp = response_factory({"meta": {"next": ""}, "results": [{"id": 1}]})
    assert strategy.next(req, resp, 0) is None


def test_link_header_pagination_follows_next_url(response_factory):
    strategy = LinkHeaderPagination()
    req = strategy.first("https://api.example.com/items", {})

    resp = response_factory(
        {"results": [{"id": 1}]},
        headers={"Link": '<https://api.example.com/items?page=2>; rel="next"'},
    )
    next_req = strategy.next(req, resp, 0)
    assert next_req.url == "https://api.example.com/items?page=2"

    last_resp = response_factory({"results": [{"id": 2}]})
    assert strategy.next(next_req, last_resp, 1) is None


def test_build_pagination_strategy_dispatch():
    assert isinstance(
        build_pagination_strategy(PaginationConfig(pagination_type="none")), NoPagination
    )
    assert isinstance(
        build_pagination_strategy(PaginationConfig(pagination_type="page_number")),
        PageNumberPagination,
    )
    assert isinstance(
        build_pagination_strategy(PaginationConfig(pagination_type="offset_limit")),
        OffsetLimitPagination,
    )
    assert isinstance(
        build_pagination_strategy(
            PaginationConfig(pagination_type="cursor", next_cursor_path="meta.next")
        ),
        CursorPagination,
    )
    assert isinstance(
        build_pagination_strategy(PaginationConfig(pagination_type="link_header")),
        LinkHeaderPagination,
    )
