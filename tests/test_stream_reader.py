"""
Unit tests for RestApiStreamReader that don't need a running SparkSession --
just the class itself, a parsed config, and the local mock HTTP server.
"""

from pyspark.sql.types import StructType

from spark_rest_api_reader.config import parse_config
from spark_rest_api_reader.datasource import RestApiStreamReader


def _reader(mock_api_server, handler, **extra_options):
    server = mock_api_server(handler)
    options = {"url": f"{server.base_url}/items"}
    options.update(extra_options)
    config = parse_config(options)
    return RestApiStreamReader(config, StructType([])), server


def test_latest_offset_new_signature_uses_restored_start_offset(mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1}]}, {}

    reader, server = _reader(
        mock_api_server,
        handler,
        stream_cursor_field="updated_at",
        stream_cursor_param="updated_since",
        stream_initial_value="0",
    )

    # Fresh instance -- self._current_cursor is "0" (stream_initial_value),
    # exactly as it would be after a real process restart. The *new*
    # admission-control signature must use the restored checkpoint offset
    # passed in as `start`, not the fresh instance's reset in-memory state.
    restored_start = {"cursor": "999"}
    offset = reader.latestOffset(restored_start, None)

    assert server.requests_seen[-1]["query"]["updated_since"] == "999"
    assert offset["cursor"] == "999"  # no records advance it further here


def test_latest_offset_legacy_zero_arg_uses_in_memory_cursor(mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1}]}, {}

    reader, server = _reader(
        mock_api_server,
        handler,
        stream_cursor_field="updated_at",
        stream_cursor_param="updated_since",
        stream_initial_value="0",
    )
    reader._current_cursor = "42"

    offset = reader.latestOffset()  # legacy zero-arg call convention

    assert server.requests_seen[-1]["query"]["updated_since"] == "42"
    assert offset["cursor"] == "42"


def test_latest_offset_advances_cursor_from_new_records(mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "updated_at": "2024-01-05"}]}, {}

    reader, server = _reader(
        mock_api_server,
        handler,
        stream_cursor_field="updated_at",
        stream_cursor_param="updated_since",
        stream_initial_value="2024-01-01",
    )

    offset = reader.latestOffset({"cursor": "2024-01-01"}, None)
    assert offset["cursor"] == "2024-01-05"


def test_stream_cursor_field_supports_dot_path(mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "meta": {"updated_at": "2024-01-05"}}]}, {}

    reader, server = _reader(
        mock_api_server,
        handler,
        stream_cursor_field="meta.updated_at",
        stream_cursor_param="updated_since",
        stream_initial_value="2024-01-01",
    )

    offset = reader.latestOffset({"cursor": "2024-01-01"}, None)
    assert offset["cursor"] == "2024-01-05"


def test_cursor_is_greater_string_mode_matches_documented_limitation(mock_api_server):
    reader, _ = _reader(mock_api_server, lambda p, q, h: (200, {"results": []}, {}))
    # Documented limitation: without stream_cursor_is_numeric, comparison is
    # lexicographic, so crossing a digit-count boundary compares backwards.
    assert reader._cursor_is_greater(9, 10) is True
    assert reader._cursor_is_greater(10, 9) is False


def test_cursor_is_greater_numeric_mode_compares_correctly(mock_api_server):
    reader, _ = _reader(
        mock_api_server, lambda p, q, h: (200, {"results": []}, {}), stream_cursor_is_numeric="true"
    )
    assert reader._cursor_is_greater(10, 9) is True
    assert reader._cursor_is_greater(9, 10) is False


def test_cursor_is_greater_first_value_always_wins(mock_api_server):
    reader, _ = _reader(mock_api_server, lambda p, q, h: (200, {"results": []}, {}))
    assert reader._cursor_is_greater("anything", None) is True
