from spark_rest_api_reader.records import extract_records, flatten_record, get_by_dot_path


def test_get_by_dot_path_nested_dict():
    body = {"meta": {"paging": {"next": "abc123"}}}
    assert get_by_dot_path(body, "meta.paging.next") == "abc123"


def test_get_by_dot_path_missing_returns_none():
    assert get_by_dot_path({"a": {}}, "a.b.c") is None


def test_get_by_dot_path_no_path_returns_body():
    body = {"a": 1}
    assert get_by_dot_path(body, None) is body


def test_get_by_dot_path_through_list_index():
    body = {"items": [{"id": 1}, {"id": 2}]}
    assert get_by_dot_path(body, "items.1.id") == 2


def test_extract_records_top_level_list():
    assert extract_records([{"id": 1}, {"id": 2}], None) == [{"id": 1}, {"id": 2}]


def test_extract_records_common_key_results():
    assert extract_records({"results": [{"id": 1}]}, None) == [{"id": 1}]


def test_extract_records_common_key_data():
    assert extract_records({"data": [{"id": 1}]}, None) == [{"id": 1}]


def test_extract_records_falls_back_to_whole_dict():
    body = {"id": 1, "name": "single"}
    assert extract_records(body, None) == [body]


def test_extract_records_with_explicit_path():
    body = {"envelope": {"payload": [{"id": 1}, {"id": 2}]}}
    assert extract_records(body, "envelope.payload") == [{"id": 1}, {"id": 2}]


def test_extract_records_explicit_path_missing_returns_empty():
    assert extract_records({"envelope": {}}, "envelope.payload") == []


def test_extract_records_explicit_path_scalar_wrapped():
    body = {"envelope": {"payload": {"id": 1}}}
    assert extract_records(body, "envelope.payload") == [{"id": 1}]


def test_flatten_record_nested():
    record = {"id": 1, "address": {"city": "NYC", "geo": {"lat": 1.0, "lon": 2.0}}}
    flat = flatten_record(record)
    assert flat == {"id": 1, "address.city": "NYC", "address.geo.lat": 1.0, "address.geo.lon": 2.0}


def test_flatten_record_leaves_lists_alone():
    record = {"id": 1, "tags": ["a", "b"]}
    assert flatten_record(record) == {"id": 1, "tags": ["a", "b"]}
