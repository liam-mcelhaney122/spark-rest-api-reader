import pytest

from spark_rest_api_reader.config import ConfigError, parse_config


def test_requires_url():
    with pytest.raises(ConfigError, match="url"):
        parse_config({})


def test_defaults():
    cfg = parse_config({"url": "https://api.example.com/items"})
    assert cfg.auth.auth_type == "none"
    assert cfg.pagination.pagination_type == "none"
    assert cfg.timeout == 30.0
    assert cfg.max_retries == 3
    assert cfg.verify_ssl is True
    assert cfg.partitioning.partitions is None
    assert cfg.partitioning.pages is None
    assert cfg.rescued_data_column is None
    assert cfg.fail_on_new_fields is False


def test_rescue_and_fail_on_new_fields_options_parsed():
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "rescued_data_column": "_rescued_data",
            "fail_on_new_fields": "true",
        }
    )
    assert cfg.rescued_data_column == "_rescued_data"
    assert cfg.fail_on_new_fields is True


def test_json_options_parsed():
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "headers": '{"X-Foo": "bar"}',
            "query_params": '{"limit": 5}',
            "partitions": '[{"region": "us"}, {"region": "eu"}]',
        }
    )
    assert cfg.headers == {"X-Foo": "bar"}
    assert cfg.query_params == {"limit": 5}
    assert cfg.partitioning.partitions == [{"region": "us"}, {"region": "eu"}]


def test_bad_json_raises():
    with pytest.raises(ConfigError, match="valid JSON"):
        parse_config({"url": "https://api.example.com/items", "headers": "{not json}"})


def test_bool_and_int_coercion():
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "verify_ssl": "false",
            "flatten": "true",
            "max_retries": "7",
            "requests_per_second": "2.5",
        }
    )
    assert cfg.verify_ssl is False
    assert cfg.flatten is True
    assert cfg.max_retries == 7
    assert cfg.requests_per_second == 2.5


@pytest.mark.parametrize(
    "auth_type,extra,missing",
    [
        ("basic", {}, "username"),
        ("bearer", {}, "token"),
        ("api_key", {}, "api_key_value"),
        ("oauth2_client_credentials", {}, "oauth_token_url"),
    ],
)
def test_auth_type_requires_fields(auth_type, extra, missing):
    options = {"url": "https://api.example.com/items", "auth_type": auth_type, **extra}
    with pytest.raises(ConfigError):
        parse_config(options)


def test_invalid_auth_type():
    with pytest.raises(ConfigError, match="auth_type"):
        parse_config({"url": "https://api.example.com/items", "auth_type": "nonsense"})


def test_invalid_pagination_type():
    with pytest.raises(ConfigError, match="pagination_type"):
        parse_config({"url": "https://api.example.com/items", "pagination_type": "nonsense"})


def test_cursor_pagination_requires_next_cursor_path():
    with pytest.raises(ConfigError, match="next_cursor_path"):
        parse_config({"url": "https://api.example.com/items", "pagination_type": "cursor"})


def test_retry_status_codes_default():
    cfg = parse_config({"url": "https://api.example.com/items"})
    assert cfg.retry_status_codes == [429, 500, 502, 503, 504]


def test_retry_status_codes_string_ints_are_coerced():
    cfg = parse_config(
        {"url": "https://api.example.com/items", "retry_status_codes": '["429", "503"]'}
    )
    assert cfg.retry_status_codes == [429, 503]
    assert all(isinstance(c, int) for c in cfg.retry_status_codes)


def test_retry_status_codes_non_numeric_entry_raises():
    with pytest.raises(ConfigError, match="retry_status_codes"):
        parse_config({"url": "https://api.example.com/items", "retry_status_codes": '["oops"]'})


def test_retry_status_codes_non_list_raises():
    with pytest.raises(ConfigError, match="retry_status_codes"):
        parse_config({"url": "https://api.example.com/items", "retry_status_codes": '{"a": 1}'})


def test_partitions_entry_must_be_object():
    with pytest.raises(ConfigError, match="index 0"):
        parse_config({"url": "https://api.example.com/items", "partitions": '["us", "eu"]'})


def test_partitions_entry_error_names_the_offending_index():
    with pytest.raises(ConfigError, match="index 1"):
        parse_config(
            {
                "url": "https://api.example.com/items",
                "partitions": '[{"region": "us"}, "eu"]',
            }
        )


def test_response_format_default_and_validation():
    cfg = parse_config({"url": "https://api.example.com/items"})
    assert cfg.response_format == "json"
    assert cfg.csv_delimiter == ","
    assert cfg.xml_attribute_prefix == "_"
    assert cfg.infer_column_types is True

    with pytest.raises(ConfigError, match="response_format"):
        parse_config({"url": "https://api.example.com/items", "response_format": "yaml"})


def test_csv_with_records_path_raises():
    with pytest.raises(ConfigError, match="records_path"):
        parse_config(
            {
                "url": "https://api.example.com/items",
                "response_format": "csv",
                "records_path": "data",
            }
        )


def test_csv_with_cursor_pagination_raises():
    with pytest.raises(ConfigError, match="csv"):
        parse_config(
            {
                "url": "https://api.example.com/items",
                "response_format": "csv",
                "pagination_type": "cursor",
                "next_cursor_path": "meta.next",
            }
        )


def test_schema_hints_require_infer_schema():
    with pytest.raises(ConfigError, match="infer_schema"):
        parse_config({"url": "https://api.example.com/items", "schema_hints": "id long"})


def test_schema_hints_conflict_with_schema_option():
    with pytest.raises(ConfigError, match="schema_hints"):
        parse_config(
            {
                "url": "https://api.example.com/items",
                "schema": "id int",
                "schema_hints": "id long",
                "infer_schema": "true",
            }
        )
