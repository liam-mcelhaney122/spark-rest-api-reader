"""
Parses and validates the raw (string-only) options dict Spark hands to a
DataSource into a typed, structured configuration object.

All values coming through `.option(...)` calls are plain strings, so every
bool/int/float/JSON option is coerced here, once, in one place.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, overload


class ConfigError(ValueError):
    """Raised when options are missing, malformed, or mutually inconsistent."""


def _get_bool(options: dict, key: str, default: bool) -> bool:
    raw = options.get(key)
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


@overload
def _get_int(options: dict, key: str, default: int) -> int: ...
@overload
def _get_int(options: dict, key: str, default: None) -> int | None: ...
def _get_int(options: dict, key: str, default: int | None) -> int | None:
    raw = options.get(key)
    if raw is None:
        return default
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"Option '{key}' must be an integer, got {raw!r}") from exc


@overload
def _get_float(options: dict, key: str, default: float) -> float: ...
@overload
def _get_float(options: dict, key: str, default: None) -> float | None: ...
def _get_float(options: dict, key: str, default: float | None) -> float | None:
    raw = options.get(key)
    if raw is None:
        return default
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"Option '{key}' must be a number, got {raw!r}") from exc


def _get_json(options: dict, key: str, default: Any) -> Any:
    raw = options.get(key)
    if raw is None:
        return default
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Option '{key}' must be valid JSON, got {raw!r}") from exc


def _get_int_list(options: dict, key: str, default: list) -> list:
    """Like `_get_json` but coerces (and validates) every element to int.

    Guards against a plausible typo like `'["429","503"]'` (JSON string
    elements instead of ints), which would otherwise parse without error
    and then silently never match `resp.status_code in retry_status_codes`.
    """
    raw = _get_json(options, key, None)
    if raw is None:
        return default
    if not isinstance(raw, list):
        raise ConfigError(f"Option '{key}' must be a JSON array of status codes, got {raw!r}")
    result = []
    for i, item in enumerate(raw):
        try:
            result.append(int(item))
        except (TypeError, ValueError) as exc:
            raise ConfigError(
                f"Option '{key}' entry at index {i} must be an integer status code, got {item!r}"
            ) from exc
    return result


@dataclass
class AuthConfig:
    auth_type: str = "none"
    username: str | None = None
    password: str | None = None
    token: str | None = None
    api_key_value: str | None = None
    api_key_name: str = "X-API-Key"
    api_key_location: str = "header"  # header | query
    headers: dict = field(default_factory=dict)  # generic auth headers
    oauth_token_url: str | None = None
    oauth_client_id: str | None = None
    oauth_client_secret: str | None = None
    oauth_scope: str | None = None
    oauth_audience: str | None = None
    oauth_extra_params: dict = field(default_factory=dict)
    oauth_client_auth_mode: str = "basic"  # basic | body
    oauth_token_field: str = "access_token"
    oauth_expires_in_field: str = "expires_in"


@dataclass
class PaginationConfig:
    pagination_type: str = "none"  # none | page_number | offset_limit | cursor | link_header
    page_param: str = "page"
    start_page: int = 1
    page_size_param: str | None = None
    page_size: int | None = None
    offset_param: str = "offset"
    limit_param: str = "limit"
    limit: int = 100
    start_offset: int = 0
    cursor_param: str = "cursor"
    next_cursor_path: str | None = None
    max_pages_per_partition: int = 10_000


@dataclass
class PartitionConfig:
    partitions: list | None = None  # explicit list[dict] of param overrides
    pages: int | None = None  # auto-generate one partition per page number


@dataclass
class StreamConfig:
    cursor_field: str | None = None
    cursor_param: str | None = None
    initial_value: str = ""
    cursor_is_numeric: bool = False


@dataclass
class ReaderConfig:
    url: str
    headers: dict
    query_params: dict
    records_path: str | None
    flatten: bool
    response_format: str
    csv_delimiter: str
    xml_attribute_prefix: str
    infer_schema: bool
    infer_column_types: bool
    infer_sample_size: int
    schema_hints: str | None
    schema_ddl: str | None
    rescued_data_column: str | None
    fail_on_new_fields: bool
    error_path: str | None
    response_validator: Callable[[Any], str | None] | None
    timeout: float
    max_retries: int
    backoff_factor: float
    retry_status_codes: list
    verify_ssl: bool
    ca_bundle_path: str | None
    proxies: dict
    requests_per_second: float | None
    auth: AuthConfig
    pagination: PaginationConfig
    partitioning: PartitionConfig
    stream: StreamConfig
    raw_options: dict


_VALID_AUTH_TYPES = {"none", "basic", "bearer", "api_key", "oauth2_client_credentials", "header"}
_VALID_PAGINATION_TYPES = {"none", "page_number", "offset_limit", "cursor", "link_header"}
_VALID_KEY_LOCATIONS = {"header", "query"}
_VALID_RESPONSE_FORMATS = {"json", "csv", "xml"}


def parse_config(
    options: Mapping | None,
    response_validator: Callable[[Any], str | None] | None = None,
) -> ReaderConfig:
    options = dict(options or {})

    if options.get("response_validator") is not None:
        raise ConfigError(
            "'response_validator' cannot be passed as an option -- .option() values are "
            "plain strings, so a function cannot travel through them. Attach it to a "
            "RestApiDataSource subclass instead:\n"
            "    class MyDataSource(RestApiDataSource):\n"
            "        @classmethod\n"
            "        def name(cls): return 'my_rest_api'\n"
            "        @staticmethod\n"
            "        def response_validator(body): ...\n"
            "and register that subclass. For simple error envelopes, the string "
            "'error_path' option may be all you need."
        )

    url = options.get("url")
    if not url:
        raise ConfigError(
            "The 'url' option is required, e.g. .option('url', 'https://api.example.com/v1/items')"
        )

    auth_type = options.get("auth_type", "none").strip().lower()
    if auth_type not in _VALID_AUTH_TYPES:
        raise ConfigError(
            f"'auth_type' must be one of {sorted(_VALID_AUTH_TYPES)}, got {auth_type!r}"
        )

    api_key_location = options.get("api_key_location", "header").strip().lower()
    if api_key_location not in _VALID_KEY_LOCATIONS:
        raise ConfigError(f"'api_key_location' must be one of {sorted(_VALID_KEY_LOCATIONS)}")

    oauth_client_auth_mode = options.get("oauth_client_auth_mode", "basic").strip().lower()
    if oauth_client_auth_mode not in ("basic", "body"):
        raise ConfigError("'oauth_client_auth_mode' must be 'basic' or 'body'")

    if auth_type == "basic" and not (options.get("username") and options.get("password")):
        raise ConfigError("auth_type='basic' requires 'username' and 'password' options")
    if auth_type == "bearer" and not options.get("token"):
        raise ConfigError("auth_type='bearer' requires a 'token' option")
    if auth_type == "api_key" and not options.get("api_key_value"):
        raise ConfigError("auth_type='api_key' requires an 'api_key_value' option")
    if auth_type == "oauth2_client_credentials" and not (
        options.get("oauth_token_url")
        and options.get("oauth_client_id")
        and options.get("oauth_client_secret")
    ):
        raise ConfigError(
            "auth_type='oauth2_client_credentials' requires 'oauth_token_url', "
            "'oauth_client_id', and 'oauth_client_secret' options"
        )

    auth = AuthConfig(
        auth_type=auth_type,
        username=options.get("username"),
        password=options.get("password"),
        token=options.get("token"),
        api_key_value=options.get("api_key_value"),
        api_key_name=options.get("api_key_name", "X-API-Key"),
        api_key_location=api_key_location,
        headers=_get_json(options, "auth_headers", {}),
        oauth_token_url=options.get("oauth_token_url"),
        oauth_client_id=options.get("oauth_client_id"),
        oauth_client_secret=options.get("oauth_client_secret"),
        oauth_scope=options.get("oauth_scope"),
        oauth_audience=options.get("oauth_audience"),
        oauth_extra_params=_get_json(options, "oauth_extra_params", {}),
        oauth_client_auth_mode=oauth_client_auth_mode,
        oauth_token_field=options.get("oauth_token_field", "access_token"),
        oauth_expires_in_field=options.get("oauth_expires_in_field", "expires_in"),
    )

    response_format = options.get("response_format", "json").strip().lower()
    if response_format not in _VALID_RESPONSE_FORMATS:
        raise ConfigError(
            f"'response_format' must be one of {sorted(_VALID_RESPONSE_FORMATS)}, "
            f"got {response_format!r}"
        )
    if response_format == "csv" and options.get("records_path"):
        raise ConfigError(
            "'records_path' cannot be used with response_format='csv' — a CSV body is already "
            "a flat list of records with nothing to path into."
        )

    infer_schema = _get_bool(options, "infer_schema", False)
    schema_hints = options.get("schema_hints")
    if schema_hints and options.get("schema"):
        raise ConfigError(
            "'schema_hints' only applies on top of an inferred schema — it cannot be combined "
            "with the 'schema' option. Fold the hint into the schema itself instead."
        )
    if schema_hints and not infer_schema:
        raise ConfigError(
            "'schema_hints' requires 'infer_schema'='true' — hints are overrides "
            "applied to the inferred schema."
        )

    pagination_type = options.get("pagination_type", "none").strip().lower()
    if pagination_type not in _VALID_PAGINATION_TYPES:
        raise ConfigError(f"'pagination_type' must be one of {sorted(_VALID_PAGINATION_TYPES)}")
    if pagination_type == "cursor" and not options.get("next_cursor_path"):
        raise ConfigError(
            "pagination_type='cursor' requires a 'next_cursor_path' option "
            "(dot path into the response body)"
        )
    if pagination_type == "cursor" and response_format == "csv":
        raise ConfigError(
            "pagination_type='cursor' cannot be used with response_format='csv' — a CSV body "
            "has no envelope for 'next_cursor_path' to resolve into."
        )

    pagination = PaginationConfig(
        pagination_type=pagination_type,
        page_param=options.get("page_param", "page"),
        start_page=_get_int(options, "start_page", 1),
        page_size_param=options.get("page_size_param"),
        page_size=_get_int(options, "page_size", None),
        offset_param=options.get("offset_param", "offset"),
        limit_param=options.get("limit_param", "limit"),
        limit=_get_int(options, "limit", 100),
        start_offset=_get_int(options, "start_offset", 0),
        cursor_param=options.get("cursor_param", "cursor"),
        next_cursor_path=options.get("next_cursor_path"),
        max_pages_per_partition=_get_int(options, "max_pages_per_partition", 10_000),
    )

    partitions = _get_json(options, "partitions", None)
    if partitions is not None:
        if not isinstance(partitions, list):
            raise ConfigError("'partitions' option must be a JSON array of objects")
        for i, entry in enumerate(partitions):
            if not isinstance(entry, dict):
                raise ConfigError(
                    f"'partitions' entry at index {i} must be a JSON object, got {entry!r}"
                )

    partitioning = PartitionConfig(
        partitions=partitions,
        pages=_get_int(options, "pages", None),
    )

    stream = StreamConfig(
        cursor_field=options.get("stream_cursor_field"),
        cursor_param=options.get("stream_cursor_param"),
        initial_value=options.get("stream_initial_value", ""),
        cursor_is_numeric=_get_bool(options, "stream_cursor_is_numeric", False),
    )

    return ReaderConfig(
        url=url,
        headers=_get_json(options, "headers", {}),
        query_params=_get_json(options, "query_params", {}),
        records_path=options.get("records_path"),
        flatten=_get_bool(options, "flatten", False),
        response_format=response_format,
        csv_delimiter=options.get("csv_delimiter", ","),
        xml_attribute_prefix=options.get("xml_attribute_prefix", "_"),
        infer_schema=infer_schema,
        infer_column_types=_get_bool(options, "infer_column_types", True),
        infer_sample_size=_get_int(options, "infer_sample_size", 100),
        schema_hints=schema_hints,
        schema_ddl=options.get("schema"),
        rescued_data_column=options.get("rescued_data_column"),
        fail_on_new_fields=_get_bool(options, "fail_on_new_fields", False),
        error_path=options.get("error_path"),
        response_validator=response_validator,
        timeout=_get_float(options, "timeout", 30.0),
        max_retries=_get_int(options, "max_retries", 3),
        backoff_factor=_get_float(options, "backoff_factor", 0.5),
        retry_status_codes=_get_int_list(options, "retry_status_codes", [429, 500, 502, 503, 504]),
        verify_ssl=_get_bool(options, "verify_ssl", True),
        ca_bundle_path=options.get("ca_bundle_path"),
        proxies=_get_json(options, "proxies", {}),
        requests_per_second=_get_float(options, "requests_per_second", None),
        auth=auth,
        pagination=pagination,
        partitioning=partitioning,
        stream=stream,
        raw_options=options,
    )
