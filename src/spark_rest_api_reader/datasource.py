"""
The Spark Python Data Source implementation: registers as format "rest_api"
and supports both batch (`spark.read.format("rest_api")`) and streaming
(`spark.readStream.format("rest_api")`) reads of any GET endpoint.

See README.md for the full option reference.
"""

from __future__ import annotations

import inspect

from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceStreamReader,
    InputPartition,
)

from .auth import build_auth_strategy
from .config import parse_config
from .errors import build_response_checker
from .formats import BodyParser
from .http_client import RateLimiter, build_client, get_with_retry
from .pagination import RequestSpec, build_pagination_strategy
from .records import extract_records, flatten_record, get_by_dot_path
from .rows import record_to_row
from .schema import ensure_rescue_column_declared, resolve_schema


class ApiPartition(InputPartition):
    def __init__(
        self, extra_params: dict, url_override: str | None = None, use_pagination: bool = True
    ):
        self.extra_params = extra_params
        self.url_override = url_override
        self.use_pagination = use_pagination


class RestApiReader(DataSourceReader):
    def __init__(self, config, schema):
        ensure_rescue_column_declared(schema, config.rescued_data_column)
        self.config = config
        self.schema = schema
        self.auth = build_auth_strategy(config.auth)
        self.body_parser = BodyParser.from_config(config)
        self.pagination = build_pagination_strategy(
            config.pagination, config.records_path, self.body_parser
        )
        self.check_response = build_response_checker(config.error_path, config.response_validator)

    def partitions(self):
        pcfg = self.config.partitioning

        if pcfg.partitions is not None:
            result = []
            for entry in pcfg.partitions:
                entry = dict(entry)
                url_override = entry.pop("_url", None)
                result.append(ApiPartition(entry, url_override=url_override, use_pagination=True))
            return result

        if pcfg.pages is not None:
            page_param = self.config.pagination.page_param
            start = self.config.pagination.start_page
            return [
                ApiPartition({page_param: p}, use_pagination=False)
                for p in range(start, start + pcfg.pages)
            ]

        return [ApiPartition({}, use_pagination=True)]

    def read(self, partition: ApiPartition):  # type: ignore[override]
        limiter = RateLimiter(self.config.requests_per_second)

        headers, base_params = self.auth.apply(self.config.headers, self.config.query_params)
        params = dict(base_params)
        params.update(partition.extra_params)
        url = partition.url_override or self.config.url

        request = (
            self.pagination.first(url, params)
            if partition.use_pagination
            else RequestSpec(url, params)
        )

        with build_client(self.config) as client:
            for page_index in range(self.config.pagination.max_pages_per_partition):
                limiter.wait()
                resp = get_with_retry(
                    client, request.url, params=request.params, headers=headers, config=self.config
                )
                resp.raise_for_status()
                body = self.body_parser(resp)
                if self.check_response:
                    self.check_response(body, request.url)
                records = extract_records(body, self.config.records_path)
                if self.config.flatten:
                    records = [flatten_record(r) if isinstance(r, dict) else r for r in records]
                for record in records:
                    yield record_to_row(
                        record,
                        self.schema,
                        self.config.rescued_data_column,
                        self.config.fail_on_new_fields,
                    )

                if not partition.use_pagination:
                    break
                next_request = self.pagination.next(request, resp, page_index)
                if next_request is None:
                    break
                request = next_request


class StreamPartition(InputPartition):
    def __init__(self, records: list):
        self.records = records


class RestApiStreamReader(DataSourceStreamReader):
    """
    Incremental reads driven by a high-water-mark cursor field in the
    response body (e.g. `updated_at`), sent back upstream as a query param
    on the next micro-batch (e.g. `updated_since`). One partition per
    micro-batch: simple and correct, at the cost of intra-batch parallelism.

    `latestOffset` accepts `*args` to support both calling conventions
    PySpark uses depending on the installed version: the admission-control
    signature `latestOffset(start, limit)` (pyspark >= 4.2, selected by the
    streaming source runner via `inspect.signature` -- a declared parameter
    count of 0 means legacy, anything else means new), and the legacy
    zero-arg `latestOffset()`. Only the new signature actually receives the
    restored checkpoint offset as `start`, so only it can resume correctly
    after a query restart. On the legacy signature the cursor can only be
    tracked in-memory (`self._current_cursor`), which does NOT survive a
    restart -- that's a real limitation on pyspark < 4.2, not a crash: the
    query still runs, it just restarts from `stream_initial_value` again.
    """

    def __init__(self, config, schema):
        ensure_rescue_column_declared(schema, config.rescued_data_column)
        self.config = config
        self.schema = schema
        self.auth = build_auth_strategy(config.auth)
        self.body_parser = BodyParser.from_config(config)
        self.pagination = build_pagination_strategy(
            config.pagination, config.records_path, self.body_parser
        )
        self.check_response = build_response_checker(config.error_path, config.response_validator)
        self._pending: list = []
        self._current_cursor = config.stream.initial_value

    def initialOffset(self) -> dict:
        return {"cursor": self.config.stream.initial_value}

    def latestOffset(self, *args) -> dict:
        legacy_call = not args
        start = args[0] if args else {"cursor": self._current_cursor}
        since = start.get("cursor", self.config.stream.initial_value)

        params = dict(self.config.query_params)
        if self.config.stream.cursor_param:
            params[self.config.stream.cursor_param] = since
        headers, params = self.auth.apply(self.config.headers, params)

        request = self.pagination.first(self.config.url, params)
        records: list = []
        max_seen = None

        with build_client(self.config) as client:
            for page_index in range(self.config.pagination.max_pages_per_partition):
                resp = get_with_retry(
                    client, request.url, params=request.params, headers=headers, config=self.config
                )
                resp.raise_for_status()
                body = self.body_parser(resp)
                if self.check_response:
                    self.check_response(body, request.url)
                page_records = extract_records(body, self.config.records_path)
                if self.config.flatten:
                    page_records = [
                        flatten_record(r) if isinstance(r, dict) else r for r in page_records
                    ]
                records.extend(page_records)

                if self.config.stream.cursor_field:
                    for record in page_records:
                        if not isinstance(record, dict):
                            continue
                        value = get_by_dot_path(record, self.config.stream.cursor_field)
                        if value is not None and self._cursor_is_greater(value, max_seen):
                            max_seen = value

                next_request = self.pagination.next(request, resp, page_index)
                if next_request is None:
                    break
                request = next_request

        end_cursor = max_seen if max_seen is not None else since
        self._pending = records
        if legacy_call:
            self._current_cursor = end_cursor
        return {"cursor": end_cursor}

    def _cursor_is_greater(self, candidate, current) -> bool:
        if current is None:
            return True
        if self.config.stream.cursor_is_numeric:
            try:
                return float(candidate) > float(current)
            except (TypeError, ValueError):
                pass
        return str(candidate) > str(current)

    def partitions(self, start: dict, end: dict):
        return [StreamPartition(self._pending)]

    def read(self, partition: StreamPartition):  # type: ignore[override]
        for record in partition.records:
            yield record_to_row(
                record, self.schema, self.config.rescued_data_column, self.config.fail_on_new_fields
            )

    def commit(self, end: dict) -> None:
        self._pending = []


class RestApiDataSource(DataSource):
    # Optional hook for APIs that report failures inside an HTTP 200 body in
    # a way the 'error_path' option can't express. Subclass, attach a
    # function, and register the subclass (under its own name()):
    #
    #     class ArcGisDataSource(RestApiDataSource):
    #         @classmethod
    #         def name(cls):
    #             return "arcgis_rest"
    #
    #         @staticmethod
    #         def response_validator(body):
    #             if isinstance(body, dict) and "error" in body:
    #                 return f"ArcGIS error: {body['error']}"
    #
    #     spark.dataSource.register(ArcGisDataSource)
    #
    # The validator gets the parsed body of every page (including the schema
    # inference sample) and returns an error message to fail the read, or
    # None to accept the response. This must be a subclass attribute rather
    # than an .option() because option values are plain strings, and because
    # DataSource code runs in worker processes: a subclass defined in a
    # notebook is cloudpickled by value at register() time, so the attached
    # function travels with it -- module-level state does not.
    response_validator = None

    @classmethod
    def name(cls) -> str:
        return "rest_api"

    def _resolved_validator(self):
        raw = inspect.getattr_static(type(self), "response_validator", None)
        if raw is None:
            return None
        if isinstance(raw, staticmethod):
            return raw.__func__
        if isinstance(raw, classmethod):
            return raw.__get__(None, type(self))
        return raw

    def _config(self):
        return parse_config(self.options, response_validator=self._resolved_validator())

    def schema(self):
        return resolve_schema(self._config())

    def reader(self, schema) -> RestApiReader:
        return RestApiReader(self._config(), schema)

    def streamReader(self, schema) -> RestApiStreamReader:
        return RestApiStreamReader(self._config(), schema)
