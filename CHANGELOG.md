# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 0.3.0 - 2026-08-20

### Added

- In-band error detection for APIs that report failure inside a `200 OK`
  response (e.g. ArcGIS): the `error_path` option fails the read when a dot
  path in the body resolves to a non-null value, and a `response_validator`
  static method on a `RestApiDataSource` subclass supports arbitrary
  per-page validation. Every page of every request is checked, including the
  schema-inference sample.

## 0.2.0 - 2026-08-20

### Added

- `csv` and `xml` response formats (`response_format`), with `csv_delimiter`
  and `xml_attribute_prefix` options. Records extraction, schemas,
  pagination stop-conditions, and dot paths work the same on all formats.
- Auto Loader-style schema inference: `infer_schema`, `infer_sample_size`,
  `infer_column_types`, and `schema_hints`.
- `StructType`-first schemas: pass a `StructType` via `.schema(...)`, or its
  JSON representation through the `schema` option (DDL strings still
  accepted for back-compat).

## 0.1.0 - 2026-07-24

### Added

- Initial release: a generic Spark Python Data Source (`rest_api` format)
  for reading GET REST APIs into DataFrames, batch or streaming, on
  Spark 4.0+ / DBR 15.4+.
- Auth: `none`, `basic`, `bearer`, `api_key` (header or query), `header`,
  and `oauth2_client_credentials` with lazy per-executor token caching.
- Pagination: `page_number`, `offset_limit`, `cursor`, and `link_header`,
  plus a `max_pages_per_partition` safety valve.
- Partitioning: explicit `partitions` (JSON array merged into query params,
  with per-partition `_url` override) or auto-generated page-range
  partitions via `pages`.
- Records extraction via `records_path` dot paths and optional `flatten`.
- Schema drift handling: `rescued_data_column` and `fail_on_new_fields`.
- Streaming reads driven by a response cursor field
  (`stream_cursor_field` / `stream_cursor_param`), with
  checkpoint/restart-safe offsets on pyspark >= 4.2.
- HTTP layer built on `httpx` and `tenacity`: retries with exponential
  backoff, `Retry-After` support, per-partition rate limiting, proxies,
  custom CA bundles.

Versions 0.1.0–0.3.0 predate the public repository; their history is
recorded here but the repository starts at 0.3.0.
