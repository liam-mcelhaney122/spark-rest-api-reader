# spark-rest-api-reader

A generic Spark [Python Data Source](https://spark.apache.org/docs/latest/api/python/tutorial/sql/python_data_source.html)
for pulling data out of any **GET** REST API — returning JSON, CSV, or XML —
and into a DataFrame, batch or streaming, without writing a bespoke connector
for every API.

Requires **Spark 4.0+ / Databricks Runtime 15.4+** (the Python Data Source
API). Not tied to Databricks otherwise — it works with any Spark 4.0+ cluster.

## Why

Every project ends up writing the same HTTP-get + pagination + retry +
auth-header boilerplate to land a REST API into Bronze. This wraps that
boilerplate once, behind Spark options, so pulling a new API is a matter of
configuring `auth_type`/`pagination_type`, not writing new Python.

Built on [`httpx`](https://www.python-httpx.org/) for the HTTP client and
[`tenacity`](https://tenacity.readthedocs.io/) for retry/backoff.

## Install

```bash
pip install spark-rest-api-reader
```

On a Databricks cluster, install it as a cluster library (PyPI source:
`spark-rest-api-reader`) or per-notebook:

```python
%pip install spark-rest-api-reader
```

For air-gapped clusters, build the wheel yourself and upload it as a
cluster library:

```bash
pip install build
python -m build   # produces dist/spark_rest_api_reader-*.whl
```

`pyspark`/`pyarrow` are intentionally **not** pinned as install dependencies —
the cluster already provides them, and pinning risks conflicting with the
runtime's own version. For local development/tests, install `.[dev]` (see
[Development](development.md)).

## Where to go next

- **[Getting started](getting-started.md)** — a quick-start walkthrough,
  secrets handling, and how the library's options are organized.
- **Options reference:**
    - **[Request & auth](options/request.md)** — URL, headers, query params,
      timeouts, retries, proxies, TLS, rate limiting, and every `auth_type`.
    - **[Response formats](options/formats.md)** — `response_format`
      (`json`/`csv`/`xml`) and records extraction (`records_path`, `flatten`).
    - **[Schema](options/schema.md)** — explicit `StructType` schemas,
      inference, type coercion, and schema drift handling.
    - **[Pagination & partitioning](options/pagination.md)** — every
      `pagination_type`, plus how `partitions`/`pages` fan work out across
      Spark.
    - **[Streaming](options/streaming.md)** — incremental cursor-driven
      reads and checkpoint/restart semantics.
    - **[Error handling](options/errors.md)** — catching in-band errors with
      `error_path` and `response_validator`.
- **[Examples](examples.md)** — an annotated tour of the example scripts.
- **[Development](development.md)** — dev setup, running tests, and
  contributing.

## License

[Apache-2.0](https://github.com/liam-mcelhaney122/spark-rest-api-reader/blob/main/LICENSE)
