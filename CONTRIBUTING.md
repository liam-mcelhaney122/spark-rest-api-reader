# Contributing

Thanks for your interest in contributing! Bug reports, feature requests, and
pull requests are all welcome.

## Development setup

You need Python 3.10+ and a Java 17 runtime (Spark requires a JVM; the tests
start a real local `SparkSession`).

```bash
git clone https://github.com/liam-mcelhaney122/spark-rest-api-reader.git
cd spark-rest-api-reader
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

## Running the tests

```bash
pytest
```

The tests deliberately avoid mocks where it matters: they spin up a real
local `SparkSession` plus a real local HTTP server, so that requests issued
from PySpark's separate worker processes are exercised end-to-end. The first
run is slow (Spark startup); subsequent tests within the session are fast.

## Lint and type-check

Both run in CI, so run them before pushing:

```bash
ruff check src tests
ruff format --check src tests
mypy
```

## Pull requests

- Open an issue first for anything non-trivial, so the approach can be
  discussed before you invest time in it.
- Keep PRs focused — one change per PR.
- Add or update tests for any behavior change. New options should be covered
  by an end-to-end test against the local HTTP server, following the
  patterns in `tests/`.
- Update the README option reference and `CHANGELOG.md` when you add or
  change user-facing behavior.

## Reporting bugs

Please include the Spark/pyspark version (and DBR version if on Databricks),
the full reader configuration (with secrets redacted), and the complete
error output. The issue template will prompt you for these.
