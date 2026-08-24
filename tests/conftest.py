import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import httpx
import pytest


def make_response(body, status_code=200, headers=None):
    return httpx.Response(status_code, json=body, headers=headers or {})


@pytest.fixture
def response_factory():
    return make_response


class MockApiServer:
    """
    A real local HTTP server (not an in-process mock) so that requests made
    from separate PySpark executor/worker processes still reach it.

    `handler_fn(path, query_params, headers) -> (status_code, body, response_headers)`

    A dict/list body is sent as JSON; a str/bytes body is sent raw (for
    csv/xml responses), with the Content-Type overridable via the returned
    response headers.
    """

    def __init__(self, handler_fn):
        self.handler_fn = handler_fn
        self.requests_seen = []

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urlparse(self.path)
                query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                outer.requests_seen.append(
                    {"path": parsed.path, "query": query, "headers": dict(self.headers)}
                )
                status, body, extra_headers = outer.handler_fn(
                    parsed.path, query, dict(self.headers)
                )
                extra_headers = dict(extra_headers or {})
                if isinstance(body, bytes):
                    payload = body
                    content_type = extra_headers.pop("Content-Type", "application/octet-stream")
                elif isinstance(body, str):
                    payload = body.encode("utf-8")
                    content_type = extra_headers.pop("Content-Type", "text/plain; charset=utf-8")
                else:
                    payload = json.dumps(body).encode("utf-8")
                    content_type = extra_headers.pop("Content-Type", "application/json")
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                for k, v in extra_headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format, *args):  # noqa: A002 - silence server logs
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self):
        self._server.shutdown()
        self._server.server_close()


@pytest.fixture
def mock_api_server():
    servers = []

    def _start(handler_fn):
        server = MockApiServer(handler_fn)
        servers.append(server)
        return server

    yield _start
    for server in servers:
        server.stop()


@pytest.fixture(scope="session")
def spark():
    # Pin executors to the interpreter running pytest; otherwise Spark spawns
    # whatever `python3` is on PATH, which lacks this package when the venv
    # isn't activated (e.g. invoking .venv/bin/pytest directly).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("spark-rest-api-reader-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()
