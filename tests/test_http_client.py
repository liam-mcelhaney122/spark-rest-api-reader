import httpx
import pytest

from spark_rest_api_reader.config import parse_config
from spark_rest_api_reader.http_client import (
    _RetryableStatusError,
    _wait_seconds,
    build_client,
    get_with_retry,
)


def _config(**overrides):
    options = {"url": "https://api.example.com/items", "backoff_factor": "0.01", "max_retries": "3"}
    options.update(overrides)
    return parse_config(options)


def test_wait_seconds_prefers_retry_after_header(response_factory):
    resp = response_factory({}, status_code=429, headers={"Retry-After": "2.5"})
    cfg = _config(backoff_factor="100")  # would be huge if backoff were used instead
    assert _wait_seconds(cfg, 1, _RetryableStatusError(resp)) == 2.5


def test_wait_seconds_falls_back_to_backoff_on_invalid_retry_after(response_factory):
    resp = response_factory({}, status_code=429, headers={"Retry-After": "not-a-number"})
    cfg = _config(backoff_factor="0.5")
    assert _wait_seconds(cfg, 1, _RetryableStatusError(resp)) == 0.5


def test_wait_seconds_exponential_backoff_without_retry_after():
    cfg = _config(backoff_factor="0.5")
    exc = ValueError("connection reset")
    assert _wait_seconds(cfg, 1, exc) == 0.5
    assert _wait_seconds(cfg, 2, exc) == 1.0
    assert _wait_seconds(cfg, 3, exc) == 2.0


def test_get_with_retry_succeeds_after_retryable_statuses(mock_api_server):
    attempts = {"n": 0}

    def handler(path, query, headers):
        attempts["n"] += 1
        if attempts["n"] < 3:
            return 503, {"error": "unavailable"}, {}
        return 200, {"results": [{"id": 1}]}, {}

    server = mock_api_server(handler)
    cfg = _config(url=f"{server.base_url}/items", max_retries="5")

    with build_client(cfg) as client:
        resp = get_with_retry(client, cfg.url, params={}, headers={}, config=cfg)

    assert resp.status_code == 200
    assert attempts["n"] == 3


def test_get_with_retry_returns_last_response_after_exhausting_retries(mock_api_server):
    attempts = {"n": 0}

    def handler(path, query, headers):
        attempts["n"] += 1
        return 503, {"error": "unavailable"}, {}

    server = mock_api_server(handler)
    cfg = _config(url=f"{server.base_url}/items", max_retries="2")

    with build_client(cfg) as client:
        resp = get_with_retry(client, cfg.url, params={}, headers={}, config=cfg)

    assert resp.status_code == 503
    assert attempts["n"] == 3  # initial attempt + 2 retries
    with pytest.raises(httpx.HTTPStatusError):
        resp.raise_for_status()


def test_get_with_retry_does_not_retry_non_configured_status(mock_api_server):
    attempts = {"n": 0}

    def handler(path, query, headers):
        attempts["n"] += 1
        return 404, {"error": "not found"}, {}

    server = mock_api_server(handler)
    cfg = _config(url=f"{server.base_url}/items", max_retries="5")

    with build_client(cfg) as client:
        resp = get_with_retry(client, cfg.url, params={}, headers={}, config=cfg)

    assert resp.status_code == 404
    assert attempts["n"] == 1


def test_get_with_retry_retries_transport_errors():
    # Nothing is listening on this port: every attempt raises httpx.ConnectError.
    cfg = _config(url="http://127.0.0.1:1", max_retries="2")

    with build_client(cfg) as client:
        with pytest.raises(httpx.TransportError):
            get_with_retry(client, cfg.url, params={}, headers={}, config=cfg)
