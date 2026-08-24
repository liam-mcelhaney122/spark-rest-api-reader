"""
Builds an `httpx.Client` configured for resilient GET-only access to a REST
API: TLS verification/CA bundle/proxy support, and a `tenacity`-driven retry
wrapper around each request — exponential backoff, honoring `Retry-After`
on retryable status codes, plus retrying transport-level errors (timeouts,
connection resets). An optional client-side rate limiter is also provided
for APIs with strict throughput limits.
"""

from __future__ import annotations

import time

import httpx
from tenacity import retry, retry_if_exception, stop_after_attempt

from .config import ReaderConfig


class RateLimiter:
    """Simple client-side throttle: sleeps as needed to cap requests/sec."""

    def __init__(self, requests_per_second: float):
        self.min_interval = 1.0 / requests_per_second if requests_per_second else 0.0
        self._last_call = 0.0

    def wait(self) -> None:
        if not self.min_interval:
            return
        elapsed = time.monotonic() - self._last_call
        remaining = self.min_interval - elapsed
        if remaining > 0:
            time.sleep(remaining)
        self._last_call = time.monotonic()


class _RetryableStatusError(Exception):
    """Raised internally to route a retryable HTTP status through tenacity."""

    def __init__(self, response: httpx.Response):
        self.response = response


def _resolve_proxy(proxies: dict):
    if not proxies:
        return None
    return proxies.get("https") or proxies.get("http") or next(iter(proxies.values()), None)


def build_client(config: ReaderConfig) -> httpx.Client:
    verify = config.ca_bundle_path or config.verify_ssl
    return httpx.Client(timeout=config.timeout, verify=verify, proxy=_resolve_proxy(config.proxies))


def _is_retryable(exc: BaseException) -> bool:
    return isinstance(exc, (httpx.TransportError, _RetryableStatusError))


def _wait_seconds(config: ReaderConfig, attempt_number: int, exc: BaseException) -> float:
    if isinstance(exc, _RetryableStatusError):
        retry_after = exc.response.headers.get("Retry-After")
        if retry_after:
            try:
                return float(retry_after)
            except ValueError:
                pass
    return config.backoff_factor * (2 ** (attempt_number - 1))


def get_with_retry(
    client: httpx.Client, url: str, *, params: dict, headers: dict, config: ReaderConfig
) -> httpx.Response:
    """GET `url`, retrying transport errors and configured status codes."""

    retry_status_codes = set(config.retry_status_codes)

    def _wait(retry_state):
        return _wait_seconds(config, retry_state.attempt_number, retry_state.outcome.exception())

    @retry(
        stop=stop_after_attempt(config.max_retries + 1),
        retry=retry_if_exception(_is_retryable),
        wait=_wait,
        reraise=True,
    )
    def _do_request() -> httpx.Response:
        resp = client.get(url, params=params, headers=headers)
        if resp.status_code in retry_status_codes:
            raise _RetryableStatusError(resp)
        return resp

    try:
        return _do_request()
    except _RetryableStatusError as exc:
        return exc.response
