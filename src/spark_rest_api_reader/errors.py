"""
In-band error detection for APIs that report failures inside a successful
HTTP response -- e.g. ArcGIS answers HTTP 200 with {"error": {...}} in the
body. `raise_for_status()` never sees those, so without an explicit check
they surface as confusing downstream symptoms (zero records at schema
inference, pagination silently ending early).

Two mechanisms, composable:

  - The `error_path` option: a dot path into the parsed body. A response
    where the path resolves to a non-null value fails the read with that
    value in the message. Declarative, works from a plain `.option()` call.
  - A `response_validator` callable attached to a `RestApiDataSource`
    subclass, for checks a dot path can't express. It receives the parsed
    body and returns an error message (fail) or None (OK); raising an
    exception of its own also fails the read.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from .records import get_by_dot_path

# A validator receives the parsed response body and returns an error message
# to fail the read with, or None/falsy to accept the response.
ResponseValidator = Callable[[Any], str | None]


class ResponseError(RuntimeError):
    """An API response that is an error despite its successful HTTP status."""


def build_response_checker(
    error_path: str | None, validator: ResponseValidator | None
) -> Callable[[Any, str], None] | None:
    """Compose the configured in-band error checks into one `check(body, url)`.

    Returns None when no check is configured so callers can skip the call
    entirely on the (common) unconfigured path.
    """
    if not error_path and not validator:
        return None

    def check(body: Any, url: str) -> None:
        if error_path:
            value = get_by_dot_path(body, error_path)
            if value is not None:
                raise ResponseError(
                    f"Response from {url} contains an error at {error_path!r}: {value!r}"
                )
        if validator:
            message = validator(body)
            if message:
                raise ResponseError(f"Response from {url} failed validation: {message}")

    return check
