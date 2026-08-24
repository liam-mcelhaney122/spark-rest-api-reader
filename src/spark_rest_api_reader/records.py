"""
Helpers for pulling the list of records out of a parsed JSON response body,
and (optionally) flattening nested objects into dotted top-level keys.
"""

from __future__ import annotations

from typing import Any

_COMMON_LIST_KEYS = ("results", "data", "items", "records", "value")


def get_by_dot_path(body: Any, path: str | None) -> Any:
    """Resolve a dot-separated path (e.g. 'meta.paging.next') through nested dicts/lists."""
    if not path:
        return body
    current = body
    for part in path.split("."):
        if isinstance(current, dict):
            current = current.get(part)
        elif isinstance(current, list):
            try:
                current = current[int(part)]
            except (ValueError, IndexError):
                return None
        else:
            return None
    return current


def extract_records(body: Any, records_path: str | None) -> list:
    """Pull the list of individual records out of a decoded JSON response body."""
    if records_path:
        value = get_by_dot_path(body, records_path)
        if value is None:
            return []
        return value if isinstance(value, list) else [value]

    if isinstance(body, list):
        return body
    if isinstance(body, dict):
        for key in _COMMON_LIST_KEYS:
            if key in body and isinstance(body[key], list):
                return body[key]
        return [body]
    return [] if body is None else [body]


def flatten_record(record: dict, sep: str = ".", _prefix: str = "") -> dict:
    """Recursively flatten nested dict fields into dotted top-level keys.

    Lists are left as-is (Spark can represent them as ArrayType directly).
    """
    flat = {}
    for key, value in record.items():
        full_key = f"{_prefix}{key}" if not _prefix else f"{_prefix}{sep}{key}"
        if isinstance(value, dict):
            flat.update(flatten_record(value, sep=sep, _prefix=full_key))
        else:
            flat[full_key] = value
    return flat
