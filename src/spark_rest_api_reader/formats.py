"""
Parses an HTTP response body into Python data according to the configured
`response_format`. Everything downstream (records extraction, row mapping,
schema inference, pagination stop-conditions) operates on the parsed Python
data, so supporting a new body format is confined to this module.

Supported formats:
  - `json` (default) — the body as `json.loads` produces it.
  - `csv`  — header row required; parsed to a list of dicts (one per data
    row). Values are all strings; empty cells become None.
  - `xml`  — parsed to nested dicts/lists mirroring the element tree, so
    dot paths (`records_path`, `next_cursor_path`, ...) and nested-struct
    schemas work exactly as they do for JSON. Attributes become keys with
    `xml_attribute_prefix` (default `_`, matching Spark's XML source), and
    an element with both attributes and text gets its text under
    `{prefix}VALUE`.

All parse failures are raised as `ValueError` (JSON already does; XML's
`ET.ParseError` is a `SyntaxError`, so it's re-raised) — pagination
strategies rely on that to treat an unparseable body as "no more pages".
"""

from __future__ import annotations

import csv
import io
import xml.etree.ElementTree as ET
from typing import Any

import httpx

VALID_RESPONSE_FORMATS = ("json", "csv", "xml")


class BodyParser:
    """Picklable body-parsing callable (readers are shipped to executors,
    so a closure/lambda over the config would not survive serialization)."""

    __slots__ = ("response_format", "csv_delimiter", "xml_attribute_prefix")

    def __init__(
        self,
        response_format: str = "json",
        csv_delimiter: str = ",",
        xml_attribute_prefix: str = "_",
    ):
        self.response_format = response_format
        self.csv_delimiter = csv_delimiter
        self.xml_attribute_prefix = xml_attribute_prefix

    @classmethod
    def from_config(cls, config) -> BodyParser:
        return cls(config.response_format, config.csv_delimiter, config.xml_attribute_prefix)

    def __call__(self, response: httpx.Response) -> Any:
        if self.response_format == "json":
            return response.json()
        if self.response_format == "csv":
            return parse_csv_text(response.text, delimiter=self.csv_delimiter)
        if self.response_format == "xml":
            return parse_xml_text(response.text, attribute_prefix=self.xml_attribute_prefix)
        raise ValueError(f"Unknown response_format: {self.response_format!r}")


def parse_csv_text(text: str, delimiter: str = ",") -> list:
    if not text or not text.strip():
        return []
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    rows = []
    for row in reader:
        # A row with more cells than the header collects the extras under the
        # None key; drop them rather than emitting an unnamable column.
        rows.append({k: (None if v == "" else v) for k, v in row.items() if k is not None})
    return rows


def parse_xml_text(text: str, attribute_prefix: str = "_") -> Any:
    if not text or not text.strip():
        return None
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise ValueError(f"Response body is not valid XML: {exc}") from exc
    return _element_to_data(root, attribute_prefix)


def _element_to_data(element: ET.Element, attribute_prefix: str) -> Any:
    attrs = {f"{attribute_prefix}{k}": v for k, v in element.attrib.items()}
    children = list(element)

    if not children:
        text = element.text.strip() if element.text and element.text.strip() else None
        if not attrs:
            return text
        if text is not None:
            attrs[f"{attribute_prefix}VALUE"] = text
        return attrs

    result: dict = dict(attrs)
    for child in children:
        value = _element_to_data(child, attribute_prefix)
        if child.tag in result:
            existing = result[child.tag]
            if isinstance(existing, list):
                existing.append(value)
            else:
                result[child.tag] = [existing, value]
        else:
            result[child.tag] = value
    return result
