"""
Maps a parsed JSON record (dict) onto a tuple ordered to match a Spark
StructType, recursing into nested StructType/ArrayType fields. Handles two
REST API quirks not handled for free by Spark's tuple->Row conversion:

  1. ISO-8601 timestamp/date strings for Timestamp/Date columns.
  2. Stringified/mistyped scalars (e.g. `"123"` for an int column, `"true"`
     for a boolean) -- common in APIs that stringify numbers to dodge
     JS float-precision issues. Best-effort coercion is attempted; a value
     that genuinely can't be coerced raises `SchemaTypeError` with the
     field path and both types, instead of silently reaching Spark's Arrow
     conversion and failing there with an opaque, unattributed error.

Also handles top-level schema drift: fields the API returns that the
declared schema doesn't know about. By default they're silently dropped
(unchanged historical behavior); `rescued_data_column` captures them as
JSON instead, and/or `fail_on_new_fields` raises as soon as they're seen.
Drift detection is top-level only — new keys inside a nested struct/array
are not (currently) surfaced.
"""

from __future__ import annotations

import json
from datetime import date, datetime

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    ByteType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructType,
    TimestampType,
)


class SchemaDriftError(Exception):
    """Raised when a record has fields outside the declared schema and fail_on_new_fields=True."""


class SchemaTypeError(Exception):
    """Raised when a record's value can't be coerced to the schema's declared column type."""


_INTEGRAL_TYPES = (ByteType, ShortType, IntegerType, LongType)
_FLOAT_TYPES = (FloatType, DoubleType)


def _parse_iso(value: str):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _type_mismatch(value, data_type, field_path: str) -> SchemaTypeError:
    return SchemaTypeError(
        f"Field {field_path!r}: value {value!r} ({type(value).__name__}) is not a valid "
        f"{type(data_type).__name__}. The API's response shape may have drifted from what "
        f"the schema declares, or the schema needs adjusting for this field."
    )


def _coerce_scalar(value, data_type, field_path: str):
    if isinstance(data_type, _INTEGRAL_TYPES):
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, str):
            try:
                return int(value.strip())
            except ValueError:
                pass
        raise _type_mismatch(value, data_type, field_path)

    if isinstance(data_type, _FLOAT_TYPES):
        if isinstance(value, bool):
            raise _type_mismatch(value, data_type, field_path)
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            try:
                return float(value.strip())
            except ValueError:
                pass
        raise _type_mismatch(value, data_type, field_path)

    if isinstance(data_type, BooleanType):
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("true", "1", "yes"):
                return True
            if lowered in ("false", "0", "no"):
                return False
        elif isinstance(value, int) and value in (0, 1):
            return bool(value)
        raise _type_mismatch(value, data_type, field_path)

    if isinstance(data_type, StringType):
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        return str(value)

    # Other scalar types (decimal, binary, ...) pass through unchanged, as before.
    return value


def extract_field(value, data_type, field_path: str = "<root>"):
    if value is None:
        return None
    if isinstance(data_type, StructType):
        if not isinstance(value, dict):
            raise _type_mismatch(value, data_type, field_path)
        return tuple(
            extract_field(value.get(f.name), f.dataType, f"{field_path}.{f.name}")
            for f in data_type.fields
        )
    if isinstance(data_type, ArrayType):
        if not isinstance(value, list):
            raise _type_mismatch(value, data_type, field_path)
        return [extract_field(v, data_type.elementType, f"{field_path}[]") for v in value]
    if isinstance(data_type, TimestampType) and isinstance(value, str):
        try:
            return _parse_iso(value)
        except ValueError:
            return value
    if isinstance(data_type, DateType) and isinstance(value, str):
        try:
            return _parse_iso(value).date()
        except ValueError:
            return value
    if isinstance(value, (datetime, date)):
        return value
    return _coerce_scalar(value, data_type, field_path)


def record_to_row(
    record,
    schema: StructType,
    rescued_data_column: str | None = None,
    fail_on_new_fields: bool = False,
) -> tuple:
    if not isinstance(record, dict):
        record = {}

    known_names = {f.name for f in schema.fields}
    extra_keys = [k for k in record if k not in known_names]

    if extra_keys and fail_on_new_fields:
        raise SchemaDriftError(
            f"Record contains fields not present in the declared schema: {sorted(extra_keys)}. "
            "The API's response shape has drifted from what the schema declares. Update the "
            "schema, set fail_on_new_fields=false, or configure rescued_data_column to capture "
            "unexpected fields instead of failing."
        )

    rescued_json = None
    if extra_keys and rescued_data_column:
        rescued_json = json.dumps({k: record[k] for k in extra_keys}, default=str)

    values = []
    for f in schema.fields:
        if f.name == rescued_data_column:
            values.append(rescued_json)
        else:
            values.append(extract_field(record.get(f.name), f.dataType, f.name))
    return tuple(values)
