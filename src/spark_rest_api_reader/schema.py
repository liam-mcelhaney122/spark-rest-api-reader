"""
Resolves the Spark schema to use when the caller has not supplied one via
`.schema(...)` on the DataFrameReader. Spark only invokes `DataSource.schema()`
in that case, so this module is the fallback path, not the common one.

Three ways to get a schema without an explicit `.schema(...)` call:
  1. `schema` option as a Spark DDL string, e.g. "id int, name string".
  2. `schema` option as Spark's own JSON schema representation (whatever
     `df.schema.json()` produces) -- detected by a leading `{`. Parsed via
     `StructType.fromJson`, which (unlike `StructType.fromDDL`) is pure
     Python and needs no active SparkContext -- handy since schemas built
     up programmatically as structured data don't need DDL-string escaping.
  3. `infer_schema=true` — sample the first page of real results and infer
     one from the sampled Python values.

Inference follows Auto Loader's model, adapted to REST responses:

  - Nested objects always keep their shape as StructType/ArrayType — the
    "structs pattern". Nested data is never collapsed to a JSON string.
  - `infer_column_types` (default true) controls leaf types: true infers
    real types from the sampled values; false leaves every leaf a string
    (Auto Loader's conservative default), still inside the full nested
    struct shape.
  - For untyped body formats (`response_format` csv/xml, where every value
    arrives as a string), leaf values are additionally sniffed into
    long/double/boolean/timestamp/date when `infer_column_types` is true.
  - `schema_hints` ("user.dob date, tags array<int>") override or extend
    the inferred schema, Auto Loader-style, including dotted paths into
    nested structs and into array-of-struct elements.

Note: `DataSource.schema()` runs in an isolated Python worker process with
no active SparkSession (it's not the driver's interpreter), so inference
below is done by hand rather than delegating to `spark.read.json`. The same
constraint is exactly why option 2 above parses via `fromJson` rather than
`fromDDL`: `fromDDL` requires an active SparkContext to reach the JVM's DDL
parser, which isn't available in this process either.
"""

from __future__ import annotations

import json
import re
from datetime import datetime

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    LongType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .config import ConfigError, ReaderConfig


def resolve_schema(config: ReaderConfig):
    if config.schema_ddl:
        schema = _parse_schema_option(config.schema_ddl)
        ensure_rescue_column_declared(schema, config.rescued_data_column)
        return schema

    if config.infer_schema:
        schema = _infer_schema(config)
        if config.schema_hints:
            schema = apply_schema_hints(schema, config.schema_hints)
        return _append_rescue_column_if_missing(schema, config.rescued_data_column)

    raise ConfigError(
        "No schema available. Either call .schema('col type, ...') on the "
        "DataFrameReader, set the 'schema' option to a DDL string, or set "
        "'infer_schema'='true' to sample results and infer one automatically."
    )


def _parse_schema_option(raw: str) -> StructType:
    stripped = raw.strip()
    if not stripped.startswith("{"):
        parsed_ddl = StructType.fromDDL(raw)
        if not isinstance(parsed_ddl, StructType):
            raise ConfigError(
                f"'schema' DDL must describe a struct of columns "
                f"(e.g. 'id int, name string'), got {raw!r}"
            )
        return parsed_ddl

    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise ConfigError(
            f"'schema' option looks like JSON (starts with '{{') but failed to parse: {exc}"
        ) from exc

    try:
        return StructType.fromJson(parsed)
    except Exception as exc:
        raise ConfigError(f"'schema' option is not a valid Spark JSON schema: {exc}") from exc


def ensure_rescue_column_declared(schema: StructType, rescued_data_column) -> None:
    """Validate that a configured rescued_data_column exists (as StringType) in `schema`.

    Called both here (for the DDL-option/inferred paths) and from the readers
    (to also cover schemas supplied directly via `.schema(...)`, which never
    routes through `resolve_schema`).
    """
    if not rescued_data_column:
        return
    field = next((f for f in schema.fields if f.name == rescued_data_column), None)
    if field is None:
        raise ConfigError(
            f"rescued_data_column={rescued_data_column!r} is configured, but the schema has no "
            f"such column. Add it, e.g. .schema('..., {rescued_data_column} string')."
        )
    if not isinstance(field.dataType, StringType):
        raise ConfigError(
            f"rescued_data_column={rescued_data_column!r} must be a string column, "
            f"got {field.dataType}."
        )


def _append_rescue_column_if_missing(schema: StructType, rescued_data_column) -> StructType:
    if not rescued_data_column or rescued_data_column in schema.fieldNames():
        return schema
    return StructType(
        list(schema.fields) + [StructField(rescued_data_column, StringType(), nullable=True)]
    )


def _infer_schema(config: ReaderConfig) -> StructType:
    from .auth import build_auth_strategy
    from .errors import build_response_checker
    from .formats import BodyParser
    from .http_client import build_client, get_with_retry
    from .pagination import build_pagination_strategy
    from .records import extract_records, flatten_record

    auth = build_auth_strategy(config.auth)
    body_parser = BodyParser.from_config(config)
    pagination = build_pagination_strategy(config.pagination, config.records_path, body_parser)

    headers, params = auth.apply(config.headers, config.query_params)
    request = pagination.first(config.url, params)
    with build_client(config) as client:
        resp = get_with_retry(
            client, request.url, params=request.params, headers=headers, config=config
        )
    resp.raise_for_status()
    body = body_parser(resp)
    check_response = build_response_checker(config.error_path, config.response_validator)
    if check_response:
        check_response(body, request.url)
    records = extract_records(body, config.records_path)[: config.infer_sample_size]
    if config.flatten:
        records = [flatten_record(r) if isinstance(r, dict) else r for r in records]

    if not records:
        raise ConfigError(
            "infer_schema=true but the sample request returned zero records to infer from."
        )

    # csv/xml bodies carry no type information (every value is a string), so
    # leaf types have to be sniffed from the string values themselves --
    # exactly Auto Loader's inferColumnTypes behavior for untyped formats.
    sniff_strings = config.infer_column_types and config.response_format in ("csv", "xml")
    return _infer_struct(
        records, infer_types=config.infer_column_types, sniff_strings=sniff_strings
    )


_LONG_RE = re.compile(r"^[+-]?\d+$")
_DOUBLE_RE = re.compile(r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$")


def _sniff_string_type(value: str):
    """Infer a leaf type from a string value of an untyped format (csv/xml)."""
    stripped = value.strip()
    if not stripped:
        return NullType()
    if stripped.lower() in ("true", "false"):
        return BooleanType()
    if _LONG_RE.match(stripped):
        return LongType()
    if _DOUBLE_RE.match(stripped):
        return DoubleType()
    try:
        datetime.fromisoformat(stripped.replace("Z", "+00:00"))
    except ValueError:
        return StringType()
    is_date_only = len(stripped) == 10 and "T" not in stripped and ":" not in stripped
    return DateType() if is_date_only else TimestampType()


def _infer_scalar_type(value, infer_types: bool = True, sniff_strings: bool = False):
    if value is None:
        return NullType()
    # Nested shape is always preserved as structs/arrays regardless of
    # infer_types -- only leaf types collapse to string when it's off.
    if isinstance(value, dict):
        return _infer_struct([value], infer_types, sniff_strings)
    if isinstance(value, list):
        non_null = [v for v in value if v is not None]
        element_type = (
            _merge_types([_infer_scalar_type(v, infer_types, sniff_strings) for v in non_null])
            if non_null
            else StringType()
        )
        return ArrayType(element_type)
    if not infer_types:
        return StringType()
    if isinstance(value, bool):
        return BooleanType()
    if isinstance(value, int):
        return LongType()
    if isinstance(value, float):
        return DoubleType()
    if isinstance(value, str) and sniff_strings:
        return _sniff_string_type(value)
    return StringType()


def _merge_types(types):
    non_null = [t for t in types if not isinstance(t, NullType)]
    if not non_null:
        return StringType()
    merged = non_null[0]
    for candidate in non_null[1:]:
        if isinstance(merged, StructType) and isinstance(candidate, StructType):
            merged = _merge_structs(merged, candidate)
        elif isinstance(merged, ArrayType) and isinstance(candidate, ArrayType):
            # Recurse into element types too -- otherwise the first-seen array's
            # element type silently wins even when a later sample's elements
            # conflict with it (e.g. tags: ["a"] then tags: [1]).
            merged = ArrayType(_merge_types([merged.elementType, candidate.elementType]))
        elif type(candidate) is not type(merged):
            widened = _widen_types(merged, candidate)
            if widened is None:
                return StringType()
            merged = widened
    return merged


def _widen_types(a, b):
    """Widen two mismatched-but-compatible scalar types, or None if they
    genuinely conflict. Keeps mixed samples like [1, 1.5] a double column
    (and mixed date/timestamp a timestamp) instead of falling back to string."""
    kinds = {type(a), type(b)}
    if kinds == {LongType, DoubleType}:
        return DoubleType()
    if kinds == {DateType, TimestampType}:
        return TimestampType()
    return None


def _merge_structs(a: StructType, b: StructType) -> StructType:
    field_types = {f.name: f.dataType for f in a.fields}
    order = [f.name for f in a.fields]
    for f in b.fields:
        if f.name in field_types:
            field_types[f.name] = _merge_types([field_types[f.name], f.dataType])
        else:
            field_types[f.name] = f.dataType
            order.append(f.name)
    return StructType([StructField(name, field_types[name], nullable=True) for name in order])


def _infer_struct(
    records: list, infer_types: bool = True, sniff_strings: bool = False
) -> StructType:
    field_types: dict = {}
    order = []
    for record in records:
        if not isinstance(record, dict):
            continue
        for key, value in record.items():
            if key not in field_types:
                field_types[key] = []
                order.append(key)
            field_types[key].append(_infer_scalar_type(value, infer_types, sniff_strings))
    return StructType(
        [StructField(name, _merge_types(field_types[name]), nullable=True) for name in order]
    )


def _split_top_level_commas(raw: str) -> list:
    """Split on commas not nested inside <...> or (...) -- so a single hint
    like 'tags array<struct<id:int,name:string>>' stays one entry."""
    entries: list[str] = []
    depth = 0
    current: list[str] = []
    for ch in raw:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            entries.append("".join(current))
            current = []
        else:
            current.append(ch)
    entries.append("".join(current))
    return entries


# Hint types are parsed by hand rather than via `StructType.fromDDL`:
# hints only ever apply inside `DataSource.schema()`, which runs in an
# isolated Python worker process where no SparkContext exists even during a
# real Spark read -- `fromDDL` raises SESSION_OR_CONTEXT_NOT_EXISTS there.
_ATOMIC_HINT_TYPES = {
    "string": "StringType",
    "boolean": "BooleanType",
    "byte": "ByteType",
    "tinyint": "ByteType",
    "short": "ShortType",
    "smallint": "ShortType",
    "int": "IntegerType",
    "integer": "IntegerType",
    "long": "LongType",
    "bigint": "LongType",
    "float": "FloatType",
    "real": "FloatType",
    "double": "DoubleType",
    "date": "DateType",
    "timestamp": "TimestampType",
    "binary": "BinaryType",
}


def _inner_angle(type_str: str, entry: str) -> str:
    open_idx = type_str.index("<")
    if not type_str.endswith(">"):
        raise ConfigError(f"schema_hints entry {entry!r}: malformed type {type_str!r}")
    return type_str[open_idx + 1 : -1]


def _parse_hint_type(type_str: str, entry: str):
    import pyspark.sql.types as T

    type_str = type_str.strip()
    lowered = type_str.lower()

    if lowered in _ATOMIC_HINT_TYPES:
        return getattr(T, _ATOMIC_HINT_TYPES[lowered])()

    if lowered.startswith("decimal"):
        match = re.fullmatch(r"decimal(?:\s*\(\s*(\d+)\s*,\s*(\d+)\s*\))?", lowered)
        if not match:
            raise ConfigError(f"schema_hints entry {entry!r}: malformed decimal type {type_str!r}")
        if match.group(1) is None:
            return T.DecimalType()
        return T.DecimalType(int(match.group(1)), int(match.group(2)))

    if lowered.startswith("array") and "<" in type_str:
        return ArrayType(_parse_hint_type(_inner_angle(type_str, entry), entry))

    if lowered.startswith("map") and "<" in type_str:
        parts = _split_top_level_commas(_inner_angle(type_str, entry))
        if len(parts) != 2:
            raise ConfigError(
                f"schema_hints entry {entry!r}: map type needs exactly a key and a value type"
            )
        return T.MapType(_parse_hint_type(parts[0], entry), _parse_hint_type(parts[1], entry))

    if lowered.startswith("struct") and "<" in type_str:
        fields = []
        for field_str in _split_top_level_commas(_inner_angle(type_str, entry)):
            field_str = field_str.strip()
            # Accept both `name: type` and `name type`, like Spark's DDL parser.
            colon = _find_top_level(field_str, ":")
            if colon != -1:
                name, field_type = field_str[:colon], field_str[colon + 1 :]
            else:
                split = field_str.split(None, 1)
                if len(split) != 2:
                    raise ConfigError(
                        f"schema_hints entry {entry!r}: malformed struct field {field_str!r}"
                    )
                name, field_type = split
            fields.append(
                StructField(
                    name.strip().strip("`"), _parse_hint_type(field_type, entry), nullable=True
                )
            )
        return StructType(fields)

    raise ConfigError(f"schema_hints entry {entry!r}: unsupported type {type_str!r}")


def _find_top_level(raw: str, char: str) -> int:
    depth = 0
    for i, ch in enumerate(raw):
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        elif ch == char and depth == 0:
            return i
    return -1


def _apply_hint(struct: StructType, path_parts: list, data_type, entry: str) -> StructType:
    name = path_parts[0]
    fields = list(struct.fields)
    idx = next((i for i, f in enumerate(fields) if f.name == name), None)

    if len(path_parts) == 1:
        replacement = StructField(name, data_type, nullable=True)
        if idx is None:
            fields.append(replacement)
        else:
            fields[idx] = replacement
        return StructType(fields)

    if idx is None:
        raise ConfigError(
            f"schema_hints entry {entry!r}: column {name!r} is not in the inferred schema"
        )
    inner = fields[idx].dataType
    if isinstance(inner, ArrayType) and isinstance(inner.elementType, StructType):
        new_element = _apply_hint(inner.elementType, path_parts[1:], data_type, entry)
        fields[idx] = StructField(name, ArrayType(new_element), nullable=True)
    elif isinstance(inner, StructType):
        fields[idx] = StructField(
            name, _apply_hint(inner, path_parts[1:], data_type, entry), nullable=True
        )
    else:
        raise ConfigError(
            f"schema_hints entry {entry!r}: {name!r} is a {type(inner).__name__}, not a struct — "
            "cannot descend into it with a dotted path"
        )
    return StructType(fields)


def apply_schema_hints(schema: StructType, hints: str) -> StructType:
    """Apply Auto Loader-style schema hints over an inferred schema.

    Each comma-separated entry is '<column path> <spark sql type>', e.g.
    'user_info.dob date, tags array<int>, version int'. A hinted column that
    was inferred gets its type replaced; a top-level column that wasn't
    inferred is appended. Dotted paths descend through structs and through
    array-of-struct elements.

    Types are parsed in pure Python (no SparkContext needed) since this runs
    inside the isolated `DataSource.schema()` worker process. Supported:
    the atomic Spark SQL type names, decimal(p,s), array<...>, map<...>,
    and struct<...>.
    """
    for entry in _split_top_level_commas(hints):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split(None, 1)
        if len(parts) != 2:
            raise ConfigError(
                f"schema_hints entry {entry!r} must be '<column path> <type>', "
                f"e.g. 'user_info.dob date'"
            )
        path, type_str = parts[0], parts[1].strip()
        data_type = _parse_hint_type(type_str, entry)
        schema = _apply_hint(schema, path.split("."), data_type, entry)
    return schema
