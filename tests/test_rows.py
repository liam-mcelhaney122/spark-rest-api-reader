import json
from datetime import datetime

import pytest
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_rest_api_reader.rows import SchemaDriftError, SchemaTypeError, record_to_row

FLAT_SCHEMA = StructType(
    [
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("created_at", TimestampType()),
    ]
)


def test_flat_record_to_row():
    record = {"id": 1, "name": "widget", "created_at": "2024-01-15T10:30:00Z"}
    row = record_to_row(record, FLAT_SCHEMA)
    assert row[0] == 1
    assert row[1] == "widget"
    assert row[2] == datetime.fromisoformat("2024-01-15T10:30:00+00:00")


def test_missing_field_becomes_none():
    row = record_to_row({"id": 1}, FLAT_SCHEMA)
    assert row == (1, None, None)


def test_non_dict_record_becomes_all_none():
    row = record_to_row(None, FLAT_SCHEMA)
    assert row == (None, None, None)


def test_nested_struct_field():
    schema = StructType(
        [
            StructField("id", IntegerType()),
            StructField(
                "address",
                StructType([StructField("city", StringType()), StructField("zip", StringType())]),
            ),
        ]
    )
    record = {"id": 1, "address": {"city": "NYC", "zip": "10001"}}
    row = record_to_row(record, schema)
    assert row == (1, ("NYC", "10001"))


def test_array_of_struct_field():
    schema = StructType(
        [
            StructField(
                "tags",
                ArrayType(
                    StructType(
                        [StructField("key", StringType()), StructField("value", StringType())]
                    )
                ),
            )
        ]
    )
    record = {"tags": [{"key": "a", "value": "1"}, {"key": "b", "value": "2"}]}
    row = record_to_row(record, schema)
    assert row == ([("a", "1"), ("b", "2")],)


def test_bad_timestamp_string_passed_through():
    row = record_to_row({"id": 1, "name": "x", "created_at": "not-a-date"}, FLAT_SCHEMA)
    assert row[2] == "not-a-date"


def test_extra_fields_silently_dropped_by_default():
    record = {"id": 1, "name": "widget", "unexpected": "surprise"}
    row = record_to_row(record, FLAT_SCHEMA)
    assert row == (1, "widget", None)


RESCUE_SCHEMA = StructType(
    [
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("_rescued_data", StringType()),
    ]
)


def test_extra_fields_captured_in_rescue_column():
    record = {"id": 1, "name": "widget", "region": "us", "tier": "gold"}
    row = record_to_row(record, RESCUE_SCHEMA, rescued_data_column="_rescued_data")
    assert row[0] == 1
    assert row[1] == "widget"
    assert json.loads(row[2]) == {"region": "us", "tier": "gold"}


def test_rescue_column_is_none_when_nothing_drifted():
    record = {"id": 1, "name": "widget"}
    row = record_to_row(record, RESCUE_SCHEMA, rescued_data_column="_rescued_data")
    assert row[2] is None


def test_fail_on_new_fields_raises():
    record = {"id": 1, "name": "widget", "unexpected": "surprise"}
    with pytest.raises(SchemaDriftError, match="unexpected"):
        record_to_row(record, FLAT_SCHEMA, fail_on_new_fields=True)


def test_fail_on_new_fields_does_not_raise_without_drift():
    record = {"id": 1, "name": "widget"}
    row = record_to_row(record, FLAT_SCHEMA, fail_on_new_fields=True)
    assert row == (1, "widget", None)


def test_fail_takes_precedence_over_rescue():
    record = {"id": 1, "name": "widget", "unexpected": "surprise"}
    with pytest.raises(SchemaDriftError):
        record_to_row(
            record, RESCUE_SCHEMA, rescued_data_column="_rescued_data", fail_on_new_fields=True
        )


def test_stringified_int_is_coerced():
    row = record_to_row({"id": "42", "name": "widget"}, FLAT_SCHEMA)
    assert row[0] == 42
    assert isinstance(row[0], int)


def test_stringified_float_is_coerced():
    schema = StructType([StructField("score", DoubleType())])
    row = record_to_row({"score": "1.5"}, schema)
    assert row[0] == 1.5


def test_stringified_bool_is_coerced():
    schema = StructType([StructField("active", BooleanType())])
    assert record_to_row({"active": "true"}, schema) == (True,)
    assert record_to_row({"active": "false"}, schema) == (False,)
    assert record_to_row({"active": "1"}, schema) == (True,)
    assert record_to_row({"active": "0"}, schema) == (False,)


def test_non_string_value_coerced_to_string_column():
    schema = StructType([StructField("id", StringType())])
    assert record_to_row({"id": 123}, schema) == ("123",)
    assert record_to_row({"id": True}, schema) == ("True",)


def test_int_float_with_fraction_does_not_coerce_to_integer():
    with pytest.raises(SchemaTypeError, match="id"):
        record_to_row({"id": "42.5", "name": "x"}, FLAT_SCHEMA)


def test_genuinely_incompatible_scalar_raises_with_field_name():
    record = {"id": {"nested": "object"}, "name": "x"}
    with pytest.raises(SchemaTypeError, match="'id'"):
        record_to_row(record, FLAT_SCHEMA)


def test_non_numeric_string_for_int_column_raises():
    with pytest.raises(SchemaTypeError):
        record_to_row({"id": "not-a-number", "name": "x"}, FLAT_SCHEMA)


def test_non_dict_value_for_struct_field_raises_with_path():
    schema = StructType([StructField("address", StructType([StructField("city", StringType())]))])
    with pytest.raises(SchemaTypeError, match="address"):
        record_to_row({"address": "not-an-object"}, schema)


def test_non_list_value_for_array_field_raises():
    schema = StructType([StructField("tags", ArrayType(StringType()))])
    with pytest.raises(SchemaTypeError, match="tags"):
        record_to_row({"tags": "not-a-list"}, schema)


def test_nested_field_path_appears_in_error_message():
    schema = StructType([StructField("address", StructType([StructField("zip", IntegerType())]))])
    with pytest.raises(SchemaTypeError, match=r"address\.zip"):
        record_to_row({"address": {"zip": "not-a-number"}}, schema)
