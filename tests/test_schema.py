import json

import pytest
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark_rest_api_reader.config import ConfigError, parse_config
from spark_rest_api_reader.schema import (
    _infer_struct,
    _sniff_string_type,
    apply_schema_hints,
    ensure_rescue_column_declared,
    resolve_schema,
)


def test_schema_ddl_parsed(spark):
    cfg = parse_config({"url": "https://api.example.com/items", "schema": "id int, name string"})
    schema = resolve_schema(cfg)
    assert schema.fieldNames() == ["id", "name"]


def test_schema_json_format_parsed_without_active_spark_session():
    # Deliberately does NOT request the `spark` fixture: this is the whole
    # point of accepting Spark's JSON schema format over a DDL string --
    # StructType.fromJson needs no active SparkContext, unlike fromDDL.
    schema_json = json.dumps(
        {
            "type": "struct",
            "fields": [
                {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
                {
                    "name": "address",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {"name": "city", "type": "string", "nullable": True, "metadata": {}}
                        ],
                    },
                    "nullable": True,
                    "metadata": {},
                },
            ],
        }
    )
    cfg = parse_config({"url": "https://api.example.com/items", "schema": schema_json})
    schema = resolve_schema(cfg)
    assert schema.fieldNames() == ["id", "address"]
    assert isinstance(schema["address"].dataType, StructType)
    assert schema["address"].dataType.fieldNames() == ["city"]


def test_schema_json_format_with_rescue_column():
    schema_json = json.dumps(
        {
            "type": "struct",
            "fields": [
                {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
                {"name": "_rescued_data", "type": "string", "nullable": True, "metadata": {}},
            ],
        }
    )
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "schema": schema_json,
            "rescued_data_column": "_rescued_data",
        }
    )
    schema = resolve_schema(cfg)
    assert schema.fieldNames() == ["id", "_rescued_data"]


def test_schema_option_invalid_json_raises():
    cfg = parse_config({"url": "https://api.example.com/items", "schema": "{not valid json"})
    with pytest.raises(ConfigError, match="failed to parse"):
        resolve_schema(cfg)


def test_schema_option_valid_json_but_not_a_schema_raises():
    cfg = parse_config(
        {"url": "https://api.example.com/items", "schema": json.dumps({"foo": "bar"})}
    )
    with pytest.raises(ConfigError, match="not a valid Spark JSON schema"):
        resolve_schema(cfg)


def test_no_schema_source_raises():
    cfg = parse_config({"url": "https://api.example.com/items"})
    try:
        resolve_schema(cfg)
        pytest.fail("expected ConfigError")
    except ConfigError:
        pass


def test_ensure_rescue_column_declared_passes_when_present():
    schema = StructType([StructField("id", IntegerType()), StructField("_rescued", StringType())])
    ensure_rescue_column_declared(schema, "_rescued")  # should not raise


def test_ensure_rescue_column_declared_noop_when_not_configured():
    schema = StructType([StructField("id", IntegerType())])
    ensure_rescue_column_declared(schema, None)  # should not raise


def test_ensure_rescue_column_declared_raises_when_missing():
    schema = StructType([StructField("id", IntegerType())])
    try:
        ensure_rescue_column_declared(schema, "_rescued")
        pytest.fail("expected ConfigError")
    except ConfigError as exc:
        assert "_rescued" in str(exc)


def test_ensure_rescue_column_declared_raises_when_wrong_type():
    schema = StructType([StructField("id", IntegerType()), StructField("_rescued", IntegerType())])
    try:
        ensure_rescue_column_declared(schema, "_rescued")
        pytest.fail("expected ConfigError")
    except ConfigError as exc:
        assert "string" in str(exc).lower()


def test_ddl_schema_with_rescue_column_declared_is_accepted(spark):
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "schema": "id int, _rescued string",
            "rescued_data_column": "_rescued",
        }
    )
    schema = resolve_schema(cfg)
    assert schema.fieldNames() == ["id", "_rescued"]


def test_ddl_schema_missing_rescue_column_raises(spark):
    cfg = parse_config(
        {
            "url": "https://api.example.com/items",
            "schema": "id int",
            "rescued_data_column": "_rescued",
        }
    )
    try:
        resolve_schema(cfg)
        pytest.fail("expected ConfigError")
    except ConfigError:
        pass


def test_infer_struct_flat_types():
    schema = _infer_struct([{"id": 1, "name": "a", "active": True, "score": 1.5}])
    types = {f.name: type(f.dataType).__name__ for f in schema.fields}
    assert types == {
        "id": "LongType",
        "name": "StringType",
        "active": "BooleanType",
        "score": "DoubleType",
    }


def test_infer_struct_nested_dict():
    schema = _infer_struct([{"id": 1, "address": {"city": "NYC"}}])
    address_field = next(f for f in schema.fields if f.name == "address")
    assert isinstance(address_field.dataType, StructType)
    assert address_field.dataType.fieldNames() == ["city"]


def test_infer_struct_array():
    schema = _infer_struct([{"tags": ["a", "b"]}])
    tags_field = next(f for f in schema.fields if f.name == "tags")
    assert isinstance(tags_field.dataType, ArrayType)
    assert isinstance(tags_field.dataType.elementType, StringType)


def test_infer_struct_array_element_type_conflict_across_records_falls_back_to_string():
    # First sample: tags is an array of strings. Second sample: array of ints.
    # The element type must actually be reconciled, not just keep whichever
    # array was seen first.
    schema = _infer_struct([{"tags": ["a"]}, {"tags": [1]}])
    tags_field = next(f for f in schema.fields if f.name == "tags")
    assert isinstance(tags_field.dataType, ArrayType)
    assert isinstance(tags_field.dataType.elementType, StringType)


def test_infer_struct_array_of_struct_merges_element_fields_across_records():
    schema = _infer_struct([{"items": [{"a": 1}]}, {"items": [{"b": "x"}]}])
    items_field = next(f for f in schema.fields if f.name == "items")
    assert isinstance(items_field.dataType, ArrayType)
    element = items_field.dataType.elementType
    assert isinstance(element, StructType)
    assert set(element.fieldNames()) == {"a", "b"}


def test_infer_struct_conflicting_types_fall_back_to_string():
    schema = _infer_struct([{"id": 1}, {"id": "not-a-number"}])
    id_field = next(f for f in schema.fields if f.name == "id")
    assert isinstance(id_field.dataType, StringType)


def test_infer_struct_merges_fields_across_records():
    schema = _infer_struct([{"id": 1}, {"name": "a"}])
    assert set(schema.fieldNames()) == {"id", "name"}


def test_infer_schema_auto_appends_rescue_column(mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a"}]}, {}

    server = mock_api_server(handler)
    cfg = parse_config(
        {
            "url": f"{server.base_url}/items",
            "infer_schema": "true",
            "rescued_data_column": "_rescued_data",
        }
    )
    schema = resolve_schema(cfg)
    assert "_rescued_data" in schema.fieldNames()
    assert isinstance(schema["_rescued_data"].dataType, StringType)
    assert {"id", "name"} <= set(schema.fieldNames())


def test_infer_struct_without_column_types_keeps_struct_shape_with_string_leaves():
    # Auto Loader's conservative mode: leaves become strings, but the nested
    # struct/array shape is preserved -- never collapsed to a JSON string.
    schema = _infer_struct(
        [{"id": 1, "address": {"zip": 10001}, "tags": [1, 2]}], infer_types=False
    )
    assert isinstance(schema["id"].dataType, StringType)
    address = schema["address"].dataType
    assert isinstance(address, StructType)
    assert isinstance(address["zip"].dataType, StringType)
    tags = schema["tags"].dataType
    assert isinstance(tags, ArrayType)
    assert isinstance(tags.elementType, StringType)


def test_infer_struct_numeric_widening_across_records():
    schema = _infer_struct([{"score": 1}, {"score": 1.5}])
    assert type(schema["score"].dataType).__name__ == "DoubleType"


def test_sniff_string_types():
    from pyspark.sql.types import BooleanType, DateType, DoubleType, TimestampType

    assert isinstance(_sniff_string_type("123"), LongType)
    assert isinstance(_sniff_string_type("-4"), LongType)
    assert isinstance(_sniff_string_type("1.5"), DoubleType)
    assert isinstance(_sniff_string_type("2.1e3"), DoubleType)
    assert isinstance(_sniff_string_type("true"), BooleanType)
    assert isinstance(_sniff_string_type("False"), BooleanType)
    assert isinstance(_sniff_string_type("2024-01-02"), DateType)
    assert isinstance(_sniff_string_type("2024-01-02T10:30:00Z"), TimestampType)
    assert isinstance(_sniff_string_type("hello"), StringType)
    assert isinstance(_sniff_string_type("v1.2.3"), StringType)


def test_infer_struct_sniffs_string_values_for_untyped_formats():
    schema = _infer_struct(
        [{"id": "1", "price": "9.99", "active": "true", "name": "alice"}],
        infer_types=True,
        sniff_strings=True,
    )
    types = {f.name: type(f.dataType).__name__ for f in schema.fields}
    assert types == {
        "id": "LongType",
        "price": "DoubleType",
        "active": "BooleanType",
        "name": "StringType",
    }


def test_infer_schema_from_csv_response(mock_api_server):
    def handler(path, query, headers):
        return 200, "id,name,price\n1,alice,9.99\n2,bob,1.50\n", {"Content-Type": "text/csv"}

    server = mock_api_server(handler)
    cfg = parse_config(
        {"url": f"{server.base_url}/items.csv", "response_format": "csv", "infer_schema": "true"}
    )
    schema = resolve_schema(cfg)
    types = {f.name: type(f.dataType).__name__ for f in schema.fields}
    assert types == {"id": "LongType", "name": "StringType", "price": "DoubleType"}


def test_infer_schema_from_csv_without_column_types_is_all_strings(mock_api_server):
    def handler(path, query, headers):
        return 200, "id,price\n1,9.99\n", {"Content-Type": "text/csv"}

    server = mock_api_server(handler)
    cfg = parse_config(
        {
            "url": f"{server.base_url}/items.csv",
            "response_format": "csv",
            "infer_schema": "true",
            "infer_column_types": "false",
        }
    )
    schema = resolve_schema(cfg)
    assert all(isinstance(f.dataType, StringType) for f in schema.fields)


def test_infer_schema_from_xml_response(mock_api_server):
    def handler(path, query, headers):
        body = (
            "<response><items>"
            "<item><id>1</id><name>alice</name><address><zip>10001</zip></address></item>"
            "<item><id>2</id><name>bob</name><address><zip>10002</zip></address></item>"
            "</items></response>"
        )
        return 200, body, {"Content-Type": "application/xml"}

    server = mock_api_server(handler)
    cfg = parse_config(
        {
            "url": f"{server.base_url}/items.xml",
            "response_format": "xml",
            "records_path": "items.item",
            "infer_schema": "true",
        }
    )
    schema = resolve_schema(cfg)
    assert type(schema["id"].dataType).__name__ == "LongType"
    assert isinstance(schema["name"].dataType, StringType)
    address = schema["address"].dataType
    assert isinstance(address, StructType)
    assert type(address["zip"].dataType).__name__ == "LongType"


def test_schema_hints_override_and_append(spark):
    inferred = _infer_struct([{"id": 1, "version": 2}])
    hinted = apply_schema_hints(inferred, "version string, extra_col double")
    assert isinstance(hinted["version"].dataType, StringType)
    assert type(hinted["extra_col"].dataType).__name__ == "DoubleType"
    assert type(hinted["id"].dataType).__name__ == "LongType"


def test_schema_hints_nested_path(spark):
    inferred = _infer_struct([{"user": {"dob": "1990-01-01", "name": "a"}}])
    hinted = apply_schema_hints(inferred, "user.dob date")
    user = hinted["user"].dataType
    assert type(user["dob"].dataType).__name__ == "DateType"
    assert isinstance(user["name"].dataType, StringType)


def test_schema_hints_array_of_struct_path(spark):
    inferred = _infer_struct([{"items": [{"price": "9.99"}]}])
    hinted = apply_schema_hints(inferred, "items.price double")
    element = hinted["items"].dataType.elementType
    assert type(element["price"].dataType).__name__ == "DoubleType"


def test_schema_hints_complex_type_with_commas(spark):
    inferred = _infer_struct([{"id": 1}])
    hinted = apply_schema_hints(inferred, "tags array<struct<k:string,v:int>>, id long")
    tags = hinted["tags"].dataType
    assert isinstance(tags, ArrayType)
    assert set(tags.elementType.fieldNames()) == {"k", "v"}


def test_schema_hints_bad_entry_raises(spark):
    with pytest.raises(ConfigError, match="must be"):
        apply_schema_hints(_infer_struct([{"id": 1}]), "just_a_name")


def test_schema_hints_missing_parent_raises(spark):
    with pytest.raises(ConfigError, match="not in the inferred schema"):
        apply_schema_hints(_infer_struct([{"id": 1}]), "nope.inner int")


def test_schema_hints_descend_into_scalar_raises(spark):
    with pytest.raises(ConfigError, match="not a struct"):
        apply_schema_hints(_infer_struct([{"id": 1}]), "id.inner int")


def test_schema_hints_applied_end_to_end(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "joined": "2024-01-02"}]}, {}

    server = mock_api_server(handler)
    cfg = parse_config(
        {
            "url": f"{server.base_url}/items",
            "infer_schema": "true",
            "schema_hints": "joined date",
        }
    )
    schema = resolve_schema(cfg)
    assert type(schema["joined"].dataType).__name__ == "DateType"
