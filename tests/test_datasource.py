import pytest

from spark_rest_api_reader import RestApiDataSource


def _register(spark):
    try:
        spark.dataSource.register(RestApiDataSource)
    except Exception:
        # already registered by a previous test in this session
        pass


def test_batch_read_single_page(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string")
        .option("url", f"{server.base_url}/items")
        .load()
    )
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert [tuple(r) for r in rows] == [(1, "a"), (2, "b")]


def test_batch_read_with_page_number_pagination(spark, mock_api_server):
    def handler(path, query, headers):
        page = int(query.get("page", "1"))
        pages = {
            "1": [{"id": 1}, {"id": 2}],
            "2": [{"id": 3}],
            "3": [],
        }
        return 200, {"results": pages.get(str(page), [])}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("pagination_type", "page_number")
        .load()
    )
    ids = sorted(r.id for r in df.collect())
    assert ids == [1, 2, 3]


def test_batch_read_with_page_number_pagination_and_custom_records_path(spark, mock_api_server):
    # Regression test: page_number pagination's stop-condition must inspect
    # records_path the same way the reader does -- otherwise a full page
    # under a custom envelope gets misread as empty (or vice versa).
    def handler(path, query, headers):
        page = int(query.get("page", "1"))
        pages = {
            1: [{"id": 1}, {"id": 2}],
            2: [{"id": 3}],
            3: [],
        }
        return 200, {"envelope": {"payload": pages.get(page, [])}}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("pagination_type", "page_number")
        .option("records_path", "envelope.payload")
        .load()
    )
    ids = sorted(r.id for r in df.collect())
    assert ids == [1, 2, 3]
    # Must have stopped at the genuinely empty page 3, not run to max_pages_per_partition.
    assert max(int(r["query"].get("page", "1")) for r in server.requests_seen) == 3


def test_batch_read_with_offset_limit_pagination_and_custom_records_path(spark, mock_api_server):
    def handler(path, query, headers):
        offset = int(query.get("offset", "0"))
        all_items = [{"id": i} for i in range(1, 6)]  # 5 items total
        page = all_items[offset : offset + 2]
        return 200, {"envelope": {"payload": page}}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("pagination_type", "offset_limit")
        .option("limit", "2")
        .option("records_path", "envelope.payload")
        .load()
    )
    ids = sorted(r.id for r in df.collect())
    assert ids == [1, 2, 3, 4, 5]


def test_batch_read_with_explicit_partitions(spark, mock_api_server):
    def handler(path, query, headers):
        region = query.get("region")
        data = {"us": [{"id": 1, "region": "us"}], "eu": [{"id": 2, "region": "eu"}]}
        return 200, {"results": data.get(region, [])}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, region string")
        .option("url", f"{server.base_url}/items")
        .option("partitions", '[{"region": "us"}, {"region": "eu"}]')
        .load()
    )
    rows = {(r.id, r.region) for r in df.collect()}
    assert rows == {(1, "us"), (2, "eu")}


def test_batch_read_with_auto_page_partitions(spark, mock_api_server):
    def handler(path, query, headers):
        page = query.get("page")
        return 200, {"results": [{"id": int(page)}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("pages", "3")
        .load()
    )
    assert df.rdd.getNumPartitions() == 3
    ids = sorted(r.id for r in df.collect())
    assert ids == [1, 2, 3]


def test_bearer_auth_header_reaches_server(spark, mock_api_server):
    seen_auth = {}

    def handler(path, query, headers):
        seen_auth["value"] = headers.get("Authorization")
        return 200, {"results": [{"id": 1}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("auth_type", "bearer")
        .option("token", "secret-token")
        .load()
    )
    df.collect()
    assert seen_auth["value"] == "Bearer secret-token"


def test_api_key_query_auth_reaches_server(spark, mock_api_server):
    def handler(path, query, headers):
        assert query.get("api_key") == "k-123"
        return 200, {"results": [{"id": 1}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("auth_type", "api_key")
        .option("api_key_value", "k-123")
        .option("api_key_name", "api_key")
        .option("api_key_location", "query")
        .load()
    )
    assert df.count() == 1


def test_records_path_and_flatten(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"envelope": {"payload": [{"id": 1, "address": {"city": "NYC"}}]}}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, `address.city` string")
        .option("url", f"{server.base_url}/items")
        .option("records_path", "envelope.payload")
        .option("flatten", "true")
        .load()
    )
    row = df.collect()[0]
    assert row.id == 1
    assert row["address.city"] == "NYC"


def test_infer_schema_from_sample(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a"}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .option("url", f"{server.base_url}/items")
        .option("infer_schema", "true")
        .load()
    )
    field_names = set(df.schema.fieldNames())
    assert {"id", "name"} <= field_names
    assert df.collect()[0].name == "a"


def test_streaming_cursor_pagination(spark, mock_api_server, tmp_path):
    batches = {"0": [{"id": 1, "updated_at": "2024-01-01T00:00:01Z"}]}

    def handler(path, query, headers):
        since = query.get("updated_since", "0")
        return 200, {"results": batches.get(since, [])}, {}

    server = mock_api_server(handler)
    _register(spark)

    stream_df = (
        spark.readStream.format("rest_api")
        .schema("id int, updated_at timestamp")
        .option("url", f"{server.base_url}/items")
        .option("stream_cursor_field", "updated_at")
        .option("stream_cursor_param", "updated_since")
        .option("stream_initial_value", "0")
        .load()
    )

    checkpoint = str(tmp_path / "checkpoint")
    query = (
        stream_df.writeStream.format("memory")
        .queryName("stream_out")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    result = spark.sql("select * from stream_out").collect()
    assert len(result) == 1
    assert result[0].id == 1


def test_rescued_data_column_captures_drift(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a", "region": "us", "tier": "gold"}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string, _rescued_data string")
        .option("url", f"{server.base_url}/items")
        .option("rescued_data_column", "_rescued_data")
        .load()
    )
    row = df.collect()[0]
    assert row.id == 1
    assert row.name == "a"
    import json

    assert json.loads(row["_rescued_data"]) == {"region": "us", "tier": "gold"}


def test_rescued_data_column_null_when_nothing_drifted(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a"}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string, _rescued_data string")
        .option("url", f"{server.base_url}/items")
        .option("rescued_data_column", "_rescued_data")
        .load()
    )
    row = df.collect()[0]
    assert row["_rescued_data"] is None


def test_fail_on_new_fields_raises_on_drift(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "name": "a", "unexpected": "surprise"}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string")
        .option("url", f"{server.base_url}/items")
        .option("fail_on_new_fields", "true")
        .load()
    )
    with pytest.raises(Exception, match="unexpected"):
        df.collect()


def test_rescue_column_missing_from_schema_raises_on_read(spark, mock_api_server):
    # Reader construction (where this validation lives) isn't triggered by
    # .load() alone -- .load() only builds the logical plan/schema. It runs
    # at physical execution, so the error only surfaces once an action runs.
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("rescued_data_column", "_rescued_data")
        .load()
    )
    with pytest.raises(Exception, match="rescued_data_column"):
        df.collect()


def test_schema_option_accepts_spark_json_format(spark, mock_api_server):
    import json

    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "address": {"city": "NYC"}}]}, {}

    server = mock_api_server(handler)
    _register(spark)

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
    df = (
        spark.read.format("rest_api")
        .option("url", f"{server.base_url}/items")
        .option("schema", schema_json)
        .load()
    )
    row = df.collect()[0]
    assert row.id == 1
    assert row.address.city == "NYC"


def test_batch_read_csv_response(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, "id,name,price\n1,alice,9.99\n2,bob,1.50\n", {"Content-Type": "text/csv"}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string, price double")
        .option("url", f"{server.base_url}/items.csv")
        .option("response_format", "csv")
        .load()
    )
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert [tuple(r) for r in rows] == [(1, "alice", 9.99), (2, "bob", 1.5)]


def test_batch_read_csv_with_offset_limit_pagination(spark, mock_api_server):
    def handler(path, query, headers):
        offset = int(query.get("offset", "0"))
        all_rows = ["1,a", "2,b", "3,c"]
        page = all_rows[offset : offset + 2]
        return 200, "id,name\n" + "".join(r + "\n" for r in page), {"Content-Type": "text/csv"}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, name string")
        .option("url", f"{server.base_url}/items.csv")
        .option("response_format", "csv")
        .option("pagination_type", "offset_limit")
        .option("limit", "2")
        .load()
    )
    ids = sorted(r.id for r in df.collect())
    assert ids == [1, 2, 3]


def test_batch_read_xml_response_with_nested_struct(spark, mock_api_server):
    def handler(path, query, headers):
        body = (
            "<response><items>"
            "<item><id>1</id><address><zip>10001</zip></address></item>"
            "<item><id>2</id><address><zip>10002</zip></address></item>"
            "</items></response>"
        )
        return 200, body, {"Content-Type": "application/xml"}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int, address struct<zip: int>")
        .option("url", f"{server.base_url}/items.xml")
        .option("response_format", "xml")
        .option("records_path", "items.item")
        .load()
    )
    rows = sorted(df.collect(), key=lambda r: r.id)
    assert [(r.id, r.address.zip) for r in rows] == [(1, 10001), (2, 10002)]


def test_batch_read_with_inferred_schema_and_hints(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1, "joined": "2024-01-02", "meta": {"score": 5}}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .option("url", f"{server.base_url}/items")
        .option("infer_schema", "true")
        .option("schema_hints", "joined date")
        .load()
    )
    assert dict(df.dtypes)["joined"] == "date"
    assert dict(df.dtypes)["meta"] == "struct<score:bigint>"
    row = df.collect()[0]
    assert row.id == 1
    assert row.meta.score == 5
