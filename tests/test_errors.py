import pytest

from spark_rest_api_reader import ResponseError, RestApiDataSource
from spark_rest_api_reader.config import ConfigError, parse_config
from spark_rest_api_reader.errors import build_response_checker


def _register(spark, cls=RestApiDataSource):
    try:
        spark.dataSource.register(cls)
    except Exception:
        # already registered by a previous test in this session
        pass


# ---------------------------------------------------------------- unit level


def test_no_checks_configured_returns_none():
    assert build_response_checker(None, None) is None


def test_error_path_hit_raises_with_payload():
    check = build_response_checker("error", None)
    with pytest.raises(ResponseError, match="Token Required"):
        check({"error": {"code": 499, "message": "Token Required"}}, "http://x/query")


def test_error_path_miss_is_silent():
    check = build_response_checker("error.code", None)
    check({"features": [{"id": 1}]}, "http://x/query")
    check({"error": None}, "http://x/query")  # explicit null is not an error


def test_validator_message_raises_and_none_passes():
    def validator(body):
        if body.get("status") != "ok":
            return f"status was {body.get('status')!r}"

    check = build_response_checker(None, validator)
    check({"status": "ok"}, "http://x")
    with pytest.raises(ResponseError, match="status was 'failed'"):
        check({"status": "failed"}, "http://x")


def test_error_path_and_validator_compose():
    check = build_response_checker("error", lambda body: "rejected")
    # error_path is checked first, so its message wins
    with pytest.raises(ResponseError, match="contains an error"):
        check({"error": "boom"}, "http://x")
    with pytest.raises(ResponseError, match="rejected"):
        check({"fine": True}, "http://x")


def test_response_validator_option_is_rejected():
    with pytest.raises(ConfigError, match="subclass"):
        parse_config({"url": "http://x", "response_validator": "my_fn"})


# ------------------------------------------------------------ through spark


def test_error_body_with_http_200_fails_the_read(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"error": {"code": 499, "message": "Token Required"}}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/query")
        .option("error_path", "error")
        .load()
    )
    with pytest.raises(Exception, match="Token Required"):
        df.collect()


def test_error_path_absent_reads_normally(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1}, {"id": 2}]}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("error_path", "error")
        .load()
    )
    assert sorted(r.id for r in df.collect()) == [1, 2]


def test_error_body_mid_pagination_fails_instead_of_truncating(spark, mock_api_server):
    # Regression guard: before error_path existed, an in-band error on a
    # later page just ended pagination early and silently truncated the data.
    def handler(path, query, headers):
        page = int(query.get("page", "1"))
        if page == 1:
            return 200, {"results": [{"id": 1}, {"id": 2}]}, {}
        return 200, {"error": {"message": "quota exhausted"}, "results": []}, {}

    server = mock_api_server(handler)
    _register(spark)

    df = (
        spark.read.format("rest_api")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .option("pagination_type", "page_number")
        .option("error_path", "error")
        .load()
    )
    with pytest.raises(Exception, match="quota exhausted"):
        df.collect()


def test_error_path_fails_schema_inference_with_real_cause(spark, mock_api_server):
    # Without error_path this surfaces as "zero records to infer from";
    # with it, the actual API error reaches the user.
    def handler(path, query, headers):
        return 200, {"error": {"message": "Invalid URL"}}, {}

    server = mock_api_server(handler)
    _register(spark)

    with pytest.raises(Exception, match="Invalid URL"):
        (
            spark.read.format("rest_api")
            .option("url", f"{server.base_url}/query")
            .option("error_path", "error")
            .option("infer_schema", "true")
            .load()
        )


def test_subclass_response_validator_travels_to_workers(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 1}], "warnings": ["partial outage"]}, {}

    server = mock_api_server(handler)

    class ValidatedDataSource(RestApiDataSource):
        @classmethod
        def name(cls):
            return "rest_api_validated"

        @staticmethod
        def response_validator(body):
            if body.get("warnings"):
                return f"upstream warnings: {body['warnings']}"

    _register(spark, ValidatedDataSource)

    df = (
        spark.read.format("rest_api_validated")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .load()
    )
    with pytest.raises(Exception, match="partial outage"):
        df.collect()


def test_subclass_validator_accepting_body_reads_normally(spark, mock_api_server):
    def handler(path, query, headers):
        return 200, {"results": [{"id": 7}]}, {}

    server = mock_api_server(handler)

    class QuietDataSource(RestApiDataSource):
        @classmethod
        def name(cls):
            return "rest_api_quiet"

        @staticmethod
        def response_validator(body):
            return None

    _register(spark, QuietDataSource)

    df = (
        spark.read.format("rest_api_quiet")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .load()
    )
    assert [r.id for r in df.collect()] == [7]


def test_plain_function_class_attribute_also_works(spark, mock_api_server):
    # The hook shouldn't require remembering @staticmethod: a bare function
    # assigned in the class body must be resolved unbound, not as a method.
    def handler(path, query, headers):
        return 200, {"error": "nope"}, {}

    server = mock_api_server(handler)

    class BareFnDataSource(RestApiDataSource):
        @classmethod
        def name(cls):
            return "rest_api_bare_fn"

        def response_validator(body):  # noqa: N805 - deliberately not a method
            if isinstance(body, dict) and "error" in body:
                return str(body["error"])

    _register(spark, BareFnDataSource)

    df = (
        spark.read.format("rest_api_bare_fn")
        .schema("id int")
        .option("url", f"{server.base_url}/items")
        .load()
    )
    with pytest.raises(Exception, match="nope"):
        df.collect()
