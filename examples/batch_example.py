# Databricks notebook / job example: batch pull of a paginated REST API
# into the Bronze layer as Delta.

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_rest_api_reader import RestApiDataSource

spark.dataSource.register(RestApiDataSource)

# Resolve secrets on the driver *before* passing them as options — executors
# don't have access to dbutils.
api_token = dbutils.secrets.get("api-scope", "api-token")

# Schemas are defined as StructType objects (nested data as real
# struct/array fields), not DDL strings.
ITEMS_SCHEMA = StructType(
    [
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("status", StringType()),
        StructField("updated_at", TimestampType()),
    ]
)

df = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "bearer")
    .option("token", api_token)
    .option("pagination_type", "page_number")
    .option("page_param", "page")
    .option("page_size_param", "page_size")
    .option("page_size", "200")
    .option("timeout", "30")
    .option("max_retries", "5")
    .load()
)

(df.write.format("delta").mode("append").saveAsTable("main.bronze.items_raw"))

# --- Alternative: parallelize across N pages up front instead of paginating
# sequentially within one partition (useful when the API supports arbitrary
# page numbers and you want maximum fan-out) ---
#
# df = (
#     spark.read.format("rest_api")
#     .schema(ITEMS_SCHEMA)
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "bearer")
#     .option("token", api_token)
#     .option("pages", "20")
#     .load()
# )

# --- Alternative: partition by an explicit list of param overrides, e.g.
# one partition per region, each fully paginated on its own ---
#
# df = (
#     spark.read.format("rest_api")
#     .schema(StructType(ITEMS_SCHEMA.fields + [StructField("region", StringType())]))
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "oauth2_client_credentials")
#     .option("oauth_token_url", "https://auth.example.com/oauth/token")
#     .option("oauth_client_id", dbutils.secrets.get("api-scope", "client-id"))
#     .option("oauth_client_secret", dbutils.secrets.get("api-scope", "client-secret"))
#     .option("pagination_type", "cursor")
#     .option("next_cursor_path", "meta.next_cursor")
#     .option("partitions", '[{"region": "us"}, {"region": "eu"}, {"region": "apac"}]')
#     .load()
# )

# --- Alternative: offset/limit pagination (skip/take style APIs) ---
#
# df = (
#     spark.read.format("rest_api")
#     .schema(ITEMS_SCHEMA)
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "api_key")
#     .option("api_key_value", dbutils.secrets.get("api-scope", "api-key"))
#     .option("pagination_type", "offset_limit")
#     .option("offset_param", "skip")
#     .option("limit_param", "take")
#     .option("limit", "500")
#     .load()
# )

# --- Alternative: RFC 5988 Link-header pagination (GitHub/Stripe-style) ---
#
# df = (
#     spark.read.format("rest_api")
#     .schema(ITEMS_SCHEMA)
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "bearer")
#     .option("token", api_token)
#     .option("pagination_type", "link_header")
#     .load()
# )

# --- Alternative: custom envelope shape + flattening nested objects ---
# Response body looks like:
#   {"envelope": {"payload": [{"id": 1, "address": {"city": "NYC"}}, ...]}}
# Without `flatten`, `address` is simply a nested struct column:
# StructField("address", StructType([StructField("city", StringType())])).
# With `flatten`, `address.city` becomes its own dotted top-level column:
#
# df = (
#     spark.read.format("rest_api")
#     .schema(StructType([StructField("id", IntegerType()), StructField("address.city", StringType())]))
#     .option("url", "https://api.example.com/v1/items")
#     .option("records_path", "envelope.payload")
#     .option("flatten", "true")
#     .load()
# )

# --- Alternative: guard against schema drift instead of silently dropping
# fields the API adds later, or losing them without any signal at all ---
#
# df = (
#     spark.read.format("rest_api")
#     .schema(StructType(ITEMS_SCHEMA.fields + [StructField("_rescued_data", StringType())]))
#     .option("url", "https://api.example.com/v1/items")
#     .option("rescued_data_column", "_rescued_data")  # captures unknown fields as JSON
#     # .option("fail_on_new_fields", "true")           # or: raise immediately instead
#     .load()
# )

# --- Alternative: pass the StructType through the `schema` option instead
# of `.schema(...)` -- serialize it with `.json()` (Spark's own JSON schema
# representation; also what `df.schema.json()` produces on any DataFrame) ---
#
# df = (
#     spark.read.format("rest_api")
#     .option("url", "https://api.example.com/v1/items")
#     .option("schema", ITEMS_SCHEMA.json())
#     .load()
# )

# --- Alternative: no schema on hand at all -- sample the first page and
# infer one, Auto Loader-style. Nested objects are inferred as real
# struct/array fields. `schema_hints` overrides individual inferred types
# (dotted paths reach into nested structs), and `infer_column_types=false`
# keeps every leaf a string while preserving the nested struct shape ---
#
# df = (
#     spark.read.format("rest_api")
#     .option("url", "https://api.example.com/v1/items")
#     .option("infer_schema", "true")
#     .option("schema_hints", "updated_at timestamp, user.dob date")
#     # .option("infer_column_types", "false")
#     .load()
# )

# --- Alternative: non-JSON response bodies. `response_format` supports
# csv (header row required; try infer_schema to type the columns) and xml
# (elements map to nested structs; repeated elements to arrays) ---
#
# df = (
#     spark.read.format("rest_api")
#     .option("url", "https://api.example.com/v1/report.csv")
#     .option("response_format", "csv")
#     .option("infer_schema", "true")
#     .load()
# )
#
# df = (
#     spark.read.format("rest_api")
#     .option("url", "https://api.example.com/v1/items.xml")
#     .option("response_format", "xml")
#     .option("records_path", "items.item")
#     .option("infer_schema", "true")
#     .load()
# )

# See auth_examples.py for every supported auth_type side by side.
