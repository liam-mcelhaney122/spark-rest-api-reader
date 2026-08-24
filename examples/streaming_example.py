# Databricks job example: incremental streaming pull, driven by a cursor
# field (`updated_at`) in the API's own response, with Spark handling
# checkpointing/retries between micro-batches.

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_rest_api_reader import RestApiDataSource

spark.dataSource.register(RestApiDataSource)

ITEMS_SCHEMA = StructType(
    [
        StructField("id", IntegerType()),
        StructField("name", StringType()),
        StructField("status", StringType()),
        StructField("updated_at", TimestampType()),
    ]
)

api_key = dbutils.secrets.get("api-scope", "api-key")

stream_df = (
    spark.readStream.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "api_key")
    .option("api_key_value", api_key)
    .option("api_key_name", "X-Api-Key")
    .option("pagination_type", "page_number")
    .option("stream_cursor_field", "updated_at")
    .option("stream_cursor_param", "updated_since")
    .option("stream_initial_value", "1970-01-01T00:00:00Z")
    .load()
)

(
    stream_df.writeStream.format("delta")
    .option("checkpointLocation", "/Volumes/main/bronze/_checkpoints/items")
    .trigger(processingTime="5 minutes")
    .toTable("main.bronze.items_raw")
)

# --- Alternative: cursor field is a raw (non-zero-padded) number, e.g. an
# auto-increment row id -- the default cursor comparison is lexicographic
# (correct for ISO-8601 timestamps and zero-padded ids, wrong for raw
# numbers once they cross a digit-count boundary: "9" > "10" as strings).
# stream_cursor_is_numeric fixes the comparison; it does not change how the
# cursor value itself is sent upstream.
#
# stream_df = (
#     spark.readStream.format("rest_api")
#     .schema(StructType([StructField("id", IntegerType()), StructField("name", StringType()), StructField("row_id", LongType())]))
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "api_key")
#     .option("api_key_value", api_key)
#     .option("stream_cursor_field", "row_id")
#     .option("stream_cursor_param", "since_id")
#     .option("stream_initial_value", "0")
#     .option("stream_cursor_is_numeric", "true")
#     .load()
# )

# --- Alternative: cursor field is nested in the response, e.g.
# {"id": 1, "meta": {"updated_at": "..."}} -- stream_cursor_field supports
# the same dot-path syntax as records_path/next_cursor_path ---
#
# stream_df = (
#     spark.readStream.format("rest_api")
#     .schema(
#         StructType(
#             [
#                 StructField("id", IntegerType()),
#                 StructField("name", StringType()),
#                 StructField("meta", StructType([StructField("updated_at", TimestampType())])),
#             ]
#         )
#     )
#     .option("url", "https://api.example.com/v1/items")
#     .option("auth_type", "api_key")
#     .option("api_key_value", api_key)
#     .option("stream_cursor_field", "meta.updated_at")
#     .option("stream_cursor_param", "updated_since")
#     .option("stream_initial_value", "1970-01-01T00:00:00Z")
#     .load()
# )
