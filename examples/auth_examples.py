# One self-contained snippet per auth_type. Each block is independent --
# copy the one you need. All secrets are resolved via dbutils.secrets.get(...)
# on the driver *before* being passed to .option(...): executors don't have
# dbutils, and options are plain strings shipped to executors as part of the
# reader, so this is the only place a secret lookup can happen.

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_rest_api_reader import RestApiDataSource

spark.dataSource.register(RestApiDataSource)

ITEMS_SCHEMA = StructType(
    [
        StructField("id", IntegerType()),
        StructField("name", StringType()),
    ]
)


# --- none: no auth at all -----------------------------------------------
df_none = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/public-items")
    .load()
)


# --- basic: HTTP Basic auth ----------------------------------------------
username = dbutils.secrets.get("api-scope", "username")
password = dbutils.secrets.get("api-scope", "password")

df_basic = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "basic")
    .option("username", username)
    .option("password", password)
    .load()
)


# --- bearer: static bearer token ------------------------------------------
token = dbutils.secrets.get("api-scope", "api-token")

df_bearer = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "bearer")
    .option("token", token)
    .load()
)


# --- api_key: sent as a header (default) ----------------------------------
api_key = dbutils.secrets.get("api-scope", "api-key")

df_api_key_header = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "api_key")
    .option("api_key_value", api_key)
    .option("api_key_name", "X-Api-Key")  # header name; api_key_location defaults to "header"
    .load()
)


# --- api_key: sent as a query param instead --------------------------------
df_api_key_query = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "api_key")
    .option("api_key_value", api_key)
    .option("api_key_name", "api_key")  # query param name
    .option("api_key_location", "query")
    .load()
)


# --- header: escape hatch for a custom/non-standard auth scheme -----------
# Whatever headers the API's docs ask for -- e.g. a vendor-specific signature
# header computed ahead of time, or multiple headers required together.
signing_key = dbutils.secrets.get("api-scope", "signing-key")

df_custom_header = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "header")
    .option("auth_headers", f'{{"X-Signing-Key": "{signing_key}", "X-Client-Id": "acme-corp"}}')
    .load()
)


# --- oauth2_client_credentials: RFC 6749 client_credentials grant ----------
# Token is fetched lazily per executor process and cached until ~30s before
# expiry -- no manual refresh logic needed.
client_id = dbutils.secrets.get("api-scope", "client-id")
client_secret = dbutils.secrets.get("api-scope", "client-secret")

df_oauth2 = (
    spark.read.format("rest_api")
    .schema(ITEMS_SCHEMA)
    .option("url", "https://api.example.com/v1/items")
    .option("auth_type", "oauth2_client_credentials")
    .option("oauth_token_url", "https://auth.example.com/oauth/token")
    .option("oauth_client_id", client_id)
    .option("oauth_client_secret", client_secret)
    .option("oauth_scope", "items.read")  # optional, omit if the API doesn't use scopes
    .load()
)

# Some auth servers expect client_id/client_secret in the token request body
# instead of HTTP Basic auth on the token endpoint -- set oauth_client_auth_mode
# to "body" for those (default is "basic"):
#
# .option("oauth_client_auth_mode", "body")
