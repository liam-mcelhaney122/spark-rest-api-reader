"""
A generic Spark Data Source for reading GET REST APIs into DataFrames,
batch or streaming, built on the Python Data Source API (Spark 4.0+ /
DBR 15.4+).

Usage:

    from spark_rest_api_reader import RestApiDataSource

    spark.dataSource.register(RestApiDataSource)

    df = (
        spark.read.format("rest_api")
        .option("url", "https://api.example.com/v1/items")
        .option("auth_type", "bearer")
        .option("token", dbutils.secrets.get("api-scope", "api-token"))
        .load()
    )

See README.md for the full option reference.
"""

from .datasource import RestApiDataSource
from .errors import ResponseError

__all__ = ["RestApiDataSource", "ResponseError"]
__version__ = "0.3.0"
