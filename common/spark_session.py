from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Session Spark partagée par tous nos jobs (la config est dans spark-defaults.conf)."""
    return SparkSession.builder.appName(app_name).getOrCreate()