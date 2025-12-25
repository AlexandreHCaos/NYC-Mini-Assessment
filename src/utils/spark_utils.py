from pyspark.sql import SparkSession


def get_spark(app_name: str = "nyc-taxi-pipeline") -> SparkSession:
    """
    Create or get a SparkSession configured for local use.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    return spark
