from pyspark.sql import SparkSession

from src.jobs.bronze_ingestion import transform_trips_bronze


def test_transform_trips_bronze_adds_metadata():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("test-bronze")
        .getOrCreate()
    )

    df = spark.createDataFrame(
        [(1,)],
        ["dummy"],
    )

    result = transform_trips_bronze(df, source_name="test-source", year=2025, month=1)

    assert "file_year" in result.columns
    assert "file_month" in result.columns
    assert "source_system" in result.columns
    assert "ingestion_ts" in result.columns
    assert result.count() == 1

    spark.stop()
