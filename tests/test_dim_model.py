from pyspark.sql import SparkSession

from src.jobs.dim_model import build_dim_taxi_zone, build_fact_trip


def _get_spark():
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("test-dim")
        .getOrCreate()
    )


def test_build_dim_taxi_zone():
    spark = _get_spark()

    df = spark.createDataFrame(
        [
            (1, "Manhattan", "Zone A", "Yellow Zone"),
            (2, "Queens", "Zone B", "Boro Zone"),
        ],
        ["LocationID", "Borough", "Zone", "service_zone"],
    )

    dim_df = build_dim_taxi_zone(df)
    assert dim_df.count() == 2
    assert "location_id" in dim_df.columns

    spark.stop()


def test_build_fact_trip():
    spark = _get_spark()

    df = spark.createDataFrame(
        [
            (
                1,
                "2025-01-01 10:00:00",
                "2025-01-01 10:30:00",
                1,
                2.5,
                10,
                20,
                1,
                1,
                10.0,
                0.5,
                0.5,
                2.0,
                0.0,
                0.3,
                13.3,
                2.75,
                0.0,
                2025,
                1,
            )
        ],
        [
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "trip_distance",
            "PULocationID",
            "DOLocationID",
            "RatecodeID",
            "payment_type",
            "fare_amount",
            "extra",
            "mta_tax",
            "tip_amount",
            "tolls_amount",
            "improvement_surcharge",
            "total_amount",
            "congestion_surcharge",
            "airport_fee",
            "file_year",
            "file_month",
        ],
    )

    fact_df = build_fact_trip(df)
    assert fact_df.count() == 1
    assert "pickup_year" in fact_df.columns
    assert "pickup_month" in fact_df.columns

    spark.stop()
