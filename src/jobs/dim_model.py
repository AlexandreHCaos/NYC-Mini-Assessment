import argparse
import os

from pyspark.sql import DataFrame, functions as F
from src.utils.spark_utils import get_spark


def build_dim_taxi_zone(zones_bronze_df: DataFrame) -> DataFrame:
    """
    Build the dim_taxi_zone dimension from bronze zones table.
    Uses LocationID as natural primary key.
    """
    dim = (
        zones_bronze_df
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone").alias("service_zone"),
        )
        .dropDuplicates(["location_id"])
        .withColumn("created_at", F.current_timestamp())
    )
    return dim


def build_fact_trip(trips_bronze_df: DataFrame) -> DataFrame:
    """
    Build the fact_trip table from bronze trips.
    We keep main metrics and keys.
    Assumes standard NYC TLC yellow schema.
    """
    # Customize field names if your parquet uses different names
    fact = (
        trips_bronze_df
        .select(
            F.col("VendorID").cast("int").alias("vendor_id"),
            F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_datetime"),
            F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_datetime"),
            F.col("passenger_count").cast("int").alias("passenger_count"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.col("PULocationID").cast("int").alias("pu_location_id"),
            F.col("DOLocationID").cast("int").alias("do_location_id"),
            F.col("RatecodeID").cast("int").alias("ratecode_id"),
            F.col("payment_type").cast("int").alias("payment_type"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("extra").cast("double").alias("extra"),
            F.col("mta_tax").cast("double").alias("mta_tax"),
            F.col("tip_amount").cast("double").alias("tip_amount"),
            F.col("tolls_amount").cast("double").alias("tolls_amount"),
            F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
            F.col("total_amount").cast("double").alias("total_amount"),
            F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
            F.col("airport_fee").cast("double").alias("airport_fee"),
            F.col("file_year").cast("int").alias("file_year"),
            F.col("file_month").cast("int").alias("file_month"),
        )
        # Remove obviously invalid rows (example: negative distance)
        .filter(F.col("trip_distance") >= 0)
        # Derive date columns for partitioning
        .withColumn("pickup_date", F.to_date("pickup_datetime"))
        .withColumn("pickup_year", F.year("pickup_datetime"))
        .withColumn("pickup_month", F.month("pickup_datetime"))
    )
    return fact


def run_dim_model(
    bronze_dir: str,
    curated_dir: str,
) -> None:
    spark = get_spark("nyc-taxi-dim-model")

    # Read bronze zones
    zones_bronze_path = os.path.join(bronze_dir, "zones")
    zones_bronze_df = spark.read.parquet(zones_bronze_path)

    dim_taxi_zone_df = build_dim_taxi_zone(zones_bronze_df)

    # Read bronze trips
    trips_bronze_path = os.path.join(bronze_dir, "trips")
    trips_bronze_df = spark.read.parquet(trips_bronze_path)

    fact_trip_df = build_fact_trip(trips_bronze_df)

    # Write dim and fact as curated (gold) parquet
    dim_output = os.path.join(curated_dir, "dim_taxi_zone")
    fact_output = os.path.join(curated_dir, "fact_trip")

    (
        dim_taxi_zone_df
        .write
        .mode("overwrite")
        .parquet(dim_output)
    )

    (
        fact_trip_df
        .write
        .mode("overwrite")
        .partitionBy("pickup_year", "pickup_month")
        .parquet(fact_output)
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC Taxi dimensional model job")
    parser.add_argument(
        "--bronze-dir",
        required=True,
        help="Input bronze directory, e.g. data/bronze/nyc_taxi",
    )
    parser.add_argument(
        "--curated-dir",
        required=True,
        help="Output curated directory, e.g. data/curated/nyc_taxi",
    )
    args = parser.parse_args()

    run_dim_model(
        bronze_dir=args.bronze_dir,
        curated_dir=args.curated_dir,
    )


if __name__ == "__main__":
    main()
