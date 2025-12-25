import argparse
import os
from datetime import datetime

from pyspark.sql import DataFrame, functions as F
from src.utils.spark_utils import get_spark


def transform_trips_bronze(df: DataFrame, source_name: str, year: int, month: int) -> DataFrame:
    """
    Add minimal metadata for bronze layer.
    We do not clean data here, just enforce schema and add metadata.
    """
    return (
        df
        .withColumn("file_year", F.lit(year).cast("int"))
        .withColumn("file_month", F.lit(month).cast("int"))
        .withColumn("source_system", F.lit(source_name))
        .withColumn("ingestion_ts", F.current_timestamp())
    )


def transform_zones_bronze(df: DataFrame, source_name: str) -> DataFrame:
    """
    Bronze transformation for taxi zone lookup table.
    """
    return (
        df
        .withColumn("source_system", F.lit(source_name))
        .withColumn("ingestion_ts", F.current_timestamp())
    )


def parse_months_arg(months_str: str) -> list[tuple[int, int]]:
    """
    Parse a comma separated list like '2025-01,2025-02'
    into a list of (year, month) tuples.
    """
    months: list[tuple[int, int]] = []
    for token in months_str.split(","):
        token = token.strip()
        if not token:
            continue
        try:
            dt = datetime.strptime(token, "%Y-%m")
        except ValueError:
            raise ValueError(f"Invalid month format: '{token}'. Expected YYYY-MM.")
        months.append((dt.year, dt.month))
    return months


def run_bronze_ingestion(
    raw_dir: str,
    bronze_dir: str,
    months: list[tuple[int, int]],
    zone_csv_path: str,
    source_name: str = "nyc_taxi"
) -> None:
    spark = get_spark("nyc-taxi-bronze")

    zones_raw_path = zone_csv_path
    zones_df = (
        spark.read
        .option("header", "true")
        .csv(zones_raw_path)
    )
    zones_bronze_df = transform_zones_bronze(zones_df, source_name)
    zones_bronze_output = os.path.join(bronze_dir, "zones")
    (
        zones_bronze_df
        .write
        .mode("overwrite")
        .parquet(zones_bronze_output)
    )

    for year, month in months:
        ym_str = f"{year:04d}-{month:02d}"
        input_file = os.path.join(raw_dir, f"yellow_tripdata_{ym_str}.parquet")
        if not os.path.exists(input_file):
            raise FileNotFoundError(f"Input file not found: {input_file}")

        trips_df = spark.read.parquet(input_file)
        trips_bronze_df = transform_trips_bronze(trips_df, source_name, year, month)

        output_path = os.path.join(bronze_dir, "trips")
        (
            trips_bronze_df
            .write
            .mode("append")
            .partitionBy("file_year", "file_month")
            .parquet(output_path)
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC Taxi bronze ingestion job")
    parser.add_argument(
        "--raw-dir",
        required=True,
        help="Directory containing raw parquet files (e.g. data/raw).",
    )
    parser.add_argument(
        "--bronze-dir",
        required=True,
        help="Output directory for bronze layer (e.g. data/bronze/nyc_taxi).",
    )
    parser.add_argument(
        "--months",
        required=True,
        help="Comma separated list of months, example: '2025-01,2025-02'.",
    )
    parser.add_argument(
        "--zone-csv-path",
        required=True,
        help="Path to taxi_zone_lookup.csv file.",
    )
    parser.add_argument(
        "--source-name",
        default="nyc_taxi",
        help="Logical source system name for metadata.",
    )
    args = parser.parse_args()

    months = parse_months_arg(args.months)

    run_bronze_ingestion(
        raw_dir=args.raw_dir,
        bronze_dir=args.bronze_dir,
        months=months,
        zone_csv_path=args.zone_csv_path,
        source_name=args.source_name,
    )


if __name__ == "__main__":
    main()
