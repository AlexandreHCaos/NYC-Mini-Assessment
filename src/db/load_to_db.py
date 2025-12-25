import os
import argparse

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame
from src.utils.spark_utils import get_spark


def load_dim_taxi_zone(cur, dim_df: DataFrame) -> None:
    """
    Load dim_taxi_zone into Postgres.
    """
    rows = [
        (
            row["location_id"],
            row["borough"],
            row["zone"],
            row["service_zone"],
            row["created_at"],
        )
        for row in dim_df.collect()
    ]

    execute_values(
        cur,
        """
        INSERT INTO dim_taxi_zone (
            location_id, borough, zone, service_zone, created_at
        )
        VALUES %s
        """,
        rows,
    )


def load_fact_trip(cur, fact_df: DataFrame, batch_size: int = 5000) -> None:
    """
    Load fact_trip into Postgres in batches, to avoid collecting the entire DataFrame
    into driver memory at once.
    """

    insert_sql = """
        INSERT INTO fact_trip (
            vendor_id,
            pickup_datetime,
            dropoff_datetime,
            passenger_count,
            trip_distance,
            pu_location_id,
            do_location_id,
            ratecode_id,
            payment_type,
            fare_amount,
            extra,
            mta_tax,
            tip_amount,
            tolls_amount,
            improvement_surcharge,
            total_amount,
            congestion_surcharge,
            airport_fee,
            pickup_date,
            pickup_year,
            pickup_month
        )
        VALUES %s
    """

    def row_to_tuple(row) -> tuple:
        return (
            row["vendor_id"],
            row["pickup_datetime"],
            row["dropoff_datetime"],
            row["passenger_count"],
            row["trip_distance"],
            row["pu_location_id"],
            row["do_location_id"],
            row["ratecode_id"],
            row["payment_type"],
            row["fare_amount"],
            row["extra"],
            row["mta_tax"],
            row["tip_amount"],
            row["tolls_amount"],
            row["improvement_surcharge"],
            row["total_amount"],
            row["congestion_surcharge"],
            row["airport_fee"],
            row["pickup_date"],
            row["pickup_year"],
            row["pickup_month"],
        )

    buffer: list[tuple] = []

    # Stream rows partition by partition instead of one big collect()
    for row in fact_df.toLocalIterator():
        buffer.append(row_to_tuple(row))
        if len(buffer) >= batch_size:
            execute_values(cur, insert_sql, buffer)
            buffer.clear()

    if buffer:
        execute_values(cur, insert_sql, buffer)


def main() -> None:
    parser = argparse.ArgumentParser(description="Load curated data into Postgres DW")
    parser.add_argument(
        "--curated-dir",
        required=True,
        help="Curated directory, e.g. data/curated/nyc_taxi",
    )
    parser.add_argument(
        "--pg-host",
        default="nyc-taxi-postgres",
        help="Postgres host",
    )
    parser.add_argument(
        "--pg-port",
        default="5432",
        help="Postgres port",
    )
    parser.add_argument(
        "--pg-db",
        default="nyc_taxi_dw",
        help="Postgres database name",
    )
    parser.add_argument(
        "--pg-user",
        default="nyc_taxi",
        help="Postgres user",
    )
    parser.add_argument(
        "--pg-password",
        default="nyc_taxi",
        help="Postgres password",
    )
    args = parser.parse_args()

    spark = get_spark("nyc-taxi-load-db")

    dim_path = os.path.join(args.curated_dir, "dim_taxi_zone")
    fact_path = os.path.join(args.curated_dir, "fact_trip")

    dim_df = spark.read.parquet(dim_path)
    fact_df = spark.read.parquet(fact_path)

    conn = psycopg2.connect(
        host=args.pg_host,
        port=args.pg_port,
        dbname=args.pg_db,
        user=args.pg_user,
        password=args.pg_password,
    )
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE fact_trip, dim_taxi_zone;")
            load_dim_taxi_zone(cur, dim_df)
            load_fact_trip(cur, fact_df)

        conn.commit()
    finally:
        conn.close()



if __name__ == "__main__":
    main()
