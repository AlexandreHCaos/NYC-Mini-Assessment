# This document describes how to run my NYC Taxi mini pipeline from end to end.

## On your local machine you need:
- Docker  
- docker-compose  
- Terraform (for the GCP part)  
- `gcloud` CLI (to apply Terraform to a real project)

You also need the TLC data files:
- `yellow_tripdata_2025-01.parquet` (and optionally `2025-02`, `2025-03`)  
- `taxi_zone_lookup.csv`

Place them under:

```text
nyc-taxi-pipeline/
  data/
    raw/
      yellow_tripdata_2025-01.parquet
      taxi_zone_lookup.csv
```

## Start local services with Docker
```text
cd /your/path/nyc-taxi-pipeline
docker-compose up -d --build
```
Verify that both containers are running:
```text
docker ps
```
You should see entries for something like:
- nyc-taxi-spark
- nyc-taxi-postgres

The pipeline has three main steps:
- Bronze ingestion
- Dimensional model
- Load warehouse

## All Spark jobs are run inside the Spark container.

Attach to the Spark container
```text
docker exec -it nyc-taxi-spark bash
cd /app
```

## Bronze ingestion for January 2025
```text
spark-submit \
  src/jobs/bronze_ingestion.py \
  --raw-dir data/raw \
  --bronze-dir data/bronze/nyc_taxi \
  --months 2025-01 \
  --zone-csv-path data/raw/taxi_zone_lookup.csv
```
## Bronze for multiple months
```text
spark-submit \
  src/jobs/bronze_ingestion.py \
  --raw-dir data/raw \
  --bronze-dir data/bronze/nyc_taxi \
  --months 2025-01,2025-02,2025-03 \
  --zone-csv-path data/raw/taxi_zone_lookup.csv
```

Parameters:
- --raw-dir defines where the raw parquet and CSV live.
- --bronze-dir is where bronze outputs will be written.
- --months is a comma separated list of YYYY-MM.
- --zone-csv-path points to taxi_zone_lookup.csv.

After the command completes, verify the bronze output:
```text
ls data/bronze/nyc_taxi
# expected: trips  zones

ls data/bronze/nyc_taxi/trips
ls data/bronze/nyc_taxi/zones
```

## Check partitions:
```text
ls data/bronze/nyc_taxi/trips/file_year=2025
# expected: file_month=1
```

## Build the dimensional model
Run the curated job:
```text
spark-submit \
  src/jobs/dim_model.py \
  --bronze-dir data/bronze/nyc_taxi \
  --curated-dir data/curated/nyc_taxi
```
Parameters:
- --bronze-dir is the root of the bronze layer for NYC Taxi.
- --curated-dir is where curated tables will be written.

After it finishes, verify the curated output:
```text
ls data/curated/nyc_taxi
# expected: dim_taxi_zone  fact_trip

ls data/curated/nyc_taxi/fact_trip
# expected: pickup_year=2025

ls data/curated/nyc_taxi/fact_trip/pickup_year=2025
# expected: pickup_month=1
```

## Load curated data into Postgres

The loader uses Spark to read parquet and Python to stream data into Postgres.
Because the fact table is large, I recommend to give additional memory to the Spark driver and executor.
```text
spark-submit \
  --conf spark.driver.memory=4g \
  --conf spark.executor.memory=4g \
  src/db/load_to_db.py \
  --curated-dir data/curated/nyc_taxi \
  --pg-host nyc-taxi-postgres \
  --pg-port 5432
```

Defaults used by the loader:

- --pg-db defaults to nyc_taxi_dw.
- --pg-user defaults to nyc_taxi.
- --pg-password defaults to nyc_taxi.

If the command returns without error, the data warehouse should be populated.

## Validate results in Postgres

From the host (outside any container):
```text
psql -h localhost -p 5432 -U nyc_taxi -d nyc_taxi_dw
# password: nyc_taxi
```

Run basic checks:
```text
SELECT COUNT(*) FROM dim_taxi_zone;
SELECT COUNT(*) FROM fact_trip;

SELECT pickup_year, pickup_month, COUNT(*)
FROM fact_trip
GROUP BY pickup_year, pickup_month
ORDER BY pickup_year, pickup_month;
```

You should see:
dim_taxi_zone row count equal to the number of zone lookup entries.
A non zero fact_trip row count for pickup_year = 2025 and pickup_month = 1.

Validate a join:
```text
SELECT
  ft.pickup_year,
  ft.pickup_month,
  dz.borough,
  COUNT(*) AS trips
FROM fact_trip ft
JOIN dim_taxi_zone dz
  ON ft.pu_location_id = dz.location_id
GROUP BY ft.pickup_year, ft.pickup_month, dz.borough
ORDER BY ft.pickup_year, ft.pickup_month, trips DESC
LIMIT 20;
```

## To backfill a specific month (for example February 2025):

Remove the bronze partition for that month:
```text
rm -rf data/bronze/nyc_taxi/trips/file_year=2025/file_month=2
```

Rerun bronze only for that month:
```text
spark-submit \
  src/jobs/bronze_ingestion.py \
  --raw-dir data/raw \
  --bronze-dir data/bronze/nyc_taxi \
  --months 2025-02 \
  --zone-csv-path data/raw/taxi_zone_lookup.csv
```

Rerun the dim model job:
```text
spark-submit \
  src/jobs/dim_model.py \
  --bronze-dir data/bronze/nyc_taxi \
  --curated-dir data/curated/nyc_taxi
```

Reload Postgres:
```text
spark-submit \
  --conf spark.driver.memory=4g \
  --conf spark.executor.memory=4g \
  src/db/load_to_db.py \
  --curated-dir data/curated/nyc_taxi \
  --pg-host nyc-taxi-postgres \
  --pg-port 5432
```

This pattern avoids duplicates and keeps the warehouse in sync with the bronze partitions.

## Run unit tests

You can run unit tests inside the Spark container:
```text
docker exec -it nyc-taxi-spark bash
cd /app

pytest
```