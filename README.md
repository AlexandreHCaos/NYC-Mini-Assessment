# NYC Taxi Mini Pipeline

This repository implement an end to end data pipeline for NYC Yellow Taxi data using:
- Apache Spark (PySpark) for ingestion and transformation  
- A data lake style layout with bronze and curated layers  
- A dimensional model loaded into PostgreSQL  
- Terraform to provision minimal GCP infrastructure (GCS bucket and service account)  
- CI with GitHub Actions for linting, tests, and Terraform validation

The code runs locally with Docker, Terraform definitions target GCP and can be applied independently. (As in RUNBOOK.md)

## 1. High level architecture

```text
NYC TLC raw files (parquet + csv)
         |
         v
PySpark Job 1: bronze_ingestion.py
         |
         v
Bronze layer (local filesystem or GCS)
         |
         v
PySpark Job 2: dim_model.py
         |
         v
Curated (gold) dimensional model as parquet
         |
         v
Loader: load_to_db.py
         |
         v
PostgreSQL DW (fact_trip, dim_taxi_zone)
```

This repository implements an end to end data pipeline for NYC Yellow Taxi data using:

- Apache Spark (PySpark) for ingestion and transformation  
- A data lake style layout with bronze and curated layers  
- A dimensional model loaded into PostgreSQL  
- Terraform to provision minimal GCP infrastructure (GCS bucket and service account)  
- CI with GitHub Actions for linting, tests, and Terraform validation

The code runs locally inside Docker, while the Terraform definitions target GCP and can be applied independently.

---

## 1. High level architecture

```text
NYC TLC raw files (parquet + csv)
         |
         v
PySpark Job 1: bronze_ingestion.py
         |
         v
Bronze layer (local filesystem or GCS)
         |
         v
PySpark Job 2: dim_model.py
         |
         v
Curated (gold) dimensional model as parquet
         |
         v
Loader: load_to_db.py
         |
         v
PostgreSQL DW (fact_trip, dim_taxi_zone)
```


## 2. Datasets
### 2.1 Yellow taxi trip data (parquet)

In a prodduction deployment the bronze and curated layers would live on GCS and Spark would run on a managed service such as Dataproc
For this mini project everything runs in Docker containers using local folders under data/raw/ \
data/raw/yellow_tripdata_2025-01.parquet \
data/raw/yellow_tripdata_2025-02.parquet \
data/raw/yellow_tripdata_2025-03.parquet

### 2.2 Taxi zone lookup (csv)
Lookup table mapping numeric location IDs to human friendly attributes: data/raw/taxi_zone_lookup.csv

## 3. Data lake layout
### 3.1 Local layout
The project uses a simple layered layout that can live either on local disk or in GCS.
```text
data/
  raw/
    yellow_tripdata_YYYY-MM.parquet
    taxi_zone_lookup.csv

  bronze/
    nyc_taxi/
      trips/      (partitioned by file_year, file_month)
      zones/      (lookup parquet)

  curated/
    nyc_taxi/
      dim_taxi_zone/
      fact_trip/  (partitioned by pickup_year, pickup_month)
```

### 3.2 GCS layout (conceptual)
With a single bucket:
```text
gs://<bucket>/raw/nyc_taxi/yellow_tripdata_YYYY-MM.parquet
gs://<bucket>/raw/nyc_taxi/taxi_zone_lookup.csv

gs://<bucket>/bronze/nyc_taxi/trips/...
gs://<bucket>/bronze/nyc_taxi/zones/...
gs://<bucket>/curated/nyc_taxi/dim_taxi_zone/...
gs://<bucket>/curated/nyc_taxi/fact_trip/...
```

All Spark jobs accept --raw-dir, --bronze-dir and --curated-dir so they work with either local paths or gs:// paths.


## 4. PySpark Job 1: bronze_ingestion.py
File: src/jobs/bronze_ingestion.py

### 4.1 Responsibilities
- Read raw yellow taxi trip parquet files
- Read taxi zone lookup CSV
- Perform minimal schema enforcement and cleaning
- Add metadata columns
- Write bronze layer outputs

### 4.2 Key arguments

- --raw-dir: Parent folder for raw files. Example: data/raw or gs://.../raw/nyc_taxi.
- --bronze-dir: Root for bronze outputs. Example: data/bronze/nyc_taxi.
- --months: Comma separated list of YYYY-MM. Example: 2025-01,2025-02,2025-03.
- --zone-csv-path: Full path to taxi_zone_lookup.csv.
- --source-name: Logical source name, default nyc_taxi.

### 4.3 Bronze trips logic

For each month:
- Expect a file named yellow_tripdata_YYYY-MM.parquet under --raw-dir.
- Read it as parquet into a DataFrame.
- Add metadata columns:
  - file_year (int)
  - file_month (int)
  - source_system
  - ingestion_ts (current timestamp)

- Write to: <bronze-dir>/trips/file_year=YYYY/file_month=M/part-*.parquet

This preserves the raw structure and adds lineage and partitioning keys.

### 4.4 Bronze zones logic
- Read taxi_zone_lookup.csv with the appropriate schema.
- Add a created_at timestamp.
- Write out as parquet to: <bronze-dir>/zones/

Zones are small, so they are not partitioned.

## 5. PySpark Job 2: dim_model.py

File: src/jobs/dim_model.py

### 5.1 Responsibilities
- Read bronze trips and zones
- Clean and normalize fields
- Join zone metadata
- Build one dimension table and one fact table
- Write curated parquet outputs

### 5.2 Dimension table: dim_taxi_zone
Derived from bronze zones:

- location_id (INT, primary key, from LocationID)
- borough
- zone
- service_zone
- created_at (timestamp)

Rows are de duplicated on location_id. Written to: <curated-dir>/dim_taxi_zone/

## 6.3 Fact table: fact_trip

Derived from bronze trips:
- Grain: one row per trip.

Main columns:

- vendor_id
- pickup_datetime, dropoff_datetime
- passenger_count
- trip_distance (non negative filter)
- pu_location_id, do_location_id
- ratecode_id
- payment_type
- Monetary metrics such as fare_amount, tip_amount, tolls_amount, total_amount
- Derived attributes: pickup_date, pickup_year, pickup_month
- Written as partitioned parquet:

<curated-dir>/fact_trip/pickup_year=YYYY/pickup_month=M/part-*.parquet

The curated layer is independent of the database and can be used by other engines if needed.

## 7. PostgreSQL data warehouse

DDL: src/db/schema.sql

Loader: src/db/load_to_db.py

This is a minimal dimensional model with one dimension and one fact table.\

## 8. Historical ingestion and backfill
### 8.1 Multiple months ingestion

The bronze job accepts a comma separated list of months:
```text
--months 2025-01,2025-02,2025-03
```
For each month it reads the corresponding parquet file, enriches it with file_year and file_month and writes into partitioned bronze trips.
The dimensional model job reads all bronze trips and produces curated output for all months. The loader then loads the complete curated snapshot into the warehouse.

### 8.2 Backfill strategy
Backfill is handled by replacing the affected partitions.
Example: reprocess February 2025 only.
Remove the bronze partition for that month:
```text
rm -rf data/bronze/nyc_taxi/trips/file_year=2025/file_month=2
```
Rerun bronze ingestion only for 2025-02.
Rerun the dimensional model job.
Rerun the loader to refresh the warehouse.
Because the old partition was removed before re ingestion, duplicates are avoided.

## 9 Terraform: GCP infrastructure
Terraform files under terraform/ define minimal GCP infrastructure to support running the pipeline with GCS.
### 9.1 Variables
variables.tf defines:
- project_id (string) GCP project id
- location (string, default US) bucket location
- bucket_name (string) globally unique bucket name
- service_account_name (string, default nyc-taxi-sa) short service account id
Values are supplied either through terraform.tfvars or command line flags.

### 9.2 Resources
main.tf creates:
- google_storage_bucket.nyc_taxi
  - Single GCS bucket for raw, bronze, and curated data
  - Uniform bucket level access enabled
  - Optional lifecycle rules for object retention
- google_service_account.nyc_taxi_sa
  - Service account meant for Spark or Dataflow jobs
- google_storage_bucket_iam_member.nyc_taxi_sa_objectadmin
  * Grants roles/storage.objectAdmin to that service account on the bucket

outputs.tf exposes:
- bucket_name
- service_account_email
These values are used when configuring cloud runners and when uploading data with gsutil.

## 10. CI and quality checks

The CI pipeline in .github/workflows/ci.yml runs on pushes and pull requests to main branches and performs:

1. Python setup with version 3.11
2. Install Python dependencies
3. Lint
4. Tests
5. Terraform checks

This ensures that:
- Code style is consistent.
- Core Spark transformations are validated by tests.
- Terraform configuration is syntactically correct and formatted.