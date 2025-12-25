CREATE TABLE IF NOT EXISTS dim_taxi_zone (
    location_id     INT PRIMARY KEY,
    borough         TEXT,
    zone            TEXT,
    service_zone    TEXT,
    created_at      TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS fact_trip (
    trip_id                 BIGSERIAL PRIMARY KEY,
    vendor_id               INT,
    pickup_datetime         TIMESTAMPTZ,
    dropoff_datetime        TIMESTAMPTZ,
    passenger_count         INT,
    trip_distance           DOUBLE PRECISION,
    pu_location_id          INT REFERENCES dim_taxi_zone(location_id),
    do_location_id          INT REFERENCES dim_taxi_zone(location_id),
    ratecode_id             INT,
    payment_type            INT,
    fare_amount             DOUBLE PRECISION,
    extra                   DOUBLE PRECISION,
    mta_tax                 DOUBLE PRECISION,
    tip_amount              DOUBLE PRECISION,
    tolls_amount            DOUBLE PRECISION,
    improvement_surcharge   DOUBLE PRECISION,
    total_amount            DOUBLE PRECISION,
    congestion_surcharge    DOUBLE PRECISION,
    airport_fee             DOUBLE PRECISION,
    pickup_date             DATE,
    pickup_year             INT,
    pickup_month            INT
);