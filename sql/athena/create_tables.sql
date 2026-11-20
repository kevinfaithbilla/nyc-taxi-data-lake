-- AWS Athena DDL for the data lake.
-- NOTE: only needed for the hybrid setup in docs/aws_setup.md (local Airflow writing to S3).
-- The Terraform deployment in aws/ creates these tables automatically.
-- Replace <your-bucket> with your LAKE_BUCKET, run each statement in the Athena query editor,
-- then run the MSCK REPAIR statements whenever new months land (or after each pipeline run).

CREATE DATABASE IF NOT EXISTS nyc_taxi_lake;

-- Processed layer: one row per cleaned, enriched trip
CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi_lake.yellow_trips (
  vendor_id              INT,
  pickup_ts              TIMESTAMP,
  dropoff_ts             TIMESTAMP,
  pickup_date            DATE,
  pickup_hour            INT,
  pickup_day_of_week     STRING,
  is_weekend             BOOLEAN,
  pickup_location_id     INT,
  pickup_borough         STRING,
  pickup_zone            STRING,
  dropoff_location_id    INT,
  dropoff_borough        STRING,
  dropoff_zone           STRING,
  passenger_count        INT,
  trip_distance          DOUBLE,
  trip_duration_min      DOUBLE,
  avg_speed_mph          DOUBLE,
  rate_code_id           INT,
  payment_type           INT,
  payment_type_desc      STRING,
  fare_amount            DOUBLE,
  extra                  DOUBLE,
  mta_tax                DOUBLE,
  tip_amount             DOUBLE,
  tip_pct                DOUBLE,
  tolls_amount           DOUBLE,
  improvement_surcharge  DOUBLE,
  congestion_surcharge   DOUBLE,
  airport_fee            DOUBLE,
  total_amount           DOUBLE,
  store_and_fwd_flag     STRING
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/processed/yellow_trips/';

-- Curated layer
CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi_lake.daily_trip_metrics (
  pickup_date         DATE,
  pickup_day_of_week  STRING,
  is_weekend          BOOLEAN,
  trips               BIGINT,
  total_revenue       DOUBLE,
  avg_fare            DOUBLE,
  avg_distance_miles  DOUBLE,
  avg_duration_min    DOUBLE,
  avg_speed_mph       DOUBLE,
  avg_tip_pct         DOUBLE,
  passengers          BIGINT
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/curated/daily_trip_metrics/';

CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi_lake.zone_hourly_demand (
  pickup_borough     STRING,
  pickup_zone        STRING,
  pickup_hour        INT,
  trips              BIGINT,
  avg_total_amount   DOUBLE,
  avg_duration_min   DOUBLE
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/curated/zone_hourly_demand/';

CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi_lake.payment_type_summary (
  payment_type       INT,
  payment_type_desc  STRING,
  trips              BIGINT,
  total_revenue      DOUBLE,
  avg_tip_pct        DOUBLE
)
PARTITIONED BY (year STRING, month STRING)
STORED AS PARQUET
LOCATION 's3://<your-bucket>/curated/payment_type_summary/';

-- Register the year=/month= folders as partitions
MSCK REPAIR TABLE nyc_taxi_lake.yellow_trips;
MSCK REPAIR TABLE nyc_taxi_lake.daily_trip_metrics;
MSCK REPAIR TABLE nyc_taxi_lake.zone_hourly_demand;
MSCK REPAIR TABLE nyc_taxi_lake.payment_type_summary;
