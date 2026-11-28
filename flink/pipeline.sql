-- Run these statements with the Flink SQL client from inside the JobManager container.
-- Start both INSERT statements as separate SQL client sessions; each is a continuous job.

CREATE CATALOG lakehouse WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://nessie:19120/iceberg',
  'warehouse' = 's3://lakehouse/warehouse',
  'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://minio:9000',
  's3.access-key-id' = 'lakehouse',
  's3.secret-access-key' = 'lakehouse123',
  's3.path-style-access' = 'true'
);

CREATE DATABASE IF NOT EXISTS lakehouse.mobility;

CREATE TABLE IF NOT EXISTS lakehouse.mobility.silver_rides (
  ride_id STRING,
  event_time TIMESTAMP_LTZ(3),
  pickup_zone STRING,
  dropoff_zone STRING,
  trip_distance_km DOUBLE,
  fare_amount DOUBLE,
  payment_type STRING,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) PARTITIONED BY (days(event_time)) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.upsert.enabled' = 'false'
);

CREATE TABLE IF NOT EXISTS lakehouse.mobility.gold_zone_5m (
  window_start TIMESTAMP_LTZ(3),
  window_end TIMESTAMP_LTZ(3),
  pickup_zone STRING,
  ride_count BIGINT,
  total_fare DOUBLE,
  avg_distance_km DOUBLE,
  PRIMARY KEY (window_start, pickup_zone) NOT ENFORCED
) PARTITIONED BY (days(window_start)) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet'
);

CREATE TABLE rides_source (
  ride_id STRING,
  event_time STRING,
  pickup_zone STRING,
  dropoff_zone STRING,
  trip_distance_km DOUBLE,
  fare_amount DOUBLE,
  payment_type STRING,
  event_ts AS TO_TIMESTAMP_LTZ(UNIX_TIMESTAMP(event_time, 'yyyy-MM-dd''T''HH:mm:ss''Z''') * 1000, 3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'mobility.rides',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'streamline-flink',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- Run each INSERT in its own SQL client session after the DDL above.
INSERT INTO lakehouse.mobility.silver_rides
SELECT ride_id, event_ts, pickup_zone, dropoff_zone, trip_distance_km, fare_amount, payment_type
FROM rides_source
WHERE ride_id IS NOT NULL
  AND event_ts IS NOT NULL
  AND pickup_zone IS NOT NULL AND TRIM(pickup_zone) <> ''
  AND dropoff_zone IS NOT NULL AND TRIM(dropoff_zone) <> ''
  AND trip_distance_km > 0
  AND fare_amount >= 0;

INSERT INTO lakehouse.mobility.gold_zone_5m
SELECT window_start, window_end, pickup_zone,
       COUNT(*) AS ride_count,
       SUM(fare_amount) AS total_fare,
       AVG(trip_distance_km) AS avg_distance_km
FROM TABLE(TUMBLE(TABLE rides_source, DESCRIPTOR(event_ts), INTERVAL '5' MINUTES))
WHERE ride_id IS NOT NULL
  AND pickup_zone IS NOT NULL AND TRIM(pickup_zone) <> ''
  AND trip_distance_km > 0
  AND fare_amount >= 0
GROUP BY window_start, window_end, pickup_zone;
