INSERT INTO lakehouse.mobility.silver_rides
SELECT ride_id, event_ts, pickup_zone, dropoff_zone, trip_distance_km, fare_amount, payment_type
FROM rides_source
WHERE ride_id IS NOT NULL
  AND event_ts IS NOT NULL
  AND pickup_zone IS NOT NULL AND TRIM(pickup_zone) <> ''
  AND dropoff_zone IS NOT NULL AND TRIM(dropoff_zone) <> ''
  AND trip_distance_km > 0
  AND fare_amount >= 0;
