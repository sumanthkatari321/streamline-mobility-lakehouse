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
