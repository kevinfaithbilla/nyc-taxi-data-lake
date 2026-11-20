-- Example analytics queries on the lake (AWS Athena / Presto SQL).
-- Partition filters (year, month) keep scans - and cost - small.

-- 1. Monthly KPIs
SELECT year, month,
       SUM(trips)                         AS trips,
       ROUND(SUM(total_revenue), 0)       AS revenue,
       ROUND(SUM(total_revenue) / SUM(trips), 2) AS revenue_per_trip
FROM nyc_taxi_lake.daily_trip_metrics
GROUP BY year, month
ORDER BY year, month;

-- 2. Busiest pickup zones in a month
SELECT pickup_borough, pickup_zone, SUM(trips) AS trips
FROM nyc_taxi_lake.zone_hourly_demand
WHERE year = '2024' AND month = '01'
GROUP BY pickup_borough, pickup_zone
ORDER BY trips DESC
LIMIT 10;

-- 3. Rush hour vs. off-peak average speed in Manhattan
SELECT CASE WHEN pickup_hour IN (7, 8, 9, 16, 17, 18) THEN 'rush hour' ELSE 'off-peak' END AS period,
       ROUND(AVG(avg_speed_mph), 1) AS avg_speed_mph,
       COUNT(*)                     AS trips
FROM nyc_taxi_lake.yellow_trips
WHERE year = '2024' AND month = '01' AND pickup_borough = 'Manhattan'
GROUP BY 1;

-- 4. Airport trips: average fare and tip by payment type
SELECT payment_type_desc,
       COUNT(*)                 AS trips,
       ROUND(AVG(total_amount), 2) AS avg_total,
       ROUND(AVG(tip_pct), 1)      AS avg_tip_pct
FROM nyc_taxi_lake.yellow_trips
WHERE year = '2024' AND month = '01'
  AND (pickup_zone LIKE '%Airport%' OR dropoff_zone LIKE '%Airport%')
GROUP BY payment_type_desc
ORDER BY trips DESC;
