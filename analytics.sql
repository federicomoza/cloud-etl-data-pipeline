-- =====================================================
-- Analytical Queries for weather_observations Warehouse
-- =====================================================

-- 1. Average temperature and wind speed per city
SELECT
    city,
    country,
    COUNT(*) AS total_runs,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    ROUND(AVG(windspeed_kmh), 2) AS avg_wind_kmh,
    ROUND(AVG(humidity_pct), 1) AS avg_humidity_pct
FROM weather_observations
GROUP BY city, country
ORDER BY avg_temp_c DESC;

-- 2. Distribution of observations by thermal comfort band
SELECT
    comfort_level,
    COUNT(*) AS record_count,
    ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM weather_observations), 1) AS pct_total
FROM weather_observations
GROUP BY comfort_level
ORDER BY record_count DESC;

-- 3. Latest snapshot per city
SELECT w.*
FROM weather_observations w
INNER JOIN (
    SELECT city, MAX(ingested_at_utc) AS latest_ts
    FROM weather_observations
    GROUP BY city
) latest
    ON w.city = latest.city
   AND w.ingested_at_utc = latest.latest_ts
ORDER BY w.temperature_c DESC;
