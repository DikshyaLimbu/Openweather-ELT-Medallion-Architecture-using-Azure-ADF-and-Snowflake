select * from silver.weather_clean where filename like '%case_a2%';

--
-- Get the nearest row before the target timestamp
SELECT *
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
WHERE observation_ts = (
  SELECT MAX(observation_ts)
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN
  WHERE observation_ts < '2025-09-25 11:33:46'
)
UNION ALL
-- Get the nearest row after the target timestamp
SELECT *
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
WHERE observation_ts = (
  SELECT MIN(observation_ts)
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN
  WHERE observation_ts > '2025-09-25 11:33:46'
);

-- should have 2 rows, last with case a2

SELECT city, observation_ts, COUNT(*) AS cnt
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
GROUP BY city, observation_ts
HAVING COUNT(*) > 1;

-- 2 count of rows, since 1 observation has a scd open

WITH dupes AS (
  SELECT city, observation_ts, version_no
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN
  GROUP BY city, observation_ts, version_no
  HAVING COUNT(*) > 1
)
SELECT wc.*
FROM OPENWEATHER.SILVER.WEATHER_CLEAN wc
JOIN dupes d
  ON wc.city = d.city
 AND wc.observation_ts = d.observation_ts
ORDER BY wc.city, wc.observation_ts, wc.version_no;
-- 0 rows since, they have different versions 

-- Validation SQL
SELECT *
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
WHERE temp IS NULL
   OR weather_id IS NULL
   OR weather_main IS NULL
   OR weather_desc IS NULL
   OR observation_ts IS NULL;
-- should have no rows

SELECT *
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
WHERE temp < -100 OR temp > 60          -- Celsius temperature range
   OR feels_like < -100 OR feels_like > 60
   OR temp_min > temp_max
   OR humidity < 0 OR humidity > 100
   OR pressure < 800 OR pressure > 1100 -- hPa, typical sea-level range
   OR wind_speed < 0
   OR wind_deg < 0 OR wind_deg > 360
   OR visibility < 0;
-- should have no rows

-- Check for Duplicates in Weather Signature
WITH sig_dupes AS (
  SELECT city, observation_ts, weather_signature, COUNT(*) AS cnt
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN
  GROUP BY city, observation_ts, weather_signature
  HAVING COUNT(*) > 1
)
SELECT wc.*
FROM OPENWEATHER.SILVER.WEATHER_CLEAN wc
JOIN sig_dupes d
  ON wc.city = d.city
 AND wc.observation_ts = d.observation_ts
 AND wc.weather_signature = d.weather_signature;

 -- should have no rows

 -- check for unrealistic cloud values
SELECT *
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
WHERE rain_1h < 0 OR clouds_all < 0 OR clouds_all > 100;
-- no rows

SELECT city, COUNT(*) AS num_observations
FROM OPENWEATHER.SILVER.WEATHER_CLEAN
GROUP BY city
HAVING COUNT(*) < 5;

-- A1) At most one current row per key
SELECT city, observation_ts, COUNT_IF(is_current) AS curr_rows
FROM openweather.silver.weather_clean
GROUP BY 1,2
HAVING COUNT_IF(is_current) <> 1;

-- A2) Version sequence starts at 1 and has no gaps per (city, observation_ts)
WITH v AS (
  SELECT city, observation_ts,
         MIN(version_no) AS vmin, MAX(version_no) AS vmax,
         COUNT(DISTINCT version_no) AS vcnt
  FROM openweather.silver.weather_clean
  GROUP BY 1,2
)
SELECT *
FROM v
WHERE vmin <> 1;

-- B1) For current rows, valid_till_ts = next observation_ts (latest stays NULL)
WITH cur AS (
  SELECT city, observation_ts, valid_till_ts, is_current
  FROM openweather.silver.weather_clean
  WHERE is_current = TRUE
),
nexts AS (
  SELECT city, observation_ts,
         LEAD(observation_ts) OVER (PARTITION BY city ORDER BY observation_ts) AS next_ts
  FROM cur
)
SELECT c.city, c.observation_ts, c.valid_till_ts, n.next_ts
FROM cur c
JOIN nexts n USING (city, observation_ts)
WHERE (n.next_ts IS NULL AND c.valid_till_ts IS NOT NULL)
   OR (n.next_ts IS NOT NULL AND c.valid_till_ts IS DISTINCT FROM n.next_ts);

-- B2) No negative/zero window lengths (when an end exists)
SELECT *
FROM openweather.silver.weather_clean
WHERE is_current = TRUE
  AND valid_till_ts IS NOT NULL
  AND valid_till_ts <= observation_ts;

-- B3) SCD corrections: only the current version holds the window
SELECT city, observation_ts,
       COUNT_IF(is_current) AS curr_cnt,
       COUNT_IF(NOT is_current AND valid_till_ts IS NOT NULL) AS old_with_windows
FROM openweather.silver.weather_clean
GROUP BY 1,2
HAVING old_with_windows > 0;

-- C1) Multiple versions for same (city, ts) must have differing signatures
WITH g AS (
  SELECT city, observation_ts,
         COUNT(DISTINCT version_no) AS vcnt,
         COUNT(DISTINCT weather_signature) AS scnt
  FROM openweather.silver.weather_clean
  GROUP BY 1,2
)
SELECT *
FROM g
WHERE vcnt <> scnt;  -- same signature repeated across versions -> suspicious

-- D1) Required not nulls
SELECT COUNT(*) AS bad_required
FROM openweather.silver.weather_clean
WHERE city IS NULL OR observation_ts IS NULL OR weather_signature IS NULL
   OR version_no IS NULL OR scd_start_ts IS NULL;

WITH latest AS (
  SELECT city, MAX(observation_ts) AS max_ts
  FROM openweather.silver.weather_clean
  WHERE is_current = TRUE
  GROUP BY 1
)
SELECT t.*
FROM openweather.silver.weather_clean t
JOIN latest l USING (city)
WHERE t.is_current = TRUE
  AND t.observation_ts = l.max_ts
  AND t.valid_till_ts IS NOT NULL;  -- should be NULL

WITH x AS (
  SELECT CITY, OBSERVATION_TS, VALID_TILL_TS,
         LEAD(OBSERVATION_TS) OVER (PARTITION BY CITY ORDER BY OBSERVATION_TS) AS NEXT_TS
  FROM OPENWEATHER.GOLD.FACT_WEATHER
)
SELECT *
FROM x
WHERE (NEXT_TS IS NULL AND VALID_TILL_TS IS NOT NULL)   -- latest should be open-ended
   OR (NEXT_TS IS NOT NULL AND VALID_TILL_TS <> NEXT_TS) -- strict contiguity
   OR (VALID_TILL_TS IS NOT NULL AND VALID_TILL_TS <= OBSERVATION_TS); -- no negative/zero windows

-- Example: what was valid for Sydney at 2025-08-31 21:20:00?
SELECT *
FROM OPENWEATHER.GOLD.FACT_WEATHER
WHERE CITY = 'sydney'
  AND OBSERVATION_TS <= '2025-08-31 21:20:00'::TIMESTAMP_NTZ
  AND (VALID_TILL_TS IS NULL OR '2025-08-31 21:20:00'::TIMESTAMP_NTZ < VALID_TILL_TS)
ORDER BY OBSERVATION_TS DESC
LIMIT 1;

-- missing buckets today
WITH expected AS (
  SELECT DATEADD(hour, seq*3, DATE_TRUNC('day', CURRENT_TIMESTAMP())) AS bucket_start
  FROM TABLE(GENERATOR(ROWCOUNT=>8))
)
SELECT c.city,
       COUNT(e.bucket_start) AS expected_buckets,
       COUNT(d.bucket_start_utc) AS observed_buckets
FROM (SELECT DISTINCT city FROM gold.fact_weather) c
CROSS JOIN expected e
LEFT JOIN gold.dt_weather_3h_utc_dimmed d
  ON d.city=c.city AND d.bucket_start_utc=e.bucket_start
GROUP BY c.city;
