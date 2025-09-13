CREATE OR REPLACE DYNAMIC TABLE OPENWEATHER.GOLD.DT_LATEST_WEATHER_PER_CITY
TARGET_LAG = 'DOWNSTREAM'
WAREHOUSE  = 'COMPUTE_WH'
AS
SELECT CITY, OBSERVATION_TS, VALID_TILL_TS,
       WEATHER_ID, WEATHER_MAIN, WEATHER_DESC,
       TEMP, FEELS_LIKE, TEMP_MIN, TEMP_MAX,
       PRESSURE, HUMIDITY, SEA_LEVEL, GRND_LEVEL,
       VISIBILITY, WIND_SPEED, WIND_DEG, WIND_GUST,
       RAIN_1H, CLOUDS_ALL
FROM (
  SELECT f.*,
         ROW_NUMBER() OVER (PARTITION BY CITY ORDER BY OBSERVATION_TS DESC) AS rn
  FROM OPENWEATHER.GOLD.FACT_WEATHER f
)
WHERE rn = 1;

-- 3 hr earliest weather event
CREATE OR REPLACE DYNAMIC TABLE OPENWEATHER.GOLD.DT_WEATHER_3H_UTC_DIMMED
TARGET_LAG = 'DOWNSTREAM'
WAREHOUSE  = 'COMPUTE_WH'
AS
WITH base AS (
  SELECT
    CITY,
    OBSERVATION_TS,
    VALID_TILL_TS,
    WEATHER_ID, WEATHER_MAIN, WEATHER_DESC,
    TEMP, FEELS_LIKE, TEMP_MIN, TEMP_MAX,
    PRESSURE, HUMIDITY, SEA_LEVEL, GRND_LEVEL,
    VISIBILITY, WIND_SPEED, WIND_DEG, WIND_GUST,
    RAIN_1H, CLOUDS_ALL,
    DATEADD(
      hour,
      - MOD(DATE_PART('hour', OBSERVATION_TS), 3),
      DATE_TRUNC('hour', OBSERVATION_TS)
    ) AS BUCKET_START_UTC
  FROM OPENWEATHER.GOLD.FACT_WEATHER
),
picked AS (
  SELECT
    CITY,
    BUCKET_START_UTC,
    MIN(OBSERVATION_TS) AS OBS_TS_EARLY   -- earliest obs in the bucket
  FROM base
  GROUP BY CITY, BUCKET_START_UTC
),
chosen AS (
  SELECT b.*
  FROM base b
  JOIN picked p
    ON p.CITY = b.CITY
   AND p.BUCKET_START_UTC = b.BUCKET_START_UTC
   AND p.OBS_TS_EARLY = b.OBSERVATION_TS
)
SELECT
  c.CITY,

  /* bucket window (UTC) */
  c.BUCKET_START_UTC,
  DATEADD(hour, 3, c.BUCKET_START_UTC)                  AS BUCKET_END_UTC,

  /* DIM_DATE (UTC calendar day of bucket start) */
  d.DATE_ID,
  CAST(c.BUCKET_START_UTC AS DATE)                      AS DATE_DT,

  /* DIM_TIME_HOUR (hour-of-day at bucket start) */
  th.HOUR_ID,                                           -- 0..23 (will be 0,3,6,...)
  th.HOUR_LABEL,
  th.HOUR_BUCKET_3HR,
  th.BUCKET3_LABEL,

  /* earliest observation’s values */
  c.OBSERVATION_TS, c.VALID_TILL_TS,
  c.WEATHER_ID, c.WEATHER_MAIN, c.WEATHER_DESC,
  c.TEMP, c.FEELS_LIKE, c.TEMP_MIN, c.TEMP_MAX,
  c.PRESSURE, c.HUMIDITY, c.SEA_LEVEL, c.GRND_LEVEL,
  c.VISIBILITY, c.WIND_SPEED, c.WIND_DEG, c.WIND_GUST,
  c.RAIN_1H, c.CLOUDS_ALL
FROM chosen c
LEFT JOIN OPENWEATHER.GOLD.DIM_DATE d
  ON d.DATE_DT = CAST(c.BUCKET_START_UTC AS DATE)
LEFT JOIN OPENWEATHER.GOLD.DIM_TIME_HOUR th
  ON th.HOUR_ID = DATE_PART('hour', c.BUCKET_START_UTC);

CREATE OR REPLACE DYNAMIC TABLE OPENWEATHER.GOLD.DT_WEATHER_3H_UTC_SEMANTIC
TARGET_LAG = 'DOWNSTREAM'
WAREHOUSE  = 'COMPUTE_WH'
AS
SELECT
  CITY, BUCKET_START_UTC, BUCKET_END_UTC,
  DATE_ID, DATE_DT, HOUR_ID, HOUR_LABEL, HOUR_BUCKET_3HR, BUCKET3_LABEL,
  OBSERVATION_TS,

  /* categories */
  CASE
    WHEN RAIN_1H >= 4 THEN 'heavy-rain'
    WHEN RAIN_1H >= 1 THEN 'rain'
    WHEN RAIN_1H >  0 THEN 'drizzle'
    WHEN CLOUDS_ALL <= 10 THEN 'clear'
    WHEN CLOUDS_ALL <= 40 THEN 'partly-cloudy'
    ELSE 'cloudy'
  END AS sky_state,

  CASE
    WHEN WIND_SPEED >= 50 THEN 'gale'
    WHEN WIND_SPEED >= 30 THEN 'windy'
    WHEN WIND_SPEED >= 15 THEN 'breezy'
    ELSE 'calm'
  END AS wind_state,

  /* keep raw fields for tooltips */
  WEATHER_MAIN, WEATHER_DESC,
  TEMP, FEELS_LIKE, TEMP_MIN, TEMP_MAX,
  PRESSURE, HUMIDITY, VISIBILITY, WIND_SPEED, WIND_DEG, WIND_GUST,
  RAIN_1H, CLOUDS_ALL
FROM OPENWEATHER.GOLD.DT_WEATHER_3H_UTC_DIMMED;

USE DATABASE OPENWEATHER;

-- % of day rainy/windy so far (UTC), based on 3h buckets up to current hour
CREATE OR REPLACE VIEW OPENWEATHER.GOLD.V_DAY_PCT_WEATHER_SO_FAR_UTC AS
WITH bounds AS (
  SELECT
    DATE_TRUNC('day', CURRENT_TIMESTAMP())  AS day_start_utc,
    DATE_TRUNC('hour', CURRENT_TIMESTAMP()) AS now_hour_utc
),
expected AS (  -- expected bucket starts today: 00,03,06,...,21; include current bucket
  SELECT DATEADD(hour, seq*3, b.day_start_utc) AS bucket_start_utc
  FROM bounds b,
       LATERAL (SELECT SEQ4() AS seq FROM TABLE(GENERATOR(ROWCOUNT => 8))) g
  WHERE DATEADD(hour, seq*3, b.day_start_utc) <= b.now_hour_utc
),
cities AS (
  SELECT DISTINCT CITY FROM OPENWEATHER.GOLD.FACT_WEATHER
),
grid AS (  -- every (city, expected bucket) pair up to the current hour
  SELECT c.CITY, e.bucket_start_utc
  FROM cities c
  CROSS JOIN expected e
),
obs AS (     -- your canonical 3h snapshots (earliest-in-bucket)
  SELECT CITY, BUCKET_START_UTC, RAIN_1H, WIND_SPEED
  FROM OPENWEATHER.GOLD.DT_WEATHER_3H_UTC_DIMMED
)
SELECT
  g.CITY,
  (SELECT day_start_utc FROM bounds)  AS DATE_START_UTC,
  (SELECT now_hour_utc  FROM bounds)  AS ASOF_HOUR_UTC,

  /* denominator = expected buckets elapsed so far today */
  COUNT(*)                                AS BUCKETS_ELAPSED,

  /* how many of those buckets we actually have data for */
  COUNT(o.BUCKET_START_UTC)               AS BUCKETS_OBSERVED,
  ROUND( COUNT(o.BUCKET_START_UTC) / NULLIFZERO(COUNT(*)) * 100, 1) AS COVERAGE_PCT,

  /* rainy/windy buckets among the observed ones */
  SUM(IFF(o.RAIN_1H    >= 1, 1, 0))       AS BUCKETS_RAINY,
  SUM(IFF(o.WIND_SPEED >= 30,1, 0))       AS BUCKETS_WINDY,

  /* % of the day so far (relative to elapsed expected buckets) */
  ROUND( SUM(IFF(o.RAIN_1H    >= 1, 1, 0)) / NULLIFZERO(COUNT(*)) * 100, 1) AS PCT_DAY_RAINY_SO_FAR,
  ROUND( SUM(IFF(o.WIND_SPEED >= 30,1, 0)) / NULLIFZERO(COUNT(*)) * 100, 1) AS PCT_DAY_WINDY_SO_FAR,

  /* convenience: estimated hours (3h per bucket) */
  3 * SUM(IFF(o.RAIN_1H    >= 1, 1, 0))   AS HOURS_RAINY_EST,
  3 * SUM(IFF(o.WIND_SPEED >= 30,1, 0))   AS HOURS_WINDY_EST
FROM grid g
LEFT JOIN obs o
  ON o.CITY = g.CITY
 AND o.BUCKET_START_UTC = g.bucket_start_utc
GROUP BY g.CITY
ORDER BY g.CITY;