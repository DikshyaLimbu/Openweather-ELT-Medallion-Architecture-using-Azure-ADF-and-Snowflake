USE DATABASE OPENWEATHER;

CREATE OR REPLACE PROCEDURE OPENWEATHER.GOLD.SP_LOAD_GOLD_INCREMENTAL()
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
  v_city_upserts  NUMBER := 0;
  v_wtype_upserts NUMBER := 0;
  v_date_ins      NUMBER := 0;
  v_time_ins      NUMBER := 0;
  v_fact_upserts  NUMBER := 0;
BEGIN
  /* ================================================================
     1) DIM_CITY — SCD1 on (CITY, COUNTRY), pick latest by observation_ts
     ================================================================ */
  MERGE INTO OPENWEATHER.GOLD.DIM_CITY d
  USING (
    SELECT
      TRIM(s.city)    AS city,
      TRIM(s.country) AS country,
      s.lat,
      s.lon,
      HASH(TRIM(s.city), TRIM(s.country)) AS city_id_calc
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN s
    WHERE s.is_current = TRUE
      AND s.city IS NOT NULL
      AND TRIM(s.city) <> ''
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY TRIM(s.city), TRIM(s.country)
      ORDER BY s.observation_ts DESC, s.filename DESC
    ) = 1
  ) src
  ON  d.city = src.city AND NVL(d.country,'') = NVL(src.country,'')
  WHEN MATCHED THEN UPDATE SET
    d.lat             = src.lat,
    d.lon             = src.lon,
    d.is_active       = TRUE,
    d.last_updated_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN
    INSERT (city_id, city, country, lat, lon)
    VALUES (src.city_id_calc, src.city, src.country, src.lat, src.lon);

  v_city_upserts := SQLROWCOUNT;

  /* ================================================================
     2) DIM_WEATHER_TYPE — SCD1 on (WEATHER_ID, MAIN, DESC)
        (no ordering needed; just distinct current combos)
     ================================================================ */
  MERGE INTO OPENWEATHER.GOLD.DIM_WEATHER_TYPE w
  USING (
    SELECT
      s.weather_id,
      TRIM(s.weather_main) AS weather_main,
      TRIM(s.weather_desc) AS weather_desc,
      HASH(TO_VARCHAR(s.weather_id), TRIM(s.weather_main), TRIM(s.weather_desc)) AS weather_type_id_calc
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN s
    WHERE s.is_current = TRUE
      AND s.weather_main IS NOT NULL
      AND s.weather_desc IS NOT NULL
    GROUP BY s.weather_id, TRIM(s.weather_main), TRIM(s.weather_desc)
  ) src
  ON  w.weather_id   = src.weather_id
  AND w.weather_main = src.weather_main
  AND w.weather_desc = src.weather_desc
  WHEN MATCHED THEN UPDATE SET
    w.last_updated_at = CURRENT_TIMESTAMP(),
    w.is_active       = TRUE
  WHEN NOT MATCHED THEN
    INSERT (weather_type_id, weather_id, weather_main, weather_desc)
    VALUES (src.weather_type_id_calc, src.weather_id, src.weather_main, src.weather_desc);

  v_wtype_upserts := SQLROWCOUNT;

  /* ================================================================
     3) DIM_DATE — insert any missing days referenced by current Silver
     ================================================================ */
  INSERT INTO OPENWEATHER.GOLD.DIM_DATE (
    DATE_ID, DATE_DT, YEAR, MONTH_NO, DAY_OF_MONTH, DAY_OF_WEEK_ISO, IS_WEEKEND
  )
  WITH needed_days AS (
    SELECT DISTINCT CAST(s.observation_ts AS DATE) AS day_needed
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN s
    WHERE s.is_current = TRUE
  )
  SELECT
    TO_NUMBER(TO_CHAR(d.day_needed, 'YYYYMMDD')) AS date_id,
    d.day_needed                                 AS date_dt,
    YEAR(d.day_needed)                           AS year,
    MONTH(d.day_needed)                          AS month_no,
    DAY(d.day_needed)                            AS day_of_month,
    DAYOFWEEKISO(d.day_needed)                   AS day_of_week_iso,
    IFF(DAYOFWEEKISO(d.day_needed) IN (6,7), TRUE, FALSE) AS is_weekend
  FROM needed_days d
  LEFT JOIN OPENWEATHER.GOLD.DIM_DATE e
    ON e.DATE_DT = d.day_needed
  WHERE e.DATE_DT IS NULL;

  v_date_ins := SQLROWCOUNT;

  /* ================================================================
     4) DIM_TIME_HOUR — seed 24 hours (idempotent)
     ================================================================ */
  INSERT INTO OPENWEATHER.GOLD.DIM_TIME_HOUR
    (HOUR_ID, HOUR_LABEL, HOUR_BUCKET_3HR, BUCKET3_LABEL)
  SELECT
    h                                   AS HOUR_ID,
    LPAD(TO_VARCHAR(h),2,'0')||':00-'||
    LPAD(TO_VARCHAR(h),2,'0')||':59'    AS HOUR_LABEL,
    FLOOR(h/3)*3                        AS HOUR_BUCKET_3HR,
    LPAD(TO_VARCHAR(FLOOR(h/3)*3),2,'0')
      ||'-'||
    LPAD(TO_VARCHAR(FLOOR(h/3)*3+3),2,'0') AS BUCKET3_LABEL
  FROM (
    SELECT SEQ4() AS h FROM TABLE(GENERATOR(ROWCOUNT => 24))
  ) hours
  LEFT JOIN OPENWEATHER.GOLD.DIM_TIME_HOUR d
    ON d.HOUR_ID = hours.h
  WHERE d.HOUR_ID IS NULL;

  v_time_ins := SQLROWCOUNT;

  /* ================================================================
     5) FACT_WEATHER — upsert ALL current Silver rows (CITY + OBS_TS)
        includes validity window from Silver
     ================================================================ */
  MERGE INTO OPENWEATHER.GOLD.FACT_WEATHER f
  USING (
    SELECT
      TRIM(s.city)            AS city,
      s.observation_ts        AS observation_ts,
      s.valid_till_ts         AS valid_till_ts,
      s.weather_id,
      TRIM(s.weather_main)    AS weather_main,
      TRIM(s.weather_desc)    AS weather_desc,
      s.temp, s.feels_like, s.temp_min, s.temp_max,
      s.pressure, s.humidity, s.sea_level, s.grnd_level,
      s.visibility, s.wind_speed, s.wind_deg, s.wind_gust,
      s.rain_1h, s.clouds_all
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN s
    WHERE s.is_current = TRUE
      AND s.city IS NOT NULL
      AND s.observation_ts IS NOT NULL
  ) src
  ON  f.city = src.city
  AND f.observation_ts = src.observation_ts
  WHEN MATCHED THEN UPDATE SET
    f.valid_till_ts = src.valid_till_ts,
    f.weather_id    = src.weather_id,
    f.weather_main  = src.weather_main,
    f.weather_desc  = src.weather_desc,
    f.temp          = src.temp,
    f.feels_like    = src.feels_like,
    f.temp_min      = src.temp_min,
    f.temp_max      = src.temp_max,
    f.pressure      = src.pressure,
    f.humidity      = src.humidity,
    f.sea_level     = src.sea_level,
    f.grnd_level    = src.grnd_level,
    f.visibility    = src.visibility,
    f.wind_speed    = src.wind_speed,
    f.wind_deg      = src.wind_deg,
    f.wind_gust     = src.wind_gust,
    f.rain_1h       = src.rain_1h,
    f.clouds_all    = src.clouds_all
  WHEN NOT MATCHED THEN INSERT (
    city, observation_ts, valid_till_ts,
    weather_id, weather_main, weather_desc,
    temp, feels_like, temp_min, temp_max,
    pressure, humidity, sea_level, grnd_level,
    visibility, wind_speed, wind_deg, wind_gust,
    rain_1h, clouds_all
  )
  VALUES (
    src.city, src.observation_ts, src.valid_till_ts,
    src.weather_id, src.weather_main, src.weather_desc,
    src.temp, src.feels_like, src.temp_min, src.temp_max,
    src.pressure, src.humidity, src.sea_level, src.grnd_level,
    src.visibility, src.wind_speed, src.wind_deg, src.wind_gust,
    src.rain_1h, src.clouds_all
  );

  v_fact_upserts := SQLROWCOUNT;

  RETURN OBJECT_CONSTRUCT(
    'status','SUCCESS',
    'dim_city_upserts',  v_city_upserts,
    'dim_weather_type_upserts', v_wtype_upserts,
    'dim_date_inserts',  v_date_ins,
    'dim_time_inserts',  v_time_ins,
    'fact_upserts',      v_fact_upserts
  );
EXCEPTION
  WHEN OTHER THEN
    RETURN OBJECT_CONSTRUCT('status','FAILED','error',SQLERRM,'query_id',LAST_QUERY_ID());
END;
$$;
