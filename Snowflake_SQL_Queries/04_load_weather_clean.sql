USE DATABASE OPENWEATHER;

CREATE OR REPLACE PROCEDURE OPENWEATHER.SILVER.SP_APPLY_WEATHER_CLEAN(
  P_RUN_ID         STRING,
  P_PIPELINE_NAME  STRING
)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
  V_STARTED_AT    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP();
  V_ERRMSG        STRING        DEFAULT '';
  V_QID           STRING        DEFAULT '';
  V_PROC_NAME     STRING        DEFAULT 'silver.sp_apply_weather_clean';

  V_ROWS_SEEN     NUMBER        DEFAULT 0;   -- winners considered this run
  V_ROWS_INS      NUMBER        DEFAULT 0;   -- new observation_ts inserted (timeline)
  V_ROWS_FIXED    NUMBER        DEFAULT 0;   -- SCD corrections (same obs_ts, new signature)

  V_SILVER_ROWS   NUMBER        DEFAULT 0;
  V_HAS_STREAM    BOOLEAN       DEFAULT FALSE;

  V_STREAM_ROWS   NUMBER        DEFAULT NULL; -- pending rows in stream (incremental logging)
  V_DRAINED_ROWS  NUMBER        DEFAULT NULL; -- rows consumed when draining stream (bootstrap)
  V_NOTES         STRING        DEFAULT NULL; -- pipeline log notes
BEGIN
  BEGIN TRANSACTION;

  /* 1) Source selection */
  SELECT COUNT(*) INTO :V_SILVER_ROWS
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN;

  SELECT IFF(SYSTEM$STREAM_HAS_DATA('OPENWEATHER.BRONZE.WEATHER_RAW_STRM')='TRUE', TRUE, FALSE)
  INTO :V_HAS_STREAM;

  IF (V_SILVER_ROWS = 0) THEN
    /* Bootstrap: read full Bronze */
    CREATE OR REPLACE TEMP TABLE _src AS
    SELECT
      LOWER(COALESCE(r.raw_data:city::STRING, r.raw_data:name::STRING)) AS city,
      TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:dt)))        AS observation_ts,
      TRY_TO_NUMBER(TO_VARCHAR(COALESCE(r.raw_data:lat, r.raw_data:coord:lat)))::FLOAT AS lat,
      TRY_TO_NUMBER(TO_VARCHAR(COALESCE(r.raw_data:lon, r.raw_data:coord:lon)))::FLOAT AS lon,
      LOWER(r.raw_data:sys:country::STRING)                              AS country,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:weather[0]:id))                AS weather_id,
      LOWER(r.raw_data:weather[0]:main::STRING)                          AS weather_main,
      LOWER(r.raw_data:weather[0]:description::STRING)                   AS weather_desc,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp)) - 273.15, 1) AS temp,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:feels_like)) - 273.15, 1) AS feels_like,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp_min)) - 273.15, 1)    AS temp_min,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp_max)) - 273.15, 1)    AS temp_max,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:pressure))                AS pressure,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:humidity))                AS humidity,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:sea_level))               AS sea_level,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:grnd_level))              AS grnd_level,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:visibility))                   AS visibility,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:speed)) * 3.6, 1)   AS wind_speed,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:deg))                     AS wind_deg,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:gust)) * 3.6, 1)    AS wind_gust,
      COALESCE(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:rain:"1h")), 0)       AS rain_1h,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:clouds:all))                   AS clouds_all,
      OPENWEATHER.UTIL.WEATHER_SIGNATURE_V1(r.raw_data)                  AS weather_signature,
      r.filename,
      r.last_modified_ts
    FROM OPENWEATHER.BRONZE.WEATHER_RAW r
    WHERE LOWER(COALESCE(r.raw_data:city::STRING, r.raw_data:name::STRING)) IS NOT NULL
      AND TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:dt))) IS NOT NULL;

  ELSE
    /* Incremental: from stream, or early no-op */
    IF (NOT V_HAS_STREAM) THEN
      COMMIT;

      CREATE OR REPLACE TEMP TABLE _log0 AS
      SELECT :P_RUN_ID AS RUN_ID, :P_PIPELINE_NAME AS PIPELINE_NAME, :V_PROC_NAME AS PROC_NAME;

      MERGE INTO OPENWEATHER.UTIL.PIPELINE_LOG T
      USING _log0 S
        ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
      WHEN MATCHED THEN UPDATE SET
        T.STATUS        = 'SUCCESS',
        T.STARTED_AT    = :V_STARTED_AT,
        T.FINISHED_AT   = CURRENT_TIMESTAMP(),
        T.PIPELINE_NAME = S.PIPELINE_NAME,
        T.ROWS_SEEN     = 0,
        T.ROWS_INSERTED = 0,
        T.ROWS_UPDATED  = 0,
        T.NOTES         = 'stream_rows=0; no-op'
      WHEN NOT MATCHED THEN INSERT (
        RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS, STARTED_AT, FINISHED_AT,
        ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED, NOTES
      ) VALUES (
        S.RUN_ID, S.PIPELINE_NAME, S.PROC_NAME, 'SUCCESS', :V_STARTED_AT, CURRENT_TIMESTAMP(),
        0, 0, 0, 'stream_rows=0; no-op'
      );

      RETURN OBJECT_CONSTRUCT('rows_seen',0,'rows_fixed',0,'rows_inserted',0,'status','SUCCESS');
    END IF;

    /* Log pending stream rows BEFORE consuming */
    SELECT COUNT(*) INTO :V_STREAM_ROWS
    FROM OPENWEATHER.BRONZE.WEATHER_RAW_STRM;

    V_NOTES := 'stream_rows=' || TO_VARCHAR(V_STREAM_ROWS);

    CREATE OR REPLACE TEMP TABLE _src AS
    SELECT
      LOWER(COALESCE(r.raw_data:city::STRING, r.raw_data:name::STRING)) AS city,
      TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:dt)))        AS observation_ts,
      TRY_TO_NUMBER(TO_VARCHAR(COALESCE(r.raw_data:lat, r.raw_data:coord:lat)))::FLOAT AS lat,
      TRY_TO_NUMBER(TO_VARCHAR(COALESCE(r.raw_data:lon, r.raw_data:coord:lon)))::FLOAT AS lon,
      LOWER(r.raw_data:sys:country::STRING)                              AS country,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:weather[0]:id))                AS weather_id,
      LOWER(r.raw_data:weather[0]:main::STRING)                          AS weather_main,
      LOWER(r.raw_data:weather[0]:description::STRING)                   AS weather_desc,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp)) - 273.15, 1) AS temp,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:feels_like)) - 273.15, 1) AS feels_like,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp_min)) - 273.15, 1)    AS temp_min,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:temp_max)) - 273.15, 1)    AS temp_max,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:pressure))                AS pressure,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:humidity))                AS humidity,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:sea_level))               AS sea_level,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:main:grnd_level))              AS grnd_level,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:visibility))                   AS visibility,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:speed)) * 3.6, 1)   AS wind_speed,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:deg))                     AS wind_deg,
      ROUND(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:wind:gust)) * 3.6, 1)    AS wind_gust,
      COALESCE(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:rain:"1h")), 0)       AS rain_1h,
      TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:clouds:all))                   AS clouds_all,
      OPENWEATHER.UTIL.WEATHER_SIGNATURE_V1(r.raw_data)                  AS weather_signature,
      r.filename,
      r.last_modified_ts
    FROM OPENWEATHER.BRONZE.WEATHER_RAW_STRM r
    WHERE LOWER(COALESCE(r.raw_data:city::STRING, r.raw_data:name::STRING)) IS NOT NULL
      AND TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TO_VARCHAR(r.raw_data:dt))) IS NOT NULL;
  END IF;

  /* 2) Winners per (city, observation_ts) */
  CREATE OR REPLACE TEMP TABLE _winners AS
  SELECT *
  FROM (
    SELECT s.*,
           ROW_NUMBER() OVER (
             PARTITION BY city, observation_ts
             ORDER BY last_modified_ts DESC, filename DESC
           ) AS rn
    FROM _src s
  )
  WHERE rn = 1;

  SELECT COUNT(*) INTO :V_ROWS_SEEN FROM _winners;

  IF (V_ROWS_SEEN = 0) THEN
    /* If bootstrap, really drain the stream (CTAS) so next run sees only new changes */
    IF (V_SILVER_ROWS = 0) THEN
      CREATE OR REPLACE TEMP TABLE _drain_stream AS
      SELECT * FROM OPENWEATHER.BRONZE.WEATHER_RAW_STRM;
      SELECT COUNT(*) INTO :V_DRAINED_ROWS FROM _drain_stream;
      V_NOTES := 'bootstrap; stream_drained=' || TO_VARCHAR(V_DRAINED_ROWS);
    ELSE
      IF (V_NOTES IS NULL) THEN
        V_NOTES := 'stream_rows=0; no winners';
      END IF;
    END IF;

    COMMIT;

    CREATE OR REPLACE TEMP TABLE _log1 AS
    SELECT :P_RUN_ID AS RUN_ID, :P_PIPELINE_NAME AS PIPELINE_NAME, :V_PROC_NAME AS PROC_NAME;

    MERGE INTO OPENWEATHER.UTIL.PIPELINE_LOG T
    USING _log1 S
      ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
    WHEN MATCHED THEN UPDATE SET
      T.STATUS        = 'SUCCESS',
      T.STARTED_AT    = :V_STARTED_AT,
      T.FINISHED_AT   = CURRENT_TIMESTAMP(),
      T.PIPELINE_NAME = S.PIPELINE_NAME,
      T.ROWS_SEEN     = 0,
      T.ROWS_INSERTED = 0,
      T.ROWS_UPDATED  = 0,
      T.NOTES         = :V_NOTES
    WHEN NOT MATCHED THEN INSERT (
      RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS, STARTED_AT, FINISHED_AT,
      ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED, NOTES
    ) VALUES (
      S.RUN_ID, S.PIPELINE_NAME, S.PROC_NAME, 'SUCCESS', :V_STARTED_AT, CURRENT_TIMESTAMP(),
      0, 0, 0, :V_NOTES
    );

    RETURN OBJECT_CONSTRUCT('rows_seen',0,'rows_fixed',0,'rows_inserted',0,'status','SUCCESS','notes',V_NOTES);
  END IF;

  /* 3) SCD corrections (same obs_ts, different signature) */
  CREATE OR REPLACE TEMP TABLE _fix AS
  WITH maxver AS (
    SELECT city, observation_ts, MAX(version_no) AS max_ver
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN
    GROUP BY city, observation_ts
  )
  SELECT w.*,
         COALESCE(m.max_ver, 0) + 1 AS next_version_no
  FROM _winners w
  JOIN OPENWEATHER.SILVER.WEATHER_CLEAN c
    ON c.city = w.city
   AND c.observation_ts = w.observation_ts
   AND c.is_current = TRUE
  LEFT JOIN maxver m
    ON m.city = w.city AND m.observation_ts = w.observation_ts
  WHERE c.weather_signature IS DISTINCT FROM w.weather_signature;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN t
     SET is_current = FALSE,
         scd_end_ts = CURRENT_TIMESTAMP()
  FROM _fix f
  WHERE t.city = f.city
    AND t.observation_ts = f.observation_ts
    AND t.is_current = TRUE;

  MERGE INTO OPENWEATHER.SILVER.WEATHER_CLEAN T
  USING _fix S
    ON T.city = S.city AND T.observation_ts = S.observation_ts AND T.version_no = S.next_version_no
  WHEN NOT MATCHED THEN INSERT (
    city, observation_ts, valid_till_ts,
    lat, lon, country,
    weather_id, weather_main, weather_desc,
    temp, feels_like, temp_min, temp_max,
    pressure, humidity, sea_level, grnd_level,
    visibility, wind_speed, wind_deg, wind_gust,
    rain_1h, clouds_all,
    weather_signature,
    scd_start_ts, scd_end_ts, is_current, version_no,
    filename
  ) VALUES (
    S.city, S.observation_ts, NULL,
    S.lat, S.lon, S.country,
    S.weather_id, S.weather_main, S.weather_desc,
    S.temp, S.feels_like, S.temp_min, S.temp_max,
    S.pressure, S.humidity, S.sea_level, S.grnd_level,
    S.visibility, S.wind_speed, S.wind_deg, S.wind_gust,
    S.rain_1h, S.clouds_all,
    S.weather_signature,
    S.observation_ts, NULL, TRUE, S.next_version_no,
    S.filename
  );

  SELECT COUNT(*) INTO :V_ROWS_FIXED FROM _fix;

  CREATE OR REPLACE TEMP TABLE _fix_pairs AS
  SELECT f.city, f.observation_ts, f.next_version_no AS new_version_no,
         (f.next_version_no - 1)                   AS old_version_no
  FROM _fix f;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN newv
  SET    newv.valid_till_ts = oldv.valid_till_ts
  FROM   _fix_pairs p
  JOIN   OPENWEATHER.SILVER.WEATHER_CLEAN oldv
    ON   oldv.city = p.city
   AND   oldv.observation_ts = p.observation_ts
   AND   oldv.version_no = p.old_version_no
  JOIN   OPENWEATHER.SILVER.WEATHER_CLEAN newv2
    ON   newv2.city = p.city
   AND   newv2.observation_ts = p.observation_ts
   AND   newv2.version_no = p.new_version_no
  WHERE  newv.city = newv2.city
    AND  newv.observation_ts = newv2.observation_ts
    AND  newv.version_no = newv2.version_no;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN oldv
  SET    oldv.valid_till_ts = NULL
  FROM   _fix_pairs p
  WHERE  oldv.city = p.city
    AND  oldv.observation_ts = p.observation_ts
    AND  oldv.version_no = p.old_version_no;

  /* 4) Seed after corrections */
  CREATE OR REPLACE TEMP TABLE _seed AS
  WITH last_obs AS (
    SELECT city, MAX(observation_ts) AS max_obs_ts
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN
    WHERE is_current = TRUE
    GROUP BY city
  )
  SELECT t.city,
         t.observation_ts,
         t.lat, t.lon, t.country,
         t.weather_id, t.weather_main, t.weather_desc,
         t.temp, t.feels_like, t.temp_min, t.temp_max,
         t.pressure, t.humidity, t.sea_level, t.grnd_level,
         t.visibility, t.wind_speed, t.wind_deg, t.wind_gust,
         t.rain_1h, t.clouds_all,
         t.weather_signature,
         t.filename,
         TRUE AS is_seed
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN t
  JOIN last_obs l
    ON l.city = t.city AND l.max_obs_ts = t.observation_ts
  WHERE t.is_current = TRUE;

  /* 5) New timeline candidates (forward + backfill with signature-change rule) */
  CREATE OR REPLACE TEMP TABLE _winners_new AS
  WITH last_curr AS (
    SELECT city, MAX(observation_ts) AS latest_ts
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN
    WHERE is_current = TRUE
    GROUP BY city
  ),
  cands AS (
    SELECT w.*
    FROM _winners w
    LEFT JOIN _fix f
      ON f.city = w.city AND f.observation_ts = w.observation_ts
    WHERE f.city IS NULL
  ),
  existing AS (
    SELECT city, observation_ts, weather_signature
    FROM OPENWEATHER.SILVER.WEATHER_CLEAN
    WHERE is_current = TRUE
  ),
  next_sig AS (
    SELECT
      c.city, c.observation_ts,
      e.weather_signature AS next_sig,
      e.observation_ts    AS next_ts,
      ROW_NUMBER() OVER (PARTITION BY c.city, c.observation_ts ORDER BY e.observation_ts ASC) AS rn
    FROM cands c
    LEFT JOIN existing e
      ON e.city = c.city
     AND e.observation_ts >= c.observation_ts
  )
  SELECT c.*
  FROM cands c
  LEFT JOIN last_curr lc
    ON lc.city = c.city
  LEFT JOIN next_sig ns
    ON ns.city = c.city
   AND ns.observation_ts = c.observation_ts
   AND ns.rn = 1
  WHERE
        lc.latest_ts IS NULL
     OR c.observation_ts > lc.latest_ts
     OR (c.observation_ts <= lc.latest_ts
         AND ns.next_sig IS NOT NULL
         AND c.weather_signature <> ns.next_sig);

  /* Build mini-timeline and compute LAG prev */
  CREATE OR REPLACE TEMP TABLE _timeline AS
  SELECT * FROM (
    SELECT city, observation_ts,
           lat, lon, country,
           weather_id, weather_main, weather_desc,
           temp, feels_like, temp_min, temp_max,
           pressure, humidity, sea_level, grnd_level,
           visibility, wind_speed, wind_deg, wind_gust,
           rain_1h, clouds_all,
           weather_signature,
           filename,
           TRUE AS is_seed
    FROM _seed
    UNION ALL
    SELECT city, observation_ts,
           lat, lon, country,
           weather_id, weather_main, weather_desc,
           temp, feels_like, temp_min, temp_max,
           pressure, humidity, sea_level, grnd_level,
           visibility, wind_speed, wind_deg, wind_gust,
           rain_1h, clouds_all,
           weather_signature,
           filename,
           FALSE AS is_seed
    FROM _winners_new
  );

  CREATE OR REPLACE TEMP TABLE _ordered AS
  SELECT *,
         LAG(weather_signature) OVER (PARTITION BY city ORDER BY observation_ts) AS prev_sig,
         LAG(observation_ts)   OVER (PARTITION BY city ORDER BY observation_ts) AS prev_obs_ts
  FROM _timeline;

  CREATE OR REPLACE TEMP TABLE _to_insert AS
  SELECT o.*, 1 AS version_no
  FROM _ordered o
  WHERE o.is_seed = FALSE
    AND (o.prev_obs_ts IS NULL OR o.prev_obs_ts <> o.observation_ts)
    AND o.prev_sig IS DISTINCT FROM o.weather_signature;

  /* 6) Tighten backward: close nearest earlier to new ts */
  CREATE OR REPLACE TEMP TABLE _prev_for_new AS
  SELECT
    s.city,
    s.observation_ts AS next_ts,
    e.observation_ts AS prev_ts,
    e.weather_signature AS prev_sig,
    s.weather_signature AS new_sig,
    ROW_NUMBER() OVER (
      PARTITION BY s.city, s.observation_ts
      ORDER BY e.observation_ts DESC
    ) AS rn
  FROM _to_insert s
  JOIN OPENWEATHER.SILVER.WEATHER_CLEAN e
    ON e.city = s.city
   AND e.is_current = TRUE
   AND e.observation_ts < s.observation_ts;

  DELETE FROM _prev_for_new WHERE rn > 1;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN t
  SET    t.valid_till_ts = p.next_ts
  FROM   _prev_for_new p
  WHERE  t.city = p.city
    AND  t.observation_ts = p.prev_ts
    AND  t.is_current = TRUE
    AND  p.prev_sig IS DISTINCT FROM p.new_sig
    AND  (t.valid_till_ts IS NULL OR t.valid_till_ts > p.next_ts);

  /* 7) Insert new timeline rows */
  MERGE INTO OPENWEATHER.SILVER.WEATHER_CLEAN T
  USING _to_insert S
    ON T.city = S.city AND T.observation_ts = S.observation_ts AND T.version_no = S.version_no
  WHEN NOT MATCHED THEN INSERT (
    city, observation_ts, valid_till_ts,
    lat, lon, country,
    weather_id, weather_main, weather_desc,
    temp, feels_like, temp_min, temp_max,
    pressure, humidity, sea_level, grnd_level,
    visibility, wind_speed, wind_deg, wind_gust,
    rain_1h, clouds_all,
    weather_signature,
    scd_start_ts, scd_end_ts, is_current, version_no,
    filename
  ) VALUES (
    S.city, S.observation_ts, NULL,
    S.lat, S.lon, S.country,
    S.weather_id, S.weather_main, S.weather_desc,
    S.temp, S.feels_like, S.temp_min, S.temp_max,
    S.pressure, S.humidity, S.sea_level, S.grnd_level,
    S.visibility, S.wind_speed, S.wind_deg, S.wind_gust,
    S.rain_1h, S.clouds_all,
    S.weather_signature,
    S.observation_ts, NULL, TRUE, S.version_no,
    S.filename
  );

  SELECT COUNT(*) INTO :V_ROWS_INS FROM _to_insert;

  /* 8) Tighten forward: set new row’s end to nearest later start */
  CREATE OR REPLACE TEMP TABLE _next_for_new AS
  SELECT
    s.city,
    s.observation_ts    AS this_ts,
    s.weather_signature AS this_sig,
    e.observation_ts    AS next_ts,
    e.weather_signature AS next_sig,
    ROW_NUMBER() OVER (
      PARTITION BY s.city, s.observation_ts
      ORDER BY e.observation_ts ASC
    ) AS rn
  FROM _to_insert s
  JOIN OPENWEATHER.SILVER.WEATHER_CLEAN e
    ON e.city = s.city
   AND e.is_current = TRUE
   AND e.observation_ts > s.observation_ts;

  DELETE FROM _next_for_new WHERE rn > 1;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN t
  SET    t.valid_till_ts = n.next_ts
  FROM   _next_for_new n
  WHERE  t.city = n.city
    AND  t.observation_ts = n.this_ts
    AND  t.version_no = 1
    AND  n.this_sig IS DISTINCT FROM n.next_sig
    AND  (t.valid_till_ts IS NULL OR t.valid_till_ts > n.next_ts);

  /* 9) Final reconciliation: LEAD(next obs_ts) for all current rows */
  CREATE OR REPLACE TEMP TABLE _lead_next AS
  SELECT
    city,
    observation_ts,
    LEAD(observation_ts) OVER (PARTITION BY city ORDER BY observation_ts) AS next_ts
  FROM OPENWEATHER.SILVER.WEATHER_CLEAN
  WHERE is_current = TRUE;

  UPDATE OPENWEATHER.SILVER.WEATHER_CLEAN t
  SET    t.valid_till_ts = l.next_ts
  FROM   _lead_next l
  WHERE  t.city = l.city
    AND  t.observation_ts = l.observation_ts
    AND  t.is_current = TRUE
    AND  (t.valid_till_ts IS DISTINCT FROM l.next_ts);

  /* Bootstrap only: REAL drain via CTAS before commit */
  IF (V_SILVER_ROWS = 0) THEN
    CREATE OR REPLACE TEMP TABLE _drain_stream AS
    SELECT * FROM OPENWEATHER.BRONZE.WEATHER_RAW_STRM;
    SELECT COUNT(*) INTO :V_DRAINED_ROWS FROM _drain_stream;
    V_NOTES := 'bootstrap; stream_drained=' || TO_VARCHAR(V_DRAINED_ROWS);
  END IF;

  COMMIT;

  /* 10) Pipeline log */
  IF (V_NOTES IS NULL) THEN
    V_NOTES := 'ok';
  END IF;

  CREATE OR REPLACE TEMP TABLE _log2 AS
  SELECT :P_RUN_ID AS RUN_ID, :P_PIPELINE_NAME AS PIPELINE_NAME, :V_PROC_NAME AS PROC_NAME;

  MERGE INTO OPENWEATHER.UTIL.PIPELINE_LOG T
  USING _log2 S
    ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
  WHEN MATCHED THEN UPDATE SET
    T.STATUS        = 'SUCCESS',
    T.STARTED_AT    = :V_STARTED_AT,
    T.FINISHED_AT   = CURRENT_TIMESTAMP(),
    T.PIPELINE_NAME = S.PIPELINE_NAME,
    T.ROWS_SEEN     = :V_ROWS_SEEN,
    T.ROWS_INSERTED = :V_ROWS_INS,
    T.ROWS_UPDATED  = :V_ROWS_FIXED,
    T.NOTES         = :V_NOTES
  WHEN NOT MATCHED THEN INSERT (
    RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS, STARTED_AT, FINISHED_AT,
    ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED, NOTES
  ) VALUES (
    S.RUN_ID, S.PIPELINE_NAME, S.PROC_NAME, 'SUCCESS', :V_STARTED_AT, CURRENT_TIMESTAMP(),
    :V_ROWS_SEEN, :V_ROWS_INS, :V_ROWS_FIXED, :V_NOTES
  );

  RETURN OBJECT_CONSTRUCT(
    'rows_seen',     V_ROWS_SEEN,
    'rows_fixed',    V_ROWS_FIXED,
    'rows_inserted', V_ROWS_INS,
    'status',        'SUCCESS',
    'notes',         V_NOTES
  );

EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    V_ERRMSG := SQLERRM;
    V_QID    := LAST_QUERY_ID();

    IF (V_NOTES IS NULL) THEN
      V_NOTES := 'error_before_log';
    END IF;

    CREATE OR REPLACE TEMP TABLE _log3 AS
    SELECT :P_RUN_ID AS RUN_ID, :P_PIPELINE_NAME AS PIPELINE_NAME, :V_PROC_NAME AS PROC_NAME;

    MERGE INTO OPENWEATHER.UTIL.PIPELINE_LOG T
    USING _log3 S
      ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
    WHEN MATCHED THEN UPDATE SET
      T.STATUS        = 'FAILED',
      T.STARTED_AT    = :V_STARTED_AT,
      T.FINISHED_AT   = CURRENT_TIMESTAMP(),
      T.PIPELINE_NAME = S.PIPELINE_NAME,
      T.ROWS_SEEN     = :V_ROWS_SEEN,
      T.ROWS_INSERTED = :V_ROWS_INS,
      T.ROWS_UPDATED  = :V_ROWS_FIXED,
      T.ERROR_MESSAGE = :V_ERRMSG,
      T.QUERY_ID      = :V_QID,
      T.NOTES         = :V_NOTES
    WHEN NOT MATCHED THEN INSERT (
      RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS, STARTED_AT, FINISHED_AT,
      ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED, ERROR_MESSAGE, QUERY_ID, NOTES
    ) VALUES (
      S.RUN_ID, S.PIPELINE_NAME, S.PROC_NAME, 'FAILED', :V_STARTED_AT, CURRENT_TIMESTAMP(),
      :V_ROWS_SEEN, :V_ROWS_INS, :V_ROWS_FIXED, :V_ERRMSG, :V_QID, :V_NOTES
    );

    RETURN OBJECT_CONSTRUCT(
      'rows_seen',     V_ROWS_SEEN,
      'rows_fixed',    V_ROWS_FIXED,
      'rows_inserted', V_ROWS_INS,
      'status',        'FAILED',
      'error',         V_ERRMSG,
      'query_id',      V_QID,
      'notes',         V_NOTES
    );
END;
$$;
