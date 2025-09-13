USE DATABASE OPENWEATHER;

CREATE OR REPLACE PROCEDURE BRONZE.SP_INGEST_WEATHER_RAW(
  P_RUN_ID        STRING,
  P_PIPELINE_NAME STRING
)
RETURNS VARIANT
LANGUAGE SQL
AS
$$
DECLARE
  V_STARTED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP();
  V_ROWS_SEEN  NUMBER        DEFAULT 0;
  V_ROWS_INS   NUMBER        DEFAULT 0;  -- brand-new filenames
  V_ROWS_UPD   NUMBER        DEFAULT 0;  -- same filename, newer/different last_modified_ts
  V_ERRMSG     STRING        DEFAULT '';
  V_QID        STRING        DEFAULT '';
BEGIN
  ------------------------------------------------------------------
  -- 1) Read external rows
  ------------------------------------------------------------------
  CREATE OR REPLACE TEMP TABLE _EXT_ROWS AS
  SELECT filename, last_modified_ts, raw_data
  FROM BRONZE.WEATHER_RAW_EXT;

  SELECT COUNT(*) INTO :V_ROWS_SEEN FROM _EXT_ROWS;

  ------------------------------------------------------------------
  -- 2) De-dupe within external batch (one winner per key)
  ------------------------------------------------------------------
  CREATE OR REPLACE TEMP TABLE _EXT_WINNERS AS
  SELECT filename, last_modified_ts, raw_data
  FROM (
    SELECT e.*,
           ROW_NUMBER() OVER (
             PARTITION BY filename, last_modified_ts
             ORDER BY filename
           ) AS rn
    FROM _EXT_ROWS e
  )
  WHERE rn = 1;

  ------------------------------------------------------------------
  -- 3) Classify rows: SKIP / UPDATE / INSERT
  --    SKIP    -> (filename, last_modified_ts) already exists in target
  --    UPDATE  -> filename exists but last_modified_ts is different
  --    INSERT  -> completely new filename
  ------------------------------------------------------------------
  CREATE OR REPLACE TEMP TABLE _CLASSIFIED AS
  SELECT
    s.filename,
    s.last_modified_ts,
    s.raw_data,
    CASE
      WHEN EXISTS (
        SELECT 1
        FROM BRONZE.WEATHER_RAW t
        WHERE t.filename = s.filename
          AND t.last_modified_ts = s.last_modified_ts
      ) THEN 'SKIP'
      WHEN EXISTS (
        SELECT 1
        FROM BRONZE.WEATHER_RAW t
        WHERE t.filename = s.filename
          AND t.last_modified_ts <> s.last_modified_ts
      ) THEN 'UPDATE'
      ELSE 'INSERT'
    END AS action
  FROM _EXT_WINNERS s;

  -- Tally planned actions (before writing)
  SELECT
    SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END),
    SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END)
  INTO :V_ROWS_INS, :V_ROWS_UPD
  FROM _CLASSIFIED;

  ------------------------------------------------------------------
  -- 4) MERGE (insert-only) — write both INSERT and UPDATE actions
  --    We still insert for UPDATE to keep version history; the
  --    classification only affects our logging counts.
  ------------------------------------------------------------------
  MERGE INTO BRONZE.WEATHER_RAW t
  USING (
    SELECT filename, last_modified_ts, raw_data
    FROM _CLASSIFIED
    WHERE action IN ('INSERT','UPDATE')
  ) s
    ON  t.filename         = s.filename
    AND t.last_modified_ts = s.last_modified_ts
  WHEN NOT MATCHED THEN
    INSERT (filename, last_modified_ts, raw_data, etl_run_id)
    VALUES (s.filename, s.last_modified_ts, s.raw_data, :P_RUN_ID);

  ------------------------------------------------------------------
  -- 5) Log SUCCESS (now with rows_updated)
  ------------------------------------------------------------------
  MERGE INTO UTIL.PIPELINE_LOG T
  USING (
    SELECT :P_RUN_ID AS RUN_ID,
           :P_PIPELINE_NAME AS PIPELINE_NAME,
           'bronze.sp_ingest_weather_raw' AS PROC_NAME
  ) S
    ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
  WHEN MATCHED THEN UPDATE SET
    T.STATUS        = 'SUCCESS',
    T.STARTED_AT    = :V_STARTED_AT,
    T.FINISHED_AT   = CURRENT_TIMESTAMP(),
    T.PIPELINE_NAME = S.PIPELINE_NAME,
    T.ROWS_SEEN     = :V_ROWS_SEEN,
    T.ROWS_INSERTED = :V_ROWS_INS,
    T.ROWS_UPDATED  = :V_ROWS_UPD
  WHEN NOT MATCHED THEN INSERT (
    RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS,
    STARTED_AT, FINISHED_AT, ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED
  ) VALUES (
    S.RUN_ID, S.PIPELINE_NAME, S.PROC_NAME, 'SUCCESS',
    :V_STARTED_AT, CURRENT_TIMESTAMP(), :V_ROWS_SEEN, :V_ROWS_INS, :V_ROWS_UPD
  );

  RETURN OBJECT_CONSTRUCT(
    'status','SUCCESS',
    'run_id',:P_RUN_ID,
    'pipeline_name',:P_PIPELINE_NAME,
    'rows_seen',:V_ROWS_SEEN,
    'rows_inserted',:V_ROWS_INS,
    'rows_updated',:V_ROWS_UPD
  );

EXCEPTION
  WHEN OTHER THEN
    V_ERRMSG := SQLERRM;
    V_QID    := LAST_QUERY_ID();

    MERGE INTO UTIL.PIPELINE_LOG T
    USING (
      SELECT :P_RUN_ID AS RUN_ID,
             :P_PIPELINE_NAME AS PIPELINE_NAME,
             'bronze.sp_ingest_weather_raw' AS PROC_NAME
    ) S
      ON T.RUN_ID = S.RUN_ID AND T.PROC_NAME = S.PROC_NAME
    WHEN MATCHED THEN UPDATE SET
      T.STATUS        = 'FAILED',
      T.STARTED_AT    = :V_STARTED_AT,
      T.FINISHED_AT   = CURRENT_TIMESTAMP(),
      T.PIPELINE_NAME = S.PIPELINE_NAME,
      T.ROWS_SEEN     = :V_ROWS_SEEN,
      T.ROWS_INSERTED = :V_ROWS_INS,
      T.ROWS_UPDATED  = :V_ROWS_UPD,
      T.ERROR_MESSAGE = :V_ERRMSG,
      T.QUERY_ID      = :V_QID
    WHEN NOT MATCHED THEN INSERT (
      RUN_ID, PIPELINE_NAME, PROC_NAME, STATUS,
      STARTED_AT, FINISHED_AT, ROWS_SEEN, ROWS_INSERTED, ROWS_UPDATED, ERROR_MESSAGE, QUERY_ID
    ) VALUES (
      :P_RUN_ID, :P_PIPELINE_NAME, 'bronze.sp_ingest_weather_raw', 'FAILED',
      :V_STARTED_AT, CURRENT_TIMESTAMP(), :V_ROWS_SEEN, :V_ROWS_INS, :V_ROWS_UPD, :V_ERRMSG, :V_QID
    );

    RETURN OBJECT_CONSTRUCT(
      'status','FAILED',
      'run_id',:P_RUN_ID,
      'pipeline_name',:P_PIPELINE_NAME,
      'rows_seen',:V_ROWS_SEEN,
      'rows_inserted',:V_ROWS_INS,
      'rows_updated',:V_ROWS_UPD,
      'error',:V_ERRMSG,
      'query_id',:V_QID
    );
END;
$$;
