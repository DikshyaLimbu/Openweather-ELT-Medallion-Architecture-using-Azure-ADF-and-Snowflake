CREATE DATABASE IF NOT EXISTS openweather;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS util;
USE DATABASE openweather;

-- Create a json file format stripping outer array
CREATE OR REPLACE FILE FORMAT json_file_format
  TYPE = 'JSON'
  STRIP_OUTER_ARRAY = TRUE;

-- Stage to track metadata of raw data
CREATE OR REPLACE STAGE openweather_stage
URL = ''
CREDENTIALS = (AZURE_SAS_TOKEN = '')
FILE_FORMAT = json_file_format;
  
LIST @openweather_stage;

-- Create external table to query raw json files directly without copying
CREATE OR REPLACE EXTERNAL TABLE bronze.weather_raw_ext (
  raw_data       VARIANT   AS (VALUE),
  filename    STRING    AS METADATA$FILENAME,
  last_modified_ts TIMESTAMP_NTZ AS METADATA$FILE_LAST_MODIFIED
)
WITH LOCATION = @openweather_stage
FILE_FORMAT = json_file_format;

-- Internal Bronze table (simple, one row per file version)
CREATE OR REPLACE TABLE bronze.weather_raw (
  filename         STRING         NOT NULL,
  last_modified_ts TIMESTAMP_NTZ  NOT NULL,
  raw_data         VARIANT        NOT NULL,
  load_ts          TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
  etl_run_id       STRING,
  CONSTRAINT pk_bronze_weather_raw PRIMARY KEY (filename, last_modified_ts)
);

CREATE OR REPLACE STREAM BRONZE.WEATHER_RAW_STRM
ON TABLE BRONZE.WEATHER_RAW
APPEND_ONLY = TRUE;   -- matches your consumption pattern

-- pipeline log table
CREATE OR REPLACE TABLE util.pipeline_log (
  run_id         STRING           NOT NULL,   -- ADF: @pipeline().RunId
  pipeline_name  STRING           NOT NULL,   -- ADF: @pipeline().Pipeline
  proc_name      STRING           NOT NULL,   -- keep this; it’s handy
  started_at     TIMESTAMP_NTZ    NOT NULL,
  finished_at    TIMESTAMP_NTZ,
  status         STRING           NOT NULL,   -- SUCCESS | FAILED
  rows_seen      NUMBER,
  rows_inserted  NUMBER,
  rows_updated   NUMBER,
  error_code     STRING,
  error_message  STRING,
  notes          STRING,
  query_id       STRING,
  created_at     TIMESTAMP_NTZ    DEFAULT CURRENT_TIMESTAMP()
);

-- Create bronze and silver logs views
CREATE OR REPLACE VIEW UTIL.BRONZE_LOG AS
SELECT *
FROM UTIL.PIPELINE_LOG
WHERE PROC_NAME ILIKE 'bronze.%';

CREATE OR REPLACE VIEW UTIL.SILVER_LOG AS
SELECT *
FROM UTIL.PIPELINE_LOG
WHERE PROC_NAME ILIKE 'silver.%';         -- e.g. 'silver.sp_apply_weather_clean'

-- Create a Silver table with SCD Implementation

create or replace table silver.weather_clean (
  city                 string        not null,
  observation_ts       timestamp_ntz not null,
  valid_till_ts        timestamp_ntz,
  lat                  float,
  lon                  float,
  country              string,

  weather_id           number,
  weather_main         string,
  weather_desc         string,
  temp                 number(7,1),
  feels_like           number(7,1),
  temp_min             number(7,1),
  temp_max             number(7,1),
  pressure             number(8,2),
  humidity             number(5,2),
  sea_level            number(8,2),
  grnd_level           number(8,2),
  visibility           number(12,2),
  wind_speed           number(8,1),
  wind_deg             number(6,2),
  wind_gust            number(8,1),
  rain_1h              number(8,2),
  clouds_all           number(5,2),

  weather_signature    string        not null,

  scd_start_ts         timestamp_ntz not null,
  scd_end_ts           timestamp_ntz,
  is_current           boolean       default true,
  version_no           number        default 1,
  filename       string,
  constraint uq_city_obs_current UNIQUE (city, observation_ts, is_current)
);

CREATE OR REPLACE TABLE OPENWEATHER.GOLD.DIM_CITY (
  CITY_ID          NUMBER(38,0) NOT NULL, -- deterministic hash
  CITY             STRING NOT NULL,
  COUNTRY          STRING,
  LAT              DOUBLE,
  LON              DOUBLE,
  IS_ACTIVE        BOOLEAN DEFAULT TRUE,
  FIRST_SEEN_AT    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  LAST_UPDATED_AT  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  CONSTRAINT PK_DIM_CITY PRIMARY KEY (CITY_ID),                     -- informational in Snowflake
  CONSTRAINT UQ_CITY_COUNTRY UNIQUE (CITY, COUNTRY)                 -- still useful for hygiene
);

CREATE OR REPLACE TABLE OPENWEATHER.GOLD.DIM_WEATHER_TYPE (
  WEATHER_TYPE_ID    NUMBER(38,0) NOT NULL,   -- HASH(id, main, desc) you compute
  WEATHER_ID         NUMBER,
  WEATHER_MAIN       STRING,
  WEATHER_DESC       STRING,

  FIRST_SEEN_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  LAST_UPDATED_AT    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
  IS_ACTIVE          BOOLEAN DEFAULT TRUE,

  CONSTRAINT PK_DIM_WEATHER_TYPE PRIMARY KEY (WEATHER_TYPE_ID),
  CONSTRAINT UQ_WEATHER_TYPE UNIQUE (WEATHER_ID, WEATHER_MAIN, WEATHER_DESC)
);


CREATE OR REPLACE TABLE OPENWEATHER.GOLD.DIM_DATE (
  DATE_ID         NUMBER(8,0)   NOT NULL,      -- yyyymmdd
  DATE_DT         DATE          NOT NULL,      -- 2025-08-18
  YEAR            NUMBER(4,0),
  MONTH_NO        NUMBER(2,0),
  DAY_OF_MONTH    NUMBER(2,0),
  DAY_OF_WEEK_ISO NUMBER(1,0),                 -- Mon=1..Sun=7
  IS_WEEKEND      BOOLEAN,
  CONSTRAINT PK_DIM_DATE PRIMARY KEY (DATE_ID),
  CONSTRAINT UQ_DIM_DATE UNIQUE (DATE_DT)
);

CREATE OR REPLACE TABLE OPENWEATHER.GOLD.DIM_TIME_HOUR (
  HOUR_ID          NUMBER(2,0) NOT NULL,   -- 0..23
  HOUR_LABEL       STRING,                 -- '00:00-00:59'
  HOUR_BUCKET_3HR  NUMBER(2,0),            -- 0,3,6,...,21
  BUCKET3_LABEL    STRING,                 -- '00-03', '03-06', ...
  CONSTRAINT PK_DIM_TIME_HOUR PRIMARY KEY (HOUR_ID)
);

CREATE OR REPLACE TABLE OPENWEATHER.GOLD.FACT_WEATHER (
  CITY          STRING NOT NULL,         -- -> DIM_CITY
  OBSERVATION_TS  TIMESTAMP_NTZ NOT NULL,
  VALID_TILL_TS   TIMESTAMP_NTZ,

  WEATHER_ID   NUMBER(4,0) NOT NULL,         -- -> DIM_WEATHER_TYPE
  WEATHER_MAIN STRING NOT NULL,
  WEATHER_DESC STRING NOT NULL,

  /* --- Measures / attributes at observation grain --- */
  TEMP              FLOAT,
  FEELS_LIKE        FLOAT,
  TEMP_MIN          FLOAT,
  TEMP_MAX          FLOAT,
  PRESSURE          NUMBER,
  HUMIDITY          NUMBER,
  SEA_LEVEL         NUMBER,
  GRND_LEVEL        NUMBER,
  VISIBILITY        NUMBER,
  WIND_SPEED        FLOAT,
  WIND_DEG          NUMBER,
  WIND_GUST         FLOAT,
  RAIN_1H           NUMBER,
  CLOUDS_ALL        NUMBER,

  CONSTRAINT PK_FACT_WEATHER PRIMARY KEY (CITY, OBSERVATION_TS)
);