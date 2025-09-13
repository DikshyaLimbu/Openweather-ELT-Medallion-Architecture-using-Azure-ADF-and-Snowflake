CREATE OR REPLACE SECURE FUNCTION util.weather_signature_v1(raw VARIANT)
RETURNS STRING
LANGUAGE SQL
AS
$$
WITH n AS (
  SELECT
    -- include in signature (normalized; excludes lat, lon, city, observation_ts)
    LOWER(raw:sys:country::string)                                   AS country,
    TRY_TO_NUMBER(TO_VARCHAR(raw:weather[0]:id))                     AS weather_id,
    LOWER(raw:weather[0]:main::string)                               AS weather_main,
    LOWER(raw:weather[0]:description::string)                        AS weather_desc,

    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:main:temp))       - 273.15, 1) AS temp,
    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:main:feels_like)) - 273.15, 1) AS feels_like,
    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:main:temp_min))   - 273.15, 1) AS temp_min,
    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:main:temp_max))   - 273.15, 1) AS temp_max,

    TRY_TO_NUMBER(TO_VARCHAR(raw:main:pressure))                     AS pressure,
    TRY_TO_NUMBER(TO_VARCHAR(raw:main:humidity))                     AS humidity,
    TRY_TO_NUMBER(TO_VARCHAR(raw:main:sea_level))                    AS sea_level,
    TRY_TO_NUMBER(TO_VARCHAR(raw:main:grnd_level))                   AS grnd_level,

    TRY_TO_NUMBER(TO_VARCHAR(raw:visibility))                        AS visibility,

    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:wind:speed)) * 3.6, 1)        AS wind_speed,  -- m/s → km/h
    TRY_TO_NUMBER(TO_VARCHAR(raw:wind:deg))                          AS wind_deg,
    ROUND(TRY_TO_NUMBER(TO_VARCHAR(raw:wind:gust)) * 3.6, 1)         AS wind_gust,   -- m/s → km/h

    /* policy: if rain["1h"] missing → 0 */
    COALESCE(TRY_TO_NUMBER(TO_VARCHAR(raw:rain:"1h")), 0)            AS rain_1h,

    TRY_TO_NUMBER(TO_VARCHAR(raw:clouds:all))                        AS clouds_all
)
SELECT
  'v1|' ||
  'country='      || COALESCE(country,'∅')                 || '|' ||
  'weather_id='   || COALESCE(TO_VARCHAR(weather_id),'∅')  || '|' ||
  'weather_main=' || COALESCE(weather_main,'∅')            || '|' ||
  'weather_desc=' || COALESCE(weather_desc,'∅')            || '|' ||
  'temp='         || COALESCE(TO_VARCHAR(temp),'∅')        || '|' ||
  'feels_like='   || COALESCE(TO_VARCHAR(feels_like),'∅')  || '|' ||
  'temp_min='     || COALESCE(TO_VARCHAR(temp_min),'∅')    || '|' ||
  'temp_max='     || COALESCE(TO_VARCHAR(temp_max),'∅')    || '|' ||
  'pressure='     || COALESCE(TO_VARCHAR(pressure),'∅')    || '|' ||
  'humidity='     || COALESCE(TO_VARCHAR(humidity),'∅')    || '|' ||
  'sea_level='    || COALESCE(TO_VARCHAR(sea_level),'∅')   || '|' ||
  'grnd_level='   || COALESCE(TO_VARCHAR(grnd_level),'∅')  || '|' ||
  'visibility='   || COALESCE(TO_VARCHAR(visibility),'∅')  || '|' ||
  'wind_speed='   || COALESCE(TO_VARCHAR(wind_speed),'∅')  || '|' ||
  'wind_deg='     || COALESCE(TO_VARCHAR(wind_deg),'∅')    || '|' ||
  'wind_gust='    || COALESCE(TO_VARCHAR(wind_gust),'∅')   || '|' ||
  'rain_1h='      || COALESCE(TO_VARCHAR(rain_1h),'∅')     || '|' ||
  'clouds_all='   || COALESCE(TO_VARCHAR(clouds_all),'∅')
FROM n
$$;
