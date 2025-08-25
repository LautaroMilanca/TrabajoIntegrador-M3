CREATE DATABASE IF NOT EXISTS airbyte_raw;

CREATE EXTERNAL TABLE IF NOT EXISTS airbyte_raw_weather_history (
  location struct<
    name:string, region:string, country:string, lat:double, lon:double, tz_id:string
  >,
  forecast struct<
    forecastday: array<struct<
      date:string,
      day:struct<maxtemp_c:double,mintemp_c:double,avgtemp_c:double,totalprecip_mm:double,avghumidity:double,maxwind_kph:double>,
      hour:array<struct<time_epoch:bigint,time:string,temp_c:double,wind_kph:double,precip_mm:double,humidity:int>>
    >>
  >
)
PARTITIONED BY (`year` string, `month` string, `day` string)
STORED AS PARQUET
LOCATION 's3://Modulo3_LautaroMilanca/raw/airbyte/api_public/weatherapi/weather_history/';

MSCK REPAIR TABLE airbyte_raw_weather_history;

SELECT year, month, day, COUNT(*) 
FROM airbyte_raw_weather_history 
GROUP BY 1,2,3 ORDER BY 1,2,3;