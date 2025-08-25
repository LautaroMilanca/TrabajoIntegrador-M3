
-- Databases para Silver y Gold
CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;

-- =========================
-- SILVER: Airbnb (limpio)
-- =========================
CREATE EXTERNAL TABLE IF NOT EXISTS silver.airbnb_silver (
  id string,
  name string,
  host_id string,
  neighbourhood_group string,
  neighbourhood string,
  latitude double,
  longitude double,
  room_type string,
  price double,
  minimum_nights string,
  number_of_reviews string,
  last_review_date date,
  reviews_per_month string,
  calculated_host_listings_count string,
  availability_365 string
)
PARTITIONED BY (neighbourhood_group string)
STORED AS PARQUET
LOCATION 's3://Modulo3_LautaroMilanca/silver/airbnb/airbnb_silver/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

MSCK REPAIR TABLE silver.airbnb_silver;

-- =========================
-- SILVER: Weather por día
-- =========================
CREATE EXTERNAL TABLE IF NOT EXISTS silver.weather_day (
  date string,
  avgtemp_c double,
  totalprecip_mm double,
  avghumidity double,
  location_name string
)
PARTITIONED BY (date string)
STORED AS PARQUET
LOCATION 's3://Modulo3_LautaroMilanca/silver/weather/weather_day/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

MSCK REPAIR TABLE silver.weather_day;

-- =========================
-- GOLD: Métricas por grupo, room_type y fecha
-- =========================
CREATE EXTERNAL TABLE IF NOT EXISTS gold.metrics_by_group_room_date (
  date string,
  avg_price double,
  listing_count bigint,
  neigh_count bigint,
  avgtemp_c double,
  avg_precip_mm double,
  avg_humidity double
)
PARTITIONED BY (neighbourhood_group string, room_type string)
STORED AS PARQUET
LOCATION 's3://Modulo3_LautaroMilanca/gold/airbnb/metrics_by_group_room_date/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

MSCK REPAIR TABLE gold.metrics_by_group_room_date;

-- =========================
-- Consultas de validación
-- =========================

SELECT * FROM silver.airbnb_silver LIMIT 10;
SELECT * FROM silver.weather_day LIMIT 10;
SELECT * FROM gold.metrics_by_group_room_date LIMIT 10;

SELECT neighbourhood_group, COUNT(*) 
FROM silver.airbnb_silver 
GROUP BY 1 ORDER BY 2 DESC;

SELECT date, COUNT(*) 
FROM silver.weather_day 
GROUP BY 1 ORDER BY 1 DESC;

SELECT neighbourhood_group, room_type, COUNT(*) 
FROM gold.metrics_by_group_room_date 
GROUP BY 1,2 ORDER BY 3 DESC;

SELECT date, neighbourhood_group, room_type, avg_price, avgtemp_c, avg_precip_mm
FROM gold.metrics_by_group_room_date
ORDER BY date DESC, neighbourhood_group, room_type
LIMIT 50;
