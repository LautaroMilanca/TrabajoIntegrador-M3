import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, when, round as sround, avg, count, countDistinct,
    explode, broadcast, lit, coalesce
)

def build_spark():
    return (
        SparkSession.builder
        .appName("M3-Avance3-TransformAirbnb")
        # Ajustes de rendimiento
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .getOrCreate()
    )

def main():
    BUCKET = os.getenv("S3_BUCKET", "Modulo3_LautaroMilanca")
    RAW_PREFIX    = f"s3a://{BUCKET}/raw"
    SILVER_PREFIX = f"s3a://{BUCKET}/silver"
    GOLD_PREFIX   = f"s3a://{BUCKET}/gold"

    spark = build_spark()
    spark.sparkContext.setLogLevel("INFO")
    print(f"[INFO] Using bucket: {BUCKET}")

    # ---------- Lectura RAW ----------
    # Airbnb CSV
    airbnb_path = f"{RAW_PREFIX}/airbnb/AB_NYC.csv"
    print(f"[INFO] Reading Airbnb CSV from {airbnb_path}")
    airbnb_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(airbnb_path)
    )

    # Weather (Parquet particionado por year/month/day)
    weather_path = f"{RAW_PREFIX}/airbyte/api_public/weatherapi/weather_history/*/*/*/"
    print(f"[INFO] Reading Weather parquet from {weather_path}")
    try:
        weather_raw = spark.read.parquet(weather_path)
        weather_empty = False
    except Exception as e:
        print("[WARN] Weather parquet not found or unreadable:", e)
        weather_raw = None
        weather_empty = True

    # ---------- Silver: limpieza/normalización ----------
    # Airbnb
    airbnb_silver = (
        airbnb_raw
        .withColumn("price", col("price").cast("double"))
        .withColumn("latitude", col("latitude").cast("double"))
        .withColumn("longitude", col("longitude").cast("double"))
        .withColumn("last_review_date", to_date(col("last_review")))
        .dropna(subset=["neighbourhood_group", "neighbourhood", "room_type", "price"])
        .where(col("price") > 0)
    )
    airbnb_silver = airbnb_silver.cache()

    # Weather (aplanar a una fila por día)
    if not weather_empty:
        # forecast.forecastday es un array -> lo explotamos para obtener 1 registro por día
        weather_day = (
            weather_raw
            .select(
                explode("forecast.forecastday").alias("fd"),
                col("location.name").alias("location_name")
            )
            .select(
                col("fd.date").alias("date"),
                col("fd.day.avgtemp_c").alias("avgtemp_c"),
                col("fd.day.totalprecip_mm").alias("totalprecip_mm"),
                col("fd.day.avghumidity").alias("avghumidity"),
                col("location_name")
            )
            .dropna(subset=["date"])
        )
        weather_day = weather_day.dropDuplicates(["date"]).cache()
    else:
        # Dataset vacío para permitir joins left sin romper
        weather_day = spark.createDataFrame([], schema="date string, avgtemp_c double, totalprecip_mm double, avghumidity double, location_name string")

    # ---------- Escritura Silver ----------
    print("[INFO] Writing Silver: airbnb_silver")
    (
        airbnb_silver
        .repartition(64, "neighbourhood_group")
        .write.mode("overwrite")
        .partitionBy("neighbourhood_group")
        .parquet(f"{SILVER_PREFIX}/airbnb/airbnb_silver/")
    )
    print("[INFO] Writing Silver: weather_day")
    (
        weather_day
        .repartition(16, "date")
        .write.mode("overwrite")
        .partitionBy("date")
        .parquet(f"{SILVER_PREFIX}/weather/weather_day/")
    )

    # ---------- Gold: agregaciones ----------
    airbnb_for_join = (
        airbnb_silver
        .where(col("last_review_date").isNotNull())
        .select("id", "neighbourhood_group", "neighbourhood", "room_type", "price", "last_review_date")
    )

    print("[INFO] Joining Airbnb (by last_review_date) with Weather (by date)")
    gold_join = (
        airbnb_for_join.alias("a")
        .join(
            broadcast(weather_day.alias("w")),
            col("a.last_review_date") == col("w.date"),
            "left"
        )
    )

    gold_metrics = (
        gold_join.groupBy("neighbourhood_group", "room_type", "last_review_date")
        .agg(
            sround(avg("price"), 2).alias("avg_price"),
            count("*").alias("listing_count"),
            countDistinct("neighbourhood").alias("neigh_count"),
            sround(avg("avgtemp_c"), 2).alias("avgtemp_c"),
            sround(avg("totalprecip_mm"), 2).alias("avg_precip_mm"),
            sround(avg("avghumidity"), 2).alias("avg_humidity")
        )
        .withColumnRenamed("last_review_date", "date")
    )

    print("[INFO] Writing Gold: metrics_by_group_room_date")
    (
        gold_metrics
        .repartition(64, "neighbourhood_group", "room_type")
        .write.mode("overwrite")
        .partitionBy("neighbourhood_group", "room_type")
        .parquet(f"{GOLD_PREFIX}/airbnb/metrics_by_group_room_date/")
    )

    print("[INFO] Done.")
    spark.stop()

if __name__ == "__main__":
    main()
