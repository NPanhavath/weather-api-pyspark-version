from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, regexp_replace, round as spark_round, trim
import glob
import json
import os
import shutil

DATA_DIR        = os.getenv("DATA_DIR", "/opt/airflow/data")
RAW_INPUT_PATH  = os.path.join(DATA_DIR, "weather_raw.json")
CLEAN_OUTPUT    = os.path.join(DATA_DIR, "weather_clean.csv")
TMP_DIR         = os.path.join(DATA_DIR, "weather_clean_tmp")


def transform_weather(**kwargs):
    print("[TRANSFORM] Starting PySpark transformation...")

    spark = SparkSession.builder \
        .appName("WeatherETL") \
        .master("local[*]") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    with open(RAW_INPUT_PATH, "r") as f:
        record = json.load(f)

    record.pop("extracted_at", None)
    print(f"[TRANSFORM] Raw record: {record}")

    df = spark.createDataFrame([record])
    print(f"[TRANSFORM] Initial rows: {df.count()}")

    # 1. CLEAN — drop rows with any null values
    df = df.dropna(how="any")

    # 2. FORMAT TEXT — lowercase + trim + strip non-alphanumeric symbols from text columns
    df = df.withColumn("city", trim(lower(col("city")))) \
           .withColumn("description",
                       regexp_replace(trim(lower(col("description"))), r"[^a-z0-9 ]", ""))

    # 3. FILTER — drop records with implausible weather readings
    df = df.filter(
        (col("temperature") > -60) & (col("temperature") < 60) &
        (col("humidity") >= 0) & (col("humidity") <= 100) &
        (col("pressure") > 800) & (col("pressure") < 1100)
    )

    # 4. CALCULATIONS — round numerics to 2 decimals
    df = df.withColumn("temperature", spark_round(col("temperature"), 2)) \
           .withColumn("feels_like",  spark_round(col("feels_like"),  2)) \
           .withColumn("wind_speed",  spark_round(col("wind_speed"),  2))

    print(f"[TRANSFORM] Rows after cleaning/filtering: {df.count()}")
    df.show(truncate=False)

    shutil.rmtree(TMP_DIR, ignore_errors=True)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(TMP_DIR)

    # Stop Spark first so its JVM releases file handles in TMP_DIR
    spark.stop()

    part_files = glob.glob(os.path.join(TMP_DIR, "part-*.csv"))
    if not part_files:
        raise FileNotFoundError(f"No part-*.csv produced by Spark in {TMP_DIR}")
    shutil.move(part_files[0], CLEAN_OUTPUT)

    shutil.rmtree(TMP_DIR, ignore_errors=True)

    print(f"[TRANSFORM] Saved clean CSV to: {CLEAN_OUTPUT}")
    return CLEAN_OUTPUT


if __name__ == "__main__":
    transform_weather()