"""
Standalone PySpark job for weather data transformation.

Invoked by Airflow's SparkSubmitOperator via spark-submit.
Reads raw JSON, cleans/filters/formats/calculates, writes a single CSV.

Usage:
    spark-submit transform_weather.py <input_json> <output_csv>
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, regexp_replace, round as spark_round, trim
import glob
import json
import os
import shutil
import sys


def main(input_path: str, output_path: str) -> None:
    print(f"[TRANSFORM] input={input_path}  output={output_path}")
    tmp_dir = output_path + "_tmp"

    spark = SparkSession.builder \
        .appName("WeatherETL_Transform") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    with open(input_path, "r") as f:
        record = json.load(f)
    record.pop("extracted_at", None)
    print(f"[TRANSFORM] Raw record: {record}")

    df = spark.createDataFrame([record])
    print(f"[TRANSFORM] Initial rows: {df.count()}")

    # 1. CLEAN — drop rows with any null values
    df = df.dropna(how="any")

    # 2. FORMAT TEXT — lowercase + trim + strip non-alphanumeric symbols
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

    shutil.rmtree(tmp_dir, ignore_errors=True)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(tmp_dir)
    spark.stop()

    part_files = glob.glob(os.path.join(tmp_dir, "part-*.csv"))
    if not part_files:
        raise FileNotFoundError(f"No part-*.csv produced by Spark in {tmp_dir}")
    shutil.move(part_files[0], output_path)
    shutil.rmtree(tmp_dir, ignore_errors=True)

    print(f"[TRANSFORM] Saved clean CSV to: {output_path}")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: transform_weather.py <input_json> <output_csv>", file=sys.stderr)
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])
