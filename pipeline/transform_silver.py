"""
transform_silver.py
-------------------
SILVER LAYER — cleaning and validation.

Reads the bronze Delta table and applies:
  - Column renaming to snake_case
  - Type casting
  - Null / invalid row filtering
  - Business rule validation (realistic trip values)
  - Derived columns (trip_duration_minutes, speed_mph)

Run:
    python pipeline/transform_silver.py
"""

import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

sys.path.insert(0, os.path.dirname(__file__))
from spark_session import get_spark

BRONZE_DIR = "./lakehouse/bronze/yellow_taxi"
SILVER_DIR = "./lakehouse/silver/yellow_taxi"


def transform_silver():
    spark = get_spark("Silver - NYC Taxi Cleaning")

    print("=" * 60)
    print("SILVER LAYER: Cleaning and validating bronze data")
    print("=" * 60)

    df = spark.read.format("delta").load(BRONZE_DIR)
    raw_count = df.count()
    print(f"\n  Records from bronze : {raw_count:,}")

    # ----------------------------------------------------------------
    # 1. Select and rename columns to snake_case
    # ----------------------------------------------------------------
    df = df.select(
        F.col("tpep_pickup_datetime").alias("pickup_datetime"),
        F.col("tpep_dropoff_datetime").alias("dropoff_datetime"),
        F.col("passenger_count").cast(IntegerType()).alias("passenger_count"),
        F.col("trip_distance").cast(DoubleType()).alias("trip_distance_miles"),
        F.col("PULocationID").alias("pickup_location_id"),
        F.col("DOLocationID").alias("dropoff_location_id"),
        F.col("payment_type").cast(IntegerType()).alias("payment_type"),
        F.col("fare_amount").cast(DoubleType()).alias("fare_amount"),
        F.col("tip_amount").cast(DoubleType()).alias("tip_amount"),
        F.col("tolls_amount").cast(DoubleType()).alias("tolls_amount"),
        F.col("total_amount").cast(DoubleType()).alias("total_amount"),
        F.col("congestion_surcharge").cast(DoubleType()).alias("congestion_surcharge"),
        F.col("RatecodeID").cast(IntegerType()).alias("rate_code_id"),
    )

    # ----------------------------------------------------------------
    # 2. Derived columns
    # ----------------------------------------------------------------
    df = df.withColumn(
        "trip_duration_minutes",
        F.round(
            (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60,
            2
        )
    ).withColumn(
        "pickup_hour", F.hour("pickup_datetime")
    ).withColumn(
        "pickup_date", F.to_date("pickup_datetime")
    ).withColumn(
        "pickup_month", F.month("pickup_datetime")
    ).withColumn(
        "speed_mph",
        F.when(
            F.col("trip_duration_minutes") > 0,
            F.round(F.col("trip_distance_miles") / (F.col("trip_duration_minutes") / 60), 2)
        ).otherwise(None)
    ).withColumn(
        "tip_pct",
        F.when(
            F.col("fare_amount") > 0,
            F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)
        ).otherwise(0.0)
    )

    # ----------------------------------------------------------------
    # 3. Data quality filters — drop clearly bad rows
    # ----------------------------------------------------------------
    df_clean = df.filter(
        # Must have valid timestamps
        F.col("pickup_datetime").isNotNull() &
        F.col("dropoff_datetime").isNotNull() &
        # Trip must go forward in time
        (F.col("dropoff_datetime") > F.col("pickup_datetime")) &
        # Realistic duration: 1 min to 5 hours
        (F.col("trip_duration_minutes").between(1, 300)) &
        # Positive distance
        (F.col("trip_distance_miles") > 0) &
        (F.col("trip_distance_miles") < 200) &
        # Realistic fares
        (F.col("fare_amount") > 0) &
        (F.col("fare_amount") < 1000) &
        (F.col("total_amount") > 0) &
        # Non-negative tip
        (F.col("tip_amount") >= 0) &
        # At least 1 passenger
        (F.col("passenger_count") >= 1) &
        (F.col("passenger_count") <= 8) &
        # Realistic speed (under 120 mph)
        (F.col("speed_mph") < 120) &
        # Only 2024 data (filter out bad timestamps)
        (F.year("pickup_datetime") == 2024)
    )

    clean_count = df_clean.count()
    dropped = raw_count - clean_count
    print(f"  Records after cleaning : {clean_count:,}")
    print(f"  Dropped (bad quality)  : {dropped:,} ({dropped/raw_count*100:.1f}%)")

    # ----------------------------------------------------------------
    # 4. Write silver Delta table
    # ----------------------------------------------------------------
    (
        df_clean.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("pickup_month")
        .save(SILVER_DIR)
    )

    print(f"\n  ✓ Silver table written to: {SILVER_DIR}")
    print(f"  ✓ Partitioned by: pickup_month")
    spark.stop()


if __name__ == "__main__":
    transform_silver()
