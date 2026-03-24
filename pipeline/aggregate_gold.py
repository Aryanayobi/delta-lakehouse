"""
aggregate_gold.py
-----------------
GOLD LAYER — business-ready aggregations.

Reads the silver Delta table and produces multiple gold tables,
each answering a specific business question used by the dashboard.

Gold tables produced:
  - hourly_stats          : trip volume and avg fare by hour of day
  - daily_revenue         : total revenue per day
  - payment_type_stats    : tip behaviour by payment type
  - location_stats        : busiest pickup zones
  - distance_duration     : avg distance and duration by hour

Run:
    python pipeline/aggregate_gold.py
"""

import os
import sys

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(__file__))
from spark_session import get_spark

SILVER_DIR = "./lakehouse/silver/yellow_taxi"
GOLD_DIR   = "./lakehouse/gold"

# Payment type codes from NYC TLC data dictionary
PAYMENT_LABELS = {1: "Credit Card", 2: "Cash", 3: "No Charge", 4: "Dispute", 5: "Unknown"}


def write_gold(df, name):
    path = os.path.join(GOLD_DIR, name)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    print(f"  ✓ {name:30s} → {df.count():>10,} rows")


def aggregate_gold():
    spark = get_spark("Gold - NYC Taxi Aggregations")

    print("=" * 60)
    print("GOLD LAYER: Building business aggregations")
    print("=" * 60)

    df = spark.read.format("delta").load(SILVER_DIR)
    df.cache()
    print(f"\n  Silver records loaded: {df.count():,}\n")

    # ----------------------------------------------------------------
    # 1. Hourly stats — trip volume and revenue by hour of day
    # ----------------------------------------------------------------
    hourly_stats = df.groupBy("pickup_hour").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("total_amount"), 2).alias("avg_total"),
        F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance"),
        F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    ).orderBy("pickup_hour")

    write_gold(hourly_stats, "hourly_stats")

    # ----------------------------------------------------------------
    # 2. Daily revenue — total revenue per calendar day
    # ----------------------------------------------------------------
    daily_revenue = df.groupBy("pickup_date").agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance"),
    ).orderBy("pickup_date")

    write_gold(daily_revenue, "daily_revenue")

    # ----------------------------------------------------------------
    # 3. Payment type stats — tip behaviour
    # ----------------------------------------------------------------
    payment_map = F.create_map(
        *[item for pair in [(F.lit(k), F.lit(v)) for k, v in PAYMENT_LABELS.items()] for item in pair]
    )

    payment_stats = df.groupBy("payment_type").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.sum("tip_amount"), 2).alias("total_tips"),
    ).withColumn(
        "payment_label", payment_map[F.col("payment_type")]
    ).orderBy(F.col("trip_count").desc())

    write_gold(payment_stats, "payment_type_stats")

    # ----------------------------------------------------------------
    # 4. Location stats — top pickup zones
    # ----------------------------------------------------------------
    location_stats = df.groupBy("pickup_location_id").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("total_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance"),
        F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
    ).orderBy(F.col("trip_count").desc())

    write_gold(location_stats, "location_stats")

    # ----------------------------------------------------------------
    # 5. Passenger count distribution
    # ----------------------------------------------------------------
    passenger_stats = df.groupBy("passenger_count").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("total_amount"), 2).alias("avg_fare"),
        F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
    ).orderBy("passenger_count")

    write_gold(passenger_stats, "passenger_stats")

    df.unpersist()
    print(f"\n  ✓ All gold tables written to: {GOLD_DIR}")
    spark.stop()


if __name__ == "__main__":
    aggregate_gold()
