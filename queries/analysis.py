"""
analysis.py
-----------
Spark SQL queries on the gold Delta tables.

Demonstrates querying Delta tables using SQL — the same way you would
in Databricks or a production lakehouse environment.

Run:
    python queries/analysis.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'pipeline'))
from spark_session import get_spark

GOLD_DIR = "./lakehouse/gold"


def register_gold_tables(spark):
    """Register all gold Delta tables as Spark SQL temp views."""
    tables = ["hourly_stats", "daily_revenue", "payment_type_stats",
              "location_stats", "passenger_stats"]
    for table in tables:
        path = os.path.join(GOLD_DIR, table)
        spark.read.format("delta").load(path).createOrReplaceTempView(table)
    print("  Registered gold tables as SQL views.\n")


def run_queries(spark):

    print("=" * 60)
    print("ANALYSIS: Spark SQL queries on Gold Layer")
    print("=" * 60)

    # 1. Peak hours by trip volume
    print("\n📊 Top 5 busiest hours of the day:")
    spark.sql("""
        SELECT pickup_hour,
               trip_count,
               avg_fare,
               ROUND(total_revenue / 1000000, 2) AS revenue_millions
        FROM hourly_stats
        ORDER BY trip_count DESC
        LIMIT 5
    """).show()

    # 2. Highest revenue days
    print("📅 Top 5 highest revenue days:")
    spark.sql("""
        SELECT pickup_date,
               trip_count,
               ROUND(total_revenue / 1000, 1) AS revenue_thousands,
               avg_fare
        FROM daily_revenue
        ORDER BY total_revenue DESC
        LIMIT 5
    """).show()

    # 3. Tipping by payment type (credit card vs cash)
    print("💳 Tip behaviour by payment type:")
    spark.sql("""
        SELECT payment_label,
               trip_count,
               avg_tip,
               avg_tip_pct
        FROM payment_type_stats
        WHERE payment_label IS NOT NULL
        ORDER BY trip_count DESC
    """).show()

    # 4. Top 10 busiest pickup zones
    print("📍 Top 10 busiest pickup zones:")
    spark.sql("""
        SELECT pickup_location_id,
               trip_count,
               avg_fare,
               avg_distance
        FROM location_stats
        LIMIT 10
    """).show()

    # 5. Revenue trend — weekly rollup
    print("📈 Weekly revenue trend:")
    spark.sql("""
        SELECT DATE_TRUNC('week', pickup_date) AS week_start,
               SUM(trip_count)                  AS total_trips,
               ROUND(SUM(total_revenue), 2)     AS weekly_revenue,
               ROUND(AVG(avg_fare), 2)           AS avg_fare
        FROM daily_revenue
        GROUP BY DATE_TRUNC('week', pickup_date)
        ORDER BY week_start
    """).show()

    # 6. Passenger count distribution
    print("👥 Passenger count distribution:")
    spark.sql("""
        SELECT passenger_count,
               trip_count,
               ROUND(trip_count * 100.0 / SUM(trip_count) OVER (), 2) AS pct_of_trips,
               avg_fare
        FROM passenger_stats
        ORDER BY passenger_count
    """).show()


def main():
    spark = get_spark("Gold Layer Analysis")
    register_gold_tables(spark)
    run_queries(spark)
    spark.stop()


if __name__ == "__main__":
    main()
