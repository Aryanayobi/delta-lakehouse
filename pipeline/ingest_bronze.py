"""
ingest_bronze.py
----------------
BRONZE LAYER — raw ingestion.

Reads raw NYC Yellow Taxi parquet files and writes them as-is into a
Delta Lake table. No transformations. The bronze layer is the single
source of truth — always re-creatable from the source files.

Run:
    python pipeline/ingest_bronze.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from spark_session import get_spark

RAW_DIR    = "./data/raw"
BRONZE_DIR = "./lakehouse/bronze/yellow_taxi"


def ingest_bronze():
    spark = get_spark("Bronze - NYC Taxi Ingestion")

    print("=" * 60)
    print("BRONZE LAYER: Ingesting raw parquet files")
    print("=" * 60)

    # Read all parquet files from the raw directory
    df = spark.read.parquet(RAW_DIR)

    total_rows = df.count()
    print(f"\n  Raw records read : {total_rows:,}")
    print(f"  Columns          : {len(df.columns)}")
    print(f"  Schema preview:")
    df.printSchema()

    # Write to Delta — overwrite so the script is idempotent
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(BRONZE_DIR)
    )

    print(f"\n  ✓ Bronze table written to: {BRONZE_DIR}")
    print(f"  ✓ Total rows: {total_rows:,}")
    spark.stop()


if __name__ == "__main__":
    ingest_bronze()
