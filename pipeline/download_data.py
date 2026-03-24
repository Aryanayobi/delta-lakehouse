"""
download_data.py
----------------
Downloads NYC Yellow Taxi trip parquet files from the official TLC website.
Run this once before the pipeline:

    python pipeline/download_data.py

Files land in ./data/raw/
"""

import os
import urllib.request

# NYC TLC publishes monthly parquet files at this URL pattern.
# We grab 3 months to have enough data for interesting charts.
FILES = [
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet",
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet",
]

RAW_DIR = os.path.join(os.path.dirname(__file__), '..', 'data', 'raw')


def download():
    os.makedirs(RAW_DIR, exist_ok=True)

    for url in FILES:
        filename = url.split('/')[-1]
        dest = os.path.join(RAW_DIR, filename)

        if os.path.exists(dest):
            print(f"  Already downloaded: {filename}")
            continue

        print(f"  Downloading {filename} ...", end=' ', flush=True)
        urllib.request.urlretrieve(url, dest)
        size_mb = os.path.getsize(dest) / 1_000_000
        print(f"done ({size_mb:.1f} MB)")

    print(f"\nAll files saved to: {os.path.abspath(RAW_DIR)}")


if __name__ == '__main__':
    download()
