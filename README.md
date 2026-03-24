# 🏗️ NYC Taxi Delta Lakehouse

A data lakehouse built with PySpark and Delta Lake using the NYC Yellow Taxi dataset. Implements the **medallion architecture** (Bronze → Silver → Gold) exactly as used in production Databricks environments.

---

## Table of Contents

- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Dashboard Preview](#dashboard-preview)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Running the Pipeline](#running-the-pipeline)
- [Gold Layer Tables](#gold-layer-tables)

---

## Architecture

```
NYC TLC Parquet Files  (source)
         ↓
   🥉 Bronze Layer     Raw ingestion — no transformations, exact copy of source
         ↓
   🥈 Silver Layer     Cleaned, typed, validated, derived columns added
         ↓
   🥇 Gold Layer       Business aggregations — ready for SQL and dashboards
         ↓
   Spark SQL Queries   Ad-hoc analysis on gold Delta tables
         ↓
   Dash Dashboard      Interactive charts served from gold layer
```

Each layer is stored as a **Delta Lake** table — versioned, ACID-compliant, and queryable with Spark SQL.

---

## Project Structure

```
delta-lakehouse/
├── pipeline/
│   ├── spark_session.py        # Shared SparkSession with Delta config
│   ├── download_data.py        # Downloads NYC taxi parquet files
│   ├── ingest_bronze.py        # Raw ingestion → bronze Delta table
│   ├── transform_silver.py     # Cleaning & validation → silver Delta table
│   └── aggregate_gold.py       # Business metrics → gold Delta tables
├── queries/
│   └── analysis.py             # Spark SQL queries on gold layer
├── dashboard/
│   └── app.py                  # Dash/Plotly dashboard
├── data/
│   └── raw/                    # Downloaded parquet files (git-ignored)
├── lakehouse/
│   ├── bronze/                 # Raw Delta tables (git-ignored)
│   ├── silver/                 # Cleaned Delta tables (git-ignored)
│   └── gold/                   # Aggregated Delta tables (git-ignored)
├── docker-compose.yml          # Spark master + worker + Jupyter
├── requirements.txt
└── README.md
```

---

## Dashboard Preview

| Chart | Gold Table | Description |
|---|---|---|
| 💰 Daily Revenue | `daily_revenue` | Total revenue per day over time |
| 🕐 Hourly Trip Volume | `hourly_stats` | Busiest hours of the day |
| 💳 Tip % by Payment Type | `payment_type_stats` | Credit card vs cash tipping |
| 📍 Top Pickup Zones | `location_stats` | Busiest TLC taxi zones |
| 🧾 Avg Fare by Hour | `hourly_stats` | When are fares highest? |
| 👥 Passenger Distribution | `passenger_stats` | Solo vs group rides |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Processing engine | PySpark 3.5 |
| Table format | Delta Lake 2.4 |
| Containerization | Docker + docker-compose |
| Dashboard | Dash 2 + Plotly 5 |
| Data format | Parquet |
| Dataset | NYC TLC Yellow Taxi 2024 |

---

## Getting Started

### Prerequisites
- Docker & Docker Compose
- Python 3.10+

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/delta-lakehouse.git
cd delta-lakehouse
```

### 2. Create and activate a virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Start Spark

```bash
docker-compose up -d
```

Spark UI → http://localhost:8080
Jupyter → http://localhost:8888

---

## Running the Pipeline

Run each step in order:

**Step 1 — Download NYC taxi data (~300MB total):**
```bash
python pipeline/download_data.py
```

**Step 2 — Ingest raw data into bronze Delta table:**
```bash
python pipeline/ingest_bronze.py
```

**Step 3 — Clean and validate into silver Delta table:**
```bash
python pipeline/transform_silver.py
```

**Step 4 — Build gold aggregation tables:**
```bash
python pipeline/aggregate_gold.py
```

**Step 5 — Run Spark SQL analysis queries:**
```bash
python queries/analysis.py
```

**Step 6 — Launch the dashboard:**
```bash
python dashboard/app.py
```
Open → http://localhost:8050

---

## Gold Layer Tables

| Table | Description | Key Columns |
|---|---|---|
| `hourly_stats` | Metrics by hour of day | trip_count, avg_fare, total_revenue |
| `daily_revenue` | Revenue per calendar day | total_revenue, trip_count, avg_fare |
| `payment_type_stats` | Tipping by payment method | avg_tip_pct, payment_label |
| `location_stats` | Busiest pickup zones | pickup_location_id, trip_count |
| `passenger_stats` | Passenger count distribution | passenger_count, trip_count |

All gold tables are Delta Lake format — you can query them with Spark SQL, read them with pandas, or connect any BI tool that supports parquet.
