# E-Commerce Data Analysis Platform (PySpark + Spark SQL + Plotly Dash)

![Python](https://img.shields.io/badge/Python-3.10%E2%80%933.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark%20SQL-Window%20Functions-E25A1C)
![Dash](https://img.shields.io/badge/Plotly%20Dash-2.17%2B-3F4F75?logo=plotly&logoColor=white)
![Pytest](https://img.shields.io/badge/Tests-Pytest-0A9EDC?logo=pytest&logoColor=white)

An end-to-end, production-structured e-commerce data engineering and business intelligence platform built with **Apache Spark (PySpark 3.5.3)**, **Spark SQL**, **Window Functions**, **Parquet/CSV analytical storage**, **Pytest**, and an **8-page interactive Plotly Dash + Bootstrap** web dashboard.

---

## Table of Contents

- [Key Features](#key-features)
- [Project Structure](#project-structure)
- [Technology Stack](#technology-stack)
- [Prerequisites & Setup](#prerequisites--setup)
- [Quickstart & Execution Commands](#quickstart--execution-commands)
- [Pipeline Outputs & Spark SQL Queries](#pipeline-outputs--spark-sql-queries)
- [Business Rules & Thresholds](#business-rules--thresholds)
- [Interactive Dash BI Dashboard](#interactive-dash-bi-dashboard)
- [Documentation](#documentation)
- [Troubleshooting & Known Limitations](#troubleshooting--known-limitations)

---

## Key Features

- **Deterministic Synthetic Data Generator** (`generate_data.py`): Reproducibly generates **1,100+ customers**, **120+ products**, and **11,500+ orders** (in both CSV and newline-delimited JSON) with `seed=42`, injecting realistic data-quality anomalies (duplicates, missing values, invalid/future dates, negative quantities, out-of-range prices/discounts, foreign-key violations, and inconsistent category casing).
- **Schema-Enforced PySpark Ingestion** (`src/ingestion/loader.py`): Enforces explicit `StructType` schemas for CSV and JSON, validates CSV headers upfront, and preserves raw date strings so malformed dates are caught explicitly rather than silently nulled.
- **Zero-Silent-Drop Cleaning & Data Quality Monitoring** (`src/cleaning/cleaner.py`): Deduplicates records via `ROW_NUMBER()` windowing, validates dates, numeric bounds, and broadcast foreign keys, standardizes category names via a deterministic lookup map, isolates every rejected row into `rejected_records` with an explicit `rejection_reason` and JSON `raw_payload`, and generates a JSON/CSV Data Quality Report.
- **Data Integration & Financial KPIs** (`src/transformations/integrator.py`, `src/analytics/df_analytics.py`): Uses `F.broadcast()` joins across orders, customers, and products to compute gross revenue, discount amount, net revenue, COGS, profit, profit margin, and realization flags (`is_realized`), supporting date-range, year, and month filters.
- **Spark SQL & Window Functions** (`sql/business_queries.sql`, `src/analytics/sql_analytics.py`): Registers temporary views (`enriched_orders`, `cleaned_customers`, `cleaned_products`), executes external named `.sql` queries, and applies `DENSE_RANK()`, `RANK()`, `ROW_NUMBER()`, cumulative `SUM() OVER (...)`, and `LAG()` month-over-month revenue growth.
- **Industry Intelligence & Automated Reporting** (`src/analytics/df_analytics.py`, `src/reporting/exporter.py`):
  - Explainable rule-based **Customer Segmentation** (`High Value`, `Regular`, `Occasional`)
  - **Inventory Intelligence** (`Out of Stock`, `Critical Low Stock`, `Low Stock`, `Healthy` reorder alerts)
  - Automated **HTML & JSON Executive Business Report** (`business_report.html`, `business_report.json`)
  - **Pipeline Execution Monitoring** (`execution_metrics.json` stage timings, row counts, and `logs/pipeline_execution.log`)
- **8-Page Interactive Dash BI Dashboard** (`dashboard/app.py`): Built with Dash + Plotly + Dash Bootstrap Components, featuring global date/category/region/product-search filters and filtered CSV export.

---

## Project Structure

```text
Ecommerce-Data-Analysis-using-Pyspark/
├── generate_data.py              # Deterministic synthetic e-commerce data generator (CSV & JSON)
├── main.py                       # End-to-end PySpark pipeline CLI orchestrator
├── requirements.txt              # Python dependencies
├── README.md                     # Project overview, setup, and usage guide
├── ARCHITECTURE.md               # Pipeline architecture, data flow, and window function design
├── DATA_DICTIONARY.md            # Source, rejected, and derived analytical schemas
├── DEMO_GUIDE.md                 # 5-7 minute walkthrough & demo script
│
├── sql/
│   └── business_queries.sql      # External named Spark SQL analytical queries
│
├── src/
│   ├── ingestion/
│   │   └── loader.py             # Schema-enforced CSV/JSON ingestion & header validation
│   ├── cleaning/
│   │   └── cleaner.py            # Validation, deduplication, standardization & rejection audit trail
│   ├── transformations/
│   │   └── integrator.py         # Broadcast joins, financial metrics & date filtering
│   ├── analytics/
│   │   ├── df_analytics.py       # PySpark DataFrame KPIs, windows, segmentation & inventory alerts
│   │   └── sql_analytics.py      # Temp view registration & SQL query parser/executor
│   ├── reporting/
│   │   └── exporter.py           # CSV/Parquet exporters (with Windows fallback) & HTML/JSON reports
│   └── utils/
│       ├── config.py             # Paths, thresholds, and canonical category standardization map
│       ├── logger.py             # Dual console + file logger (`logs/pipeline_execution.log`)
│       └── spark_session.py      # Local SparkSession factory with Java `--add-opens` flags
│
├── dashboard/
│   ├── app.py                    # Dash application entry point (`http://127.0.0.1:8050`)
│   ├── data_loader.py            # Reads exported Parquet/CSV artifacts and applies UI filters
│   ├── assets/
│   │   └── style.css             # Custom sidebar, KPI card, and layout styling
│   ├── callbacks/
│   │   └── handlers.py           # Interactive navigation, filters, refresh & CSV download callbacks
│   └── layouts/
│       └── pages.py              # Pure layout builders for all 8 dashboard pages
│
└── tests/
    └── test_pipeline.py          # Pytest unit & integration suite
```

---

## Technology Stack

| Layer | Technologies |
|---|---|
| **Data Processing** | Python 3.10–3.12, PySpark 3.5.3, Apache Spark SQL |
| **Storage & Serialization** | Parquet, CSV, JSON, HTML, PyArrow, NumPy, Pandas (export/UI presentation only) |
| **Visualization & Web UI** | Dash (`>=2.17.0`), Plotly (`>=5.19.0`), Dash Bootstrap Components (`>=1.6.0`), Flask |
| **Testing & Observability** | Pytest (`>=8.0.0`), Python `logging` |

---

## Prerequisites & Setup

### 1. Java Installation & `JAVA_HOME` (Required for PySpark)

PySpark 3.5.3 requires **Java 11, 17, or 21**.

1. Install **Microsoft Build of OpenJDK 17 or 21** (or Eclipse Temurin JDK).
2. Verify Java is available:
   ```powershell
   java -version
   ```
3. Set `JAVA_HOME` on Windows (if not already configured):
   ```powershell
   setx JAVA_HOME "C:\Program Files\Microsoft\jdk-21.0.2.13-hotspot"
   ```
   *(Restart your terminal after setting environment variables.)*

> **Windows Hadoop / `winutils.exe` Note:** On Windows without `HADOOP_HOME`/`winutils.exe`, Spark's Hadoop `NativeIO` can raise `UnsatisfiedLinkError` when writing local Parquet/CSV directories. This project configures JVM `--add-opens` flags automatically in `src/utils/spark_session.py` and includes an automatic Pandas (`pyarrow` / `fastparquet`) fallback in `src/reporting/exporter.py` so exports complete cleanly on Windows.

### 2. Virtual Environment & Dependencies

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**macOS / Linux:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## Quickstart & Execution Commands

### 1. Generate Synthetic Data (Optional — `main.py` auto-generates if missing)

```powershell
python generate_data.py
```

Writes `customers`, `products`, and `orders` in both `.csv` and newline-delimited `.json` formats to `data/generated/`.

### 2. Run the PySpark Analytics Pipeline

```powershell
python main.py
```

#### CLI Arguments for `main.py`

| Flag | Default | Description |
|---|---|---|
| `--input-dir` | `data/generated` | Directory containing `customers`, `products`, and `orders` source files |
| `--format` | `csv` | Input format (`csv` or `json`) |
| `--start-date` | `None` | Filter orders with `order_date >= YYYY-MM-DD` |
| `--end-date` | `None` | Filter orders with `order_date <= YYYY-MM-DD` |
| `--year` | `None` | Filter orders by calendar year (e.g., `2025`) |
| `--month` | `None` | Filter orders by `YYYY-MM` month (e.g., `2025-06`) |

Examples:
```powershell
python main.py --format json
python main.py --year 2025
python main.py --start-date 2025-01-01 --end-date 2025-06-30
```

### 3. Launch the Interactive Dash Dashboard

```powershell
python dashboard/app.py
```

Open **`http://127.0.0.1:8050`** in your browser.

### 4. Run Automated Tests

```powershell
python -m pytest -v
```

---

## Pipeline Outputs & Spark SQL Queries

Running `python main.py` produces all outputs in structured directories (ignored from Git via `.gitignore` and recreated automatically at runtime):

- `data/generated/` — Raw synthetic `customers`, `products`, and `orders` (`.csv` and `.json`)
- `data/processed/` — Mirrored `cleaned_customers`, `cleaned_products`, `cleaned_orders`, and `enriched_orders`
- `output/csv/` & `output/parquet/` — **21 analytical and cleaned tables**:
  - **Cleaned & Rejected:** `cleaned_customers`, `cleaned_products`, `cleaned_orders`, `rejected_records`, `enriched_orders`
  - **Time-Series & Growth:** `monthly_revenue`, `monthly_growth`, `daily_sales`
  - **Dimensions:** `category_revenue`, `region_revenue`, `city_revenue`
  - **Rankings & Segmentation:** `product_rankings`, `top_10_products`, `bottom_products`, `customer_rankings`, `customer_segments`, `latest_customer_orders`
  - **Operations & Inventory:** `inventory_alerts`, `payment_distribution`, `shipping_distribution`, `order_status_distribution`
- `output/quality/` — `data_quality_report.json`, `data_quality_summary.csv`, `rejection_reasons_breakdown.csv`
- `output/reports/` — `business_report.html`, `business_report.json`, `execution_metrics.json`
- `logs/` — `pipeline_execution.log`

### Named Spark SQL Queries (`sql/business_queries.sql`)

| Query Name | Purpose |
|---|---|
| `monthly_revenue` | Monthly realized orders, units sold, gross/net revenue, discounts, and profit |
| `category_performance` | Realized revenue, profit, and profit margin `%` by standardized category |
| `regional_performance` | Active customers, orders, units, net revenue, profit, and AOV by region |
| `top_selling_products` | Top 10 revenue-generating products with category/subcategory context |
| `customer_spending` | Top 25 customers ranked by total realized spend, order count, AOV, and recency |
| `profit_analysis` | Annual breakdown by category covering gross revenue, discounts, COGS, profit, and margin `%` |

---

## Business Rules & Thresholds

Configured centrally in `src/utils/config.py`:

- **Realized Revenue Rule:** `is_realized = order_status NOT IN ('Cancelled', 'Returned')` — Revenue, profit, and product/customer performance aggregations count realized orders, while `order_status_distribution` and `return_cancellation_rate_pct` track cancellations and returns.
- **Validation Bounds:** Customer `age` in `[13, 100]`, order `quantity > 0`, `discount_pct` in `[0.0, 80.0]`, product `unit_price > 0`, `0 <= cost_price <= unit_price`, and strict `yyyy-MM-dd` date validation (no future dates; orders `>= 2020-01-01`).
- **Customer Segmentation (`customer_segments`):**
  - **High Value:** `total_spend >= 1500.0` OR `total_orders >= 8`
  - **Regular:** `total_spend >= 400.0` OR `total_orders >= 3`
  - **Occasional:** All other active customers
- **Inventory Alerts (`inventory_alerts`):**
  - **Out of Stock:** `stock_quantity <= 0`
  - **Critical Low Stock:** `1 <= stock_quantity <= 5`
  - **Low Stock:** `6 <= stock_quantity <= 15`
  - **Healthy:** `stock_quantity > 15`

---

## Interactive Dash BI Dashboard

Once `python dashboard/app.py` is running at `http://127.0.0.1:8050`, explore all **8 pages** with global Date Range, Category, Region, and Product Search filters plus one-click **Refresh** and **Export CSV**:

1. **Overview** — 6 Executive KPI Cards, Monthly Revenue Trend, Category & Region Revenue, Top 10 Products, Order Status Distribution
2. **Sales Analytics** — Revenue vs. Profit, Month-over-Month Growth `%` (Spark `LAG`), Daily Sales Trend, Payment Method Breakdown
3. **Product Analytics** — Top/Bottom Products, Category Performance, Profit Margin Scatter, `DENSE_RANK` Leaderboard
4. **Customer Analytics** — Top Spenders, Rule-Based Customer Segments, Spend & Order Frequency Histograms
5. **Regional Analytics** — Regional Revenue, Customer Distribution, City-Wise Leaderboard
6. **Inventory Intelligence** — Out-of-Stock & Low-Stock Reorder Alerts, Category Stock Levels
7. **Data Quality** — Overall Quality Score (`%`), Valid vs. Rejected Chart, Rejection Reasons Breakdown, Rejected Audit Trail
8. **Pipeline Monitoring** — Execution Duration, Stage Statuses, Output Table Row Counts, Live Log Viewer

---

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — End-to-end pipeline architecture, Spark SQL design, window functions, and dashboard separation of concerns.
- [DATA_DICTIONARY.md](DATA_DICTIONARY.md) — Column-level specifications, types, validation rules, and derived formulas.
- [DEMO_GUIDE.md](DEMO_GUIDE.md) — Guided 5–7 minute project walkthrough script.

---

## Troubleshooting & Known Limitations

- **Dashboard shows "Pipeline outputs not found":** Run `python main.py` before starting `python dashboard/app.py` so `output/` artifacts exist on disk.
- **Parquet export skipped on Windows:** If neither `winutils.exe` nor `pyarrow`/`fastparquet` is available/permitted in the environment, `src/reporting/exporter.py` logs a warning and writes all tables to CSV cleanly so the pipeline and dashboard continue working without failure.
- **Single-node local execution:** Configured for `local[*]` execution on laptops/workstations. Scaling to multi-terabyte workloads requires pointing input/output paths in `src/utils/config.py` to distributed storage (S3/ADLS/GCS/HDFS) and deploying to YARN, Kubernetes, or Databricks.
