# Architecture Documentation — E-Commerce PySpark Analytics

## 1. End-to-End Pipeline Architecture

```mermaid
flowchart TD
    A["Synthetic Data Generator<br/>(generate_data.py)"] --> B["data/generated/*.csv & *.json"]
    B --> C["1. Ingestion<br/>src/ingestion/loader.py<br/>Explicit StructType Schemas & Header Checks"]
    C --> D["2. Cleaning & Quality Audit<br/>src/cleaning/cleaner.py"]
    D --> D1["Valid DataFrames<br/>(customers, products, orders)"]
    D --> D2["Rejected Audit Trail<br/>(rejected_records)"]
    D --> D3["Quality Metrics<br/>(data_quality_report.json)"]
    D1 --> E["3. Integration & Enrichment<br/>src/transformations/integrator.py<br/>Broadcast Joins -> enriched_orders"]
    E --> F["4. DataFrame Analytics<br/>src/analytics/df_analytics.py<br/>KPIs, Windows, Segmentation, Inventory"]
    E --> G["5. Spark SQL Analytics<br/>src/analytics/sql_analytics.py<br/>sql/business_queries.sql"]
    F --> H["6. Exports & Reporting<br/>src/reporting/exporter.py"]
    G --> H
    D2 --> H
    D3 --> H
    H --> H1["output/csv/*.csv & output/parquet/*.parquet"]
    H --> H2["output/quality/* & output/reports/*"]
    H1 --> I["7. Dash BI Dashboard<br/>dashboard/app.py (Flask + Dash + Plotly + DBC)"]
    H2 --> I
```

---

## 2. Module Responsibilities

| Module | Responsibility |
|---|---|
| `generate_data.py` | Generates deterministic (`seed=42`) synthetic customers, products, and orders with controlled dirty-data anomalies. |
| `main.py` | CLI orchestrator executing all 6 pipeline stages, caching intermediate DataFrames, and recording `execution_metrics.json`. |
| `src/utils/config.py` | Centralizes directory paths, validation bounds, segmentation/inventory thresholds, and category mappings. |
| `src/utils/spark_session.py` | Builds a local `SparkSession` with AQE enabled, UTC timezone, and Java `--add-opens` options for Windows/Java 17+. |
| `src/utils/logger.py` | Configures dual console + file logging (`logs/pipeline_execution.log`). |
| `src/ingestion/loader.py` | Validates CSV headers and loads CSV/JSON datasets with explicit `StructType` schemas. |
| `src/cleaning/cleaner.py` | Performs date parsing, bounds checks, broadcast FK validation, deduplication, imputation, and rejection logging. |
| `src/transformations/integrator.py` | Broadcast-joins orders with customers & products, computes financial metrics, and applies optional date filters. |
| `src/analytics/df_analytics.py` | Computes executive KPIs, dimensional aggregations, window rankings, MoM growth, customer segments, and stock alerts. |
| `src/analytics/sql_analytics.py` | Registers temp views (`enriched_orders`, `cleaned_customers`, `cleaned_products`) and runs named queries from `sql/business_queries.sql`. |
| `src/reporting/exporter.py` | Exports 21 tables to CSV/Parquet (with Windows fallback), writes quality summaries, and builds HTML/JSON executive reports. |
| `dashboard/` | Modular Plotly Dash application (`data_loader.py`, `layouts/pages.py`, `callbacks/handlers.py`, `assets/style.css`). |

---

## 3. Data Flow & Cleaning Guarantees

1. **Raw Ingestion (`loader.py`)**: Date fields (`signup_date`, `order_date`) are read as `StringType` initially so malformed date strings (e.g., `"2025-13-45"`) are preserved for explicit validation instead of being silently nulled by CSV parsers.
2. **Validation & Isolation (`cleaner.py`)**: Every rejected row across customers, products, and orders is tagged with an explicit `rejection_reason` and serialized to `rejected_records` (`dataset`, `record_id`, `rejection_reason`, `raw_payload` as JSON).
3. **Foreign Key Integrity (`cleaner.py`)**: During order cleaning, `orders` is left-joined against deduplicated `cleaned_customers` and `cleaned_products` using `F.broadcast(...)` so orphaned `customer_id` and `product_id` references are identified and routed to `rejected_records` rather than dropped silently.
4. **Category Standardization (`cleaner.py`)**: Inconsistent category labels (`"elec."`, `"ELECTRONICS"`, `"home & kitchen"`, `"beauty"`) are normalized deterministically using a Spark `F.create_map` lookup expression backed by `CATEGORY_STANDARDIZATION_MAP`.

---

## 4. DataFrame Transformations & Business Rules

In `src/transformations/integrator.py`, `cleaned_orders` is inner-joined via `F.broadcast(...)` with `cleaned_customers` and `cleaned_products`, deriving:

- `gross_revenue = ROUND(unit_price * quantity, 2)`
- `discount_amount = ROUND(gross_revenue * (discount_pct / 100.0), 2)`
- `net_revenue = ROUND(gross_revenue - discount_amount, 2)`
- `total_cost = ROUND(cost_price * quantity, 2)`
- `profit = ROUND(net_revenue - total_cost, 2)`
- `profit_margin = ROUND((profit / net_revenue) * 100.0, 2)` (when `net_revenue > 0`, else `0.0`)
- `order_month = DATE_FORMAT(order_date, 'yyyy-MM')` and `order_year = YEAR(order_date)`
- `is_realized = order_status NOT IN ('Cancelled', 'Returned')` — Revenue/profit KPIs aggregate realized orders while `order_status_distribution` and `return_cancellation_rate_pct` track cancellations and returns.

---

## 5. Spark SQL Design

`src/analytics/sql_analytics.py` registers three temporary views (`enriched_orders`, `cleaned_customers`, `cleaned_products`) and parses named query blocks (`-- name: <query>`) from `sql/business_queries.sql`:

- `monthly_revenue`
- `category_performance`
- `regional_performance`
- `top_selling_products`
- `customer_spending`
- `profit_analysis`

Keeping SQL decoupled in `.sql` makes queries auditable by DBAs and data analysts without touching Python orchestration code.

---

## 6. Window Functions Explained

| Function | Partition / Order | Purpose |
|---|---|---|
| `ROW_NUMBER()` (cleaning) | `PARTITION BY <id> ORDER BY _parsed_date ASC` | Retains the first occurrence of each entity ID and isolates duplicates into `rejected_records`. |
| `DENSE_RANK()` | `PARTITION BY category ORDER BY net_revenue DESC` | Ranks products within each category without skipping ranks on ties. |
| `RANK()` | `PARTITION BY region ORDER BY total_spend DESC` | Ranks top-spending customers within each geographic region. |
| `ROW_NUMBER()` (recency) | `PARTITION BY customer_id ORDER BY order_date DESC, order_id DESC` | Isolates each customer's single most recent order (`row_number = 1`). |
| `SUM() OVER (...)` | `ORDER BY order_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` | Computes running cumulative monthly revenue over time. |
| `LAG(net_revenue, 1)` | `ORDER BY order_month` | Retrieves prior month's revenue to calculate Month-over-Month (MoM) dollar delta and `%` growth. |

---

## 7. Dashboard Architecture

- **Framework:** Dash (built on Flask) + Dash Bootstrap Components + Plotly Express/Graph Objects.
- **Separation of Concerns:**
  - `dashboard/data_loader.py` reads exported Parquet/CSV artifacts and performs fast in-memory filtering for interactive controls.
  - `dashboard/layouts/pages.py` contains pure page-rendering functions for all 8 BI views.
  - `dashboard/callbacks/handlers.py` connects sidebar navigation, date-range picker, category/region multi-selects, product search, refresh button, and CSV export (`dcc.Download`).
