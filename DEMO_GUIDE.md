# HCL Placement Capstone — 5–7 Minute Demo Script (`DEMO_GUIDE.md`)

## Minute 0:00 – 1:00 | Problem Statement & Architecture
- **Pitch:** "I built an end-to-end Large-Scale E-Commerce Data Analytics Platform using **PySpark 3.5**, **Spark SQL**, **Parquet**, and an interactive **Plotly Dash** BI dashboard (without Streamlit)."
- Show the clean project layout (`src/ingestion`, `src/cleaning`, `src/transformations`, `src/analytics`, `sql/`, `dashboard/`, `tests/`).

## Minute 1:00 – 2:00 | Deterministic Synthetic Data & Quality Anomalies
- Run or reference `python generate_data.py`.
- Explain that we generate **1,100+ customers**, **120+ products**, and **11,500+ orders** with deterministic seeds (`seed=42`), plus deliberate dirty data: duplicates, invalid dates (`2025-02-30`), negative quantities, >80% discounts, orphaned foreign keys, and messy category names (`elec.`, `home & kitchen`).

## Minute 2:00 – 3:30 | Running the PySpark Pipeline
- Run `python main.py` live in terminal.
- Point out the stages logged in `logs/pipeline_execution.log`:
  1. Explicit schema ingestion (`StructType`).
  2. Cleaning + rejection tracking (`rejected_records` audit trail — zero silent drops!).
  3. Broadcast joins (`enriched_orders`) deriving gross/net revenue, discount, COGS, profit, and margin.
  4. Window functions (`DENSE_RANK`, `RANK`, `ROW_NUMBER`, cumulative running revenue, `LAG` MoM growth) and external `sql/business_queries.sql`.
  5. Dual CSV + Parquet exports + HTML/JSON executive report.

## Minute 3:30 – 5:30 | Interactive Dash BI Dashboard Walkthrough
- Launch `python dashboard/app.py` and open `http://127.0.0.1:8050`.
- Walk through:
  - **Overview:** 6 KPI cards + Monthly trend + Category/Region/Top 10 products + interactive Date/Category/Region/Search filters & **Export CSV**.
  - **Sales Analytics:** MoM growth % powered by Spark `LAG` window function.
  - **Product & Customer Analytics:** Category `DENSE_RANK` rankings and explainable rule-based Customer Segmentation (`High Value`, `Regular`, `Occasional`).
  - **Inventory Intelligence:** Out-of-stock and low-stock reorder alerts.
  - **Data Quality & Pipeline Monitoring:** Data Quality Score, rejection reason chart, stage statuses, and live pipeline logs.

## Minute 5:30 – 6:30 | Testing & Closing
- Run `python -m pytest -v` to show all 7+ unit & integration test suites passing (schema errors, FK checks, revenue/profit math, SQL-DataFrame parity, window functions, empty datasets).
- Summarize business impact: reliable data quality governance + fast Spark analytical storage + executive self-service BI.
