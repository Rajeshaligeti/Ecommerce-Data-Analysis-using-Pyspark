"""Output exporters for CSV, Parquet, Data Quality Reports, and Automated Business Reports."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict

import pandas as pd
from pyspark.sql import DataFrame

from src.utils.config import (
    CSV_OUTPUT_DIR,
    PARQUET_OUTPUT_DIR,
    PROCESSED_DATA_DIR,
    QUALITY_OUTPUT_DIR,
    REPORTS_OUTPUT_DIR,
    ensure_directories,
)
from src.utils.logger import get_logger


def _write_spark_with_fallback(df: DataFrame, csv_path: Path, parquet_path: Path) -> Dict[str, str]:
    """Write DataFrame to CSV and Parquet, with graceful fallbacks on Windows."""
    logger = get_logger("exporter")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    parquet_status = "spark_native"
    csv_status = "spark_native"

    # 1. Try Spark native Parquet write (works on Linux/Mac or Windows with HADOOP_HOME/winutils.exe)
    try:
        spark_parquet_dir = parquet_path.with_suffix(".spark_parquet")
        df.coalesce(1).write.mode("overwrite").parquet(str(spark_parquet_dir))
        part_files = list(spark_parquet_dir.glob("part-*.parquet"))
        if part_files:
            import shutil
            shutil.copy2(part_files[0], parquet_path)
            shutil.rmtree(spark_parquet_dir, ignore_errors=True)
        else:
            raise RuntimeError("No Parquet part file written by Spark")
    except Exception as spark_exc:
        # 2. Fallback to PyArrow / FastParquet via Pandas (if allowed by OS security policy)
        pdf = df.toPandas()
        parquet_written = False
        for engine in ("pyarrow", "fastparquet"):
            try:
                pdf.to_parquet(parquet_path, index=False, engine=engine)
                parquet_status = f"pandas_{engine}"
                parquet_written = True
                break
            except Exception:
                continue
        if not parquet_written:
            parquet_status = f"skipped ({type(spark_exc).__name__}; pyarrow/fastparquet blocked or unavailable)"
            logger.warning(
                "Parquet write skipped for %s (Spark requires HADOOP_HOME/winutils.exe on Windows and local PyArrow/FastParquet DLLs are unavailable/blocked).",
                parquet_path.name,
            )
        pdf.to_csv(csv_path, index=False)
        csv_status = "pandas_csv"
        return {"csv_status": csv_status, "parquet_status": parquet_status}

    try:
        spark_csv_dir = csv_path.with_suffix(".spark_csv")
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(str(spark_csv_dir))
        part_csvs = list(spark_csv_dir.glob("part-*.csv"))
        if part_csvs:
            import shutil
            shutil.copy2(part_csvs[0], csv_path)
            shutil.rmtree(spark_csv_dir, ignore_errors=True)
        else:
            df.toPandas().to_csv(csv_path, index=False)
            csv_status = "pandas_csv"
    except Exception:
        df.toPandas().to_csv(csv_path, index=False)
        csv_status = "pandas_csv"

    return {"csv_status": csv_status, "parquet_status": parquet_status}


def export_datasets(tables: Dict[str, DataFrame]) -> Dict[str, Dict[str, str]]:
    """Export all analytical and cleaned DataFrames to CSV and Parquet."""
    ensure_directories()
    logger = get_logger("exporter")
    manifest: Dict[str, Dict[str, str]] = {}

    for name, df in tables.items():
        csv_file = CSV_OUTPUT_DIR / f"{name}.csv"
        parquet_file = PARQUET_OUTPUT_DIR / f"{name}.parquet"
        write_info = _write_spark_with_fallback(df, csv_file, parquet_file)

        # Also mirror cleaned/enriched datasets to data/processed/
        if name in {"cleaned_customers", "cleaned_products", "cleaned_orders", "enriched_orders"}:
            import shutil
            if parquet_file.exists():
                shutil.copy2(parquet_file, PROCESSED_DATA_DIR / f"{name}.parquet")
            if csv_file.exists():
                shutil.copy2(csv_file, PROCESSED_DATA_DIR / f"{name}.csv")

        manifest[name] = {
            "csv": str(csv_file),
            "parquet": str(parquet_file) if parquet_file.exists() else "NOT_WRITTEN_ON_THIS_HOST",
            "csv_status": write_info["csv_status"],
            "parquet_status": write_info["parquet_status"],
            "row_count": str(df.count()),
        }
        logger.info("Exported '%s' -> CSV (%s) | Parquet (%s)", name, write_info["csv_status"], write_info["parquet_status"])

    return manifest


def export_quality_report(quality_summary: Dict[str, Any]) -> Dict[str, str]:
    """Export data-quality monitoring summary as JSON and CSV."""
    ensure_directories()
    json_path = QUALITY_OUTPUT_DIR / "data_quality_report.json"
    csv_path = QUALITY_OUTPUT_DIR / "data_quality_summary.csv"
    breakdown_csv = QUALITY_OUTPUT_DIR / "rejection_reasons_breakdown.csv"

    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump(quality_summary, fh, indent=2)

    flat_rows = []
    for ds_name, stats in quality_summary.get("by_dataset", {}).items():
        flat_rows.append({"dataset": ds_name, **stats})
    flat_rows.append({
        "dataset": "OVERALL",
        "input_records": quality_summary["total_input_records"],
        "valid_records": quality_summary["valid_records"],
        "rejected_records": quality_summary["rejected_records"],
        "duplicate_count": quality_summary["duplicate_count"],
        "missing_value_count": quality_summary["missing_value_count"],
        "foreign_key_violations": quality_summary["foreign_key_violations"],
        "data_quality_percentage": quality_summary["data_quality_percentage"],
    })
    pd.DataFrame(flat_rows).to_csv(csv_path, index=False)

    breakdown = quality_summary.get("rejection_reason_breakdown", [])
    pd.DataFrame(breakdown).to_csv(breakdown_csv, index=False)

    return {
        "quality_json": str(json_path),
        "quality_csv": str(csv_path),
        "breakdown_csv": str(breakdown_csv),
    }


def export_business_report(
    kpis: Dict[str, Any],
    quality_summary: Dict[str, Any],
    execution_metrics: Dict[str, Any],
    tables: Dict[str, DataFrame],
) -> Dict[str, str]:
    """Generate automated executive business report in JSON and polished HTML formats."""
    ensure_directories()

    monthly_top = tables["monthly_growth"].toPandas().tail(6).to_dict(orient="records")
    cat_perf = tables["category_revenue"].toPandas().to_dict(orient="records")
    reg_perf = tables["region_revenue"].toPandas().to_dict(orient="records")
    top_prods = tables["top_10_products"].toPandas().to_dict(orient="records")
    seg_summary = (
        tables["customer_segments"]
        .groupBy("customer_segment")
        .count()
        .toPandas()
        .to_dict(orient="records")
    )
    low_stock_count = tables["inventory_alerts"].filter("needs_reorder = true").count()

    report_payload = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "kpis": kpis,
        "revenue_trends_recent_6m": monthly_top,
        "category_performance": cat_perf,
        "regional_performance": reg_perf,
        "top_10_products": top_prods,
        "customer_segment_counts": seg_summary,
        "inventory_reorder_alert_count": low_stock_count,
        "data_quality_observations": quality_summary,
        "pipeline_execution": execution_metrics,
    }

    json_path = REPORTS_OUTPUT_DIR / "business_report.json"
    html_path = REPORTS_OUTPUT_DIR / "business_report.html"

    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump(report_payload, fh, indent=2, default=str)

    def _rows_html(records: list[dict], cols: list[str]) -> str:
        body = ""
        for r in records:
            tds = "".join(f"<td>{r.get(c, '')}</td>" for c in cols)
            body += f"<tr>{tds}</tr>"
        return body

    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>E-Commerce PySpark Executive Business Report</title>
  <style>
    body {{ font-family: 'Segoe UI', Tahoma, sans-serif; margin: 32px; background: #f4f6f9; color: #1e293b; }}
    .container {{ max-width: 1100px; margin: auto; background: #fff; padding: 32px; border-radius: 12px; box-shadow: 0 4px 18px rgba(0,0,0,0.06); }}
    h1 {{ color: #0f172a; border-bottom: 3px solid #2563eb; padding-bottom: 10px; }}
    h2 {{ color: #1e40af; margin-top: 28px; }}
    .kpi-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin: 20px 0; }}
    .kpi-card {{ background: #f8fafc; border: 1px solid #e2e8f0; border-left: 4px solid #2563eb; padding: 14px; border-radius: 8px; }}
    .kpi-label {{ font-size: 12px; color: #64748b; text-transform: uppercase; }}
    .kpi-value {{ font-size: 22px; font-weight: 700; margin-top: 4px; color: #0f172a; }}
    table {{ width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 14px; }}
    th, td {{ border: 1px solid #e2e8f0; padding: 8px 10px; text-align: left; }}
    th {{ background: #eff6ff; color: #1e3a8a; }}
    .badge {{ display: inline-block; padding: 4px 10px; border-radius: 12px; background: #dcfce7; color: #166534; font-weight: 600; font-size: 13px; }}
  </style>
</head>
<body>
  <div class="container">
    <h1>E-Commerce PySpark Analytics — Executive Business Report</h1>
    <p>Generated at: <strong>{report_payload['generated_at']}</strong> |
       Pipeline Duration: <strong>{execution_metrics.get('duration_seconds', 0):.2f}s</strong> |
       Data Quality Score: <span class="badge">{quality_summary['data_quality_percentage']}%</span></p>

    <div class="kpi-grid">
      <div class="kpi-card"><div class="kpi-label">Total Net Revenue</div><div class="kpi-value">${kpis['total_revenue']:,.2f}</div></div>
      <div class="kpi-card"><div class="kpi-label">Total Profit</div><div class="kpi-value">${kpis['total_profit']:,.2f}</div></div>
      <div class="kpi-card"><div class="kpi-label">Average Order Value</div><div class="kpi-value">${kpis['average_order_value']:,.2f}</div></div>
      <div class="kpi-card"><div class="kpi-label">Profit Margin</div><div class="kpi-value">{kpis['profit_margin_pct']}%</div></div>
      <div class="kpi-card"><div class="kpi-label">Total Orders</div><div class="kpi-value">{kpis['total_orders']:,}</div></div>
      <div class="kpi-card"><div class="kpi-label">Active Customers</div><div class="kpi-value">{kpis['total_customers']:,}</div></div>
      <div class="kpi-card"><div class="kpi-label">Best Category</div><div class="kpi-value">{kpis['best_performing_category']}</div></div>
      <div class="kpi-card"><div class="kpi-label">Best Region</div><div class="kpi-value">{kpis['best_performing_region']}</div></div>
    </div>

    <h2>Category Performance</h2>
    <table>
      <thead><tr><th>Category</th><th>Orders</th><th>Units Sold</th><th>Net Revenue ($)</th><th>Profit ($)</th><th>Margin (%)</th></tr></thead>
      <tbody>{_rows_html(cat_perf, ['category', 'total_orders', 'total_units_sold', 'net_revenue', 'total_profit', 'profit_margin_pct'])}</tbody>
    </table>

    <h2>Regional Performance</h2>
    <table>
      <thead><tr><th>Region</th><th>Active Customers</th><th>Orders</th><th>Net Revenue ($)</th><th>Profit ($)</th><th>AOV ($)</th></tr></thead>
      <tbody>{_rows_html(reg_perf, ['region', 'active_customers', 'total_orders', 'net_revenue', 'total_profit', 'avg_order_value'])}</tbody>
    </table>

    <h2>Top 10 Best-Selling Products</h2>
    <table>
      <thead><tr><th>Product ID</th><th>Product Name</th><th>Category</th><th>Units Sold</th><th>Net Revenue ($)</th><th>Profit ($)</th></tr></thead>
      <tbody>{_rows_html(top_prods, ['product_id', 'product_name', 'category', 'total_units_sold', 'net_revenue', 'total_profit'])}</tbody>
    </table>

    <h2>Customer Segmentation & Inventory Observations</h2>
    <ul>
      <li><strong>Highest-Selling Product:</strong> {kpis['highest_selling_product']}</li>
      <li><strong>Return / Cancellation Rate:</strong> {kpis['return_cancellation_rate_pct']}%</li>
      <li><strong>Products Needing Reorder (Stock &le; 15):</strong> {low_stock_count}</li>
      <li><strong>Customer Segments:</strong> {', '.join(f"{s['customer_segment']}: {s['count']}" for s in seg_summary)}</li>
    </ul>

    <h2>Data Quality Summary</h2>
    <ul>
      <li><strong>Total Input Records:</strong> {quality_summary['total_input_records']:,}</li>
      <li><strong>Valid Records Retained:</strong> {quality_summary['valid_records']:,}</li>
      <li><strong>Rejected Records Isolated:</strong> {quality_summary['rejected_records']:,}</li>
      <li><strong>Duplicate Records Removed:</strong> {quality_summary['duplicate_count']:,}</li>
      <li><strong>Foreign Key Violations:</strong> {quality_summary['foreign_key_violations']:,}</li>
    </ul>
  </div>
</body>
</html>
"""
    html_path.write_text(html_content, encoding="utf-8")

    return {"report_json": str(json_path), "report_html": str(html_path)}


def export_execution_metrics(execution_metrics: Dict[str, Any]) -> str:
    """Persist pipeline execution monitoring metadata to output/reports/execution_metrics.json."""
    ensure_directories()
    metrics_path = REPORTS_OUTPUT_DIR / "execution_metrics.json"
    with open(metrics_path, "w", encoding="utf-8") as fh:
        json.dump(execution_metrics, fh, indent=2, default=str)
    return str(metrics_path)
