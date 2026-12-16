"""Data loader for the Dash dashboard reading actual PySpark pipeline outputs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd

from src.utils.config import (
    CSV_OUTPUT_DIR,
    LOGS_DIR,
    PARQUET_OUTPUT_DIR,
    QUALITY_OUTPUT_DIR,
    REPORTS_OUTPUT_DIR,
)


def _read_table(name: str) -> pd.DataFrame:
    """Load an exported dataset from Parquet (preferred) or CSV fallback."""
    parquet_file = PARQUET_OUTPUT_DIR / f"{name}.parquet"
    csv_file = CSV_OUTPUT_DIR / f"{name}.csv"
    if parquet_file.exists():
        try:
            return pd.read_parquet(parquet_file)
        except Exception:
            pass
    if csv_file.exists():
        return pd.read_csv(csv_file)
    return pd.DataFrame()


def _read_json(path: Path) -> Dict[str, Any]:
    if path.exists():
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    return {}


def is_pipeline_ready() -> bool:
    """Check whether required pipeline outputs exist on disk."""
    has_enriched = (
        (PARQUET_OUTPUT_DIR / "enriched_orders.parquet").exists()
        or (CSV_OUTPUT_DIR / "enriched_orders.csv").exists()
    )
    required = [
        QUALITY_OUTPUT_DIR / "data_quality_report.json",
        REPORTS_OUTPUT_DIR / "execution_metrics.json",
    ]
    return has_enriched and all(p.exists() for p in required)


def load_dashboard_bundle() -> Dict[str, Any]:
    """Load all exported PySpark datasets, quality metrics, execution logs, and reports."""
    if not is_pipeline_ready():
        return {"ready": False}

    enriched = _read_table("enriched_orders")
    if not enriched.empty and "order_date" in enriched.columns:
        enriched["order_date"] = pd.to_datetime(enriched["order_date"])

    log_file = LOGS_DIR / "pipeline_execution.log"
    log_tail = ""
    if log_file.exists():
        lines = log_file.read_text(encoding="utf-8", errors="replace").splitlines()
        log_tail = "\n".join(lines[-80:])

    return {
        "ready": True,
        "enriched_orders": enriched,
        "cleaned_customers": _read_table("cleaned_customers"),
        "cleaned_products": _read_table("cleaned_products"),
        "rejected_records": _read_table("rejected_records"),
        "monthly_revenue": _read_table("monthly_revenue"),
        "monthly_growth": _read_table("monthly_growth"),
        "category_revenue": _read_table("category_revenue"),
        "region_revenue": _read_table("region_revenue"),
        "city_revenue": _read_table("city_revenue"),
        "product_rankings": _read_table("product_rankings"),
        "customer_rankings": _read_table("customer_rankings"),
        "customer_segments": _read_table("customer_segments"),
        "inventory_alerts": _read_table("inventory_alerts"),
        "quality_summary": _read_json(QUALITY_OUTPUT_DIR / "data_quality_report.json"),
        "execution_metrics": _read_json(REPORTS_OUTPUT_DIR / "execution_metrics.json"),
        "business_report": _read_json(REPORTS_OUTPUT_DIR / "business_report.json"),
        "logs": log_tail,
    }


def filter_enriched_orders(
    enriched: pd.DataFrame,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    categories: Optional[list[str]] = None,
    regions: Optional[list[str]] = None,
    search_text: Optional[str] = None,
) -> pd.DataFrame:
    """Apply interactive dashboard filters to enriched_orders DataFrame."""
    if enriched.empty:
        return enriched

    df = enriched.copy()
    if start_date:
        df = df[df["order_date"] >= pd.to_datetime(start_date)]
    if end_date:
        df = df[df["order_date"] <= pd.to_datetime(end_date)]
    if categories:
        df = df[df["category"].isin(categories)]
    if regions:
        df = df[df["region"].isin(regions)]
    if search_text and search_text.strip():
        needle = search_text.strip().lower()
        df = df[
            df["product_name"].str.lower().str.contains(needle, na=False)
            | df["product_id"].str.lower().str.contains(needle, na=False)
        ]
    return df
