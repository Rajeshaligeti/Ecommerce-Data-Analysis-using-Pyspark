"""Comprehensive Pytest suite covering ingestion, cleaning, transformations, SQL, windows, and edge cases."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence, Tuple

import pandas as pd
import pytest

from src.analytics.df_analytics import (
    compute_category_revenue,
    compute_customer_rankings,
    compute_customer_segments,
    compute_inventory_alerts,
    compute_latest_customer_orders,
    compute_monthly_growth,
    compute_monthly_revenue,
    compute_product_rankings,
)
from src.analytics.sql_analytics import run_spark_sql_analytics
from src.cleaning.cleaner import (
    clean_customers,
    clean_orders,
    clean_products,
    run_cleaning_pipeline,
)
from src.ingestion.loader import (
    CUSTOMERS_RAW_SCHEMA,
    DataIngestionError,
    ORDERS_RAW_SCHEMA,
    PRODUCTS_RAW_SCHEMA,
    load_dataset,
)
from src.transformations.integrator import build_enriched_orders
from src.utils.spark_session import create_spark_session


@pytest.fixture(scope="session")
def spark():
    """Shared local SparkSession across tests for speed."""
    session = create_spark_session(app_name="EcommercePytest", master="local[2]", shuffle_partitions=2)
    yield session
    session.stop()


def _df_from_rows(spark, tmp_path: Path, filename: str, rows: Sequence[Tuple], schema):
    """Create a Spark DataFrame via JSONL file (pure JVM reader, fast and Windows-safe)."""
    path = tmp_path / filename
    col_names = [f.name for f in schema.fields]
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(dict(zip(col_names, row))) + "\n")
    return spark.read.schema(schema).json(str(path))


def _sample_customers_df(spark, tmp_path: Path):
    rows = [
        ("C1", "Alice", "a@test.com", 28, "Female", "Bengaluru", "Karnataka", "South", "2024-01-10"),
        ("C2", "Bob", "b@test.com", 35, "Male", "Mumbai", "Maharashtra", "West", "2024-02-15"),
    ]
    return _df_from_rows(spark, tmp_path, "sample_customers.json", rows, CUSTOMERS_RAW_SCHEMA)


def _sample_products_df(spark, tmp_path: Path):
    rows = [
        ("P1", "Headphones", "elec.", "Audio", 100.0, 60.0, 0, "Apex"),
        ("P2", "Coffee Mug", "home & kitchen", "Cookware", 50.0, 20.0, 10, "Nova"),
        ("P3", "Running Shoes", "Fashion", "Footwear", 200.0, 120.0, 50, "Zenith"),
    ]
    return _df_from_rows(spark, tmp_path, "sample_products.json", rows, PRODUCTS_RAW_SCHEMA)


def test_valid_data_ingestion_csv_and_json(spark, tmp_path: Path):
    cust_csv = tmp_path / "customers.csv"
    pd.DataFrame([{
        "customer_id": "C1", "customer_name": "Alice", "email": "a@test.com",
        "age": 28, "gender": "Female", "city": "Bengaluru", "state": "Karnataka",
        "region": "South", "signup_date": "2024-01-10",
    }]).to_csv(cust_csv, index=False)

    df_csv = load_dataset(spark, cust_csv, "customers", file_format="csv")
    assert df_csv.count() == 1

    cust_json = tmp_path / "customers.json"
    cust_json.write_text(
        '{"customer_id":"C1","customer_name":"Alice","email":"a@test.com","age":28,"gender":"Female","city":"Bengaluru","state":"Karnataka","region":"South","signup_date":"2024-01-10"}\n',
        encoding="utf-8",
    )
    df_json = load_dataset(spark, cust_json, "customers", file_format="json")
    assert df_json.count() == 1


def test_invalid_schema_handling(spark, tmp_path: Path):
    bad_csv = tmp_path / "customers.csv"
    pd.DataFrame([{"wrong_col": "123"}]).to_csv(bad_csv, index=False)
    with pytest.raises(DataIngestionError):
        load_dataset(spark, bad_csv, "customers", file_format="csv")

    with pytest.raises(DataIngestionError):
        load_dataset(spark, tmp_path / "missing.csv", "customers", file_format="csv")


def test_duplicate_removal_and_missing_value_handling(spark, tmp_path: Path):
    rows = [
        ("C1", None, None, None, None, None, "Karnataka", "South", "2024-01-10"),
        ("C1", "Alice Dup", "a@test.com", 28, "Female", "Bengaluru", "Karnataka", "South", "2024-01-11"),
    ]
    raw_df = _df_from_rows(spark, tmp_path, "dup_customers.json", rows, CUSTOMERS_RAW_SCHEMA)
    cleaned, rejected, stats = clean_customers(raw_df)

    assert cleaned.count() == 1
    assert stats["duplicate_count"] == 1
    assert stats["missing_value_count"] > 0
    row = cleaned.collect()[0]
    assert row["customer_name"] == "Unknown Customer"
    assert row["city"] == "Unknown"
    assert rejected.filter("rejection_reason = 'Duplicate customer_id'").count() == 1


def test_invalid_date_negative_qty_discount_and_fk_rejections(spark, tmp_path: Path):
    custs = clean_customers(_sample_customers_df(spark, tmp_path))[0]
    prods = clean_products(_sample_products_df(spark, tmp_path))[0]

    orders_rows = [
        ("O1", "C1", "P1", "2025-01-15", 2, 10.0, "UPI", "Completed", "Delivered"),      # valid
        ("O2", "C1", "P1", "2025-13-45", 1, 0.0, "UPI", "Completed", "Delivered"),       # bad date
        ("O3", "C1", "P1", "2025-02-10", -3, 0.0, "UPI", "Completed", "Delivered"),      # negative qty
        ("O4", "C1", "P1", "2025-02-10", 1, 120.0, "UPI", "Completed", "Delivered"),     # bad discount > 80
        ("O5", "C999", "P1", "2025-02-10", 1, 0.0, "UPI", "Completed", "Delivered"),     # unknown customer
        ("O6", "C1", "P999", "2025-02-10", 1, 0.0, "UPI", "Completed", "Delivered"),     # unknown product
    ]
    orders_raw = _df_from_rows(spark, tmp_path, "bad_orders.json", orders_rows, ORDERS_RAW_SCHEMA)
    cleaned_ord, rejected_ord, stats = clean_orders(orders_raw, custs, prods)

    assert cleaned_ord.count() == 1
    assert stats["foreign_key_violations"] == 2
    reasons = {r["record_id"]: r["rejection_reason"] for r in rejected_ord.collect()}
    assert "Invalid or missing order_date" in reasons["O2"]
    assert "Invalid or non-positive quantity" in reasons["O3"]
    assert "Invalid discount_pct" in reasons["O4"]
    assert "Unknown customer_id" in reasons["O5"]
    assert "Unknown product_id" in reasons["O6"]


def test_revenue_and_profit_calculations(spark, tmp_path: Path):
    custs = clean_customers(_sample_customers_df(spark, tmp_path))[0]
    prods = clean_products(_sample_products_df(spark, tmp_path))[0]
    orders = clean_orders(
        _df_from_rows(
            spark,
            tmp_path,
            "rev_orders.json",
            [("O1", "C1", "P1", "2025-01-15", 2, 10.0, "UPI", "Completed", "Delivered")],
            ORDERS_RAW_SCHEMA,
        ),
        custs,
        prods,
    )[0]

    enriched = build_enriched_orders(orders, custs, prods)
    row = enriched.collect()[0]
    # P1: unit_price=100, cost_price=60, qty=2, discount=10%
    # gross=200, discount=20, net=180, total_cost=120, profit=60, margin=33.33%
    assert row["gross_revenue"] == 200.0
    assert row["discount_amount"] == 20.0
    assert row["net_revenue"] == 180.0
    assert row["profit"] == 60.0
    assert row["profit_margin"] == 33.33
    assert row["category"] == "Electronics"  # standardized from "elec."


def test_aggregations_windows_sql_consistency_segmentation_and_inventory(spark, tmp_path: Path):
    custs = clean_customers(_sample_customers_df(spark, tmp_path))[0]
    prods = clean_products(_sample_products_df(spark, tmp_path))[0]
    orders_rows = [
        ("O1", "C1", "P1", "2025-01-10", 5, 0.0, "UPI", "Completed", "Delivered"),   # 500 rev
        ("O2", "C1", "P3", "2025-02-12", 6, 0.0, "UPI", "Completed", "Delivered"),   # 1200 rev -> C1 total 1700 (High Value)
        ("O3", "C2", "P2", "2025-02-20", 2, 0.0, "Card", "Completed", "Delivered"),  # 100 rev -> C2 total 100 (Occasional)
    ]
    orders = clean_orders(
        _df_from_rows(spark, tmp_path, "agg_orders.json", orders_rows, ORDERS_RAW_SCHEMA),
        custs,
        prods,
    )[0]
    enriched = build_enriched_orders(orders, custs, prods)

    # Monthly & category aggregation
    monthly = compute_monthly_revenue(enriched)
    monthly_map = {r["order_month"]: r["net_revenue"] for r in monthly.collect()}
    assert monthly_map["2025-01"] == 500.0
    assert monthly_map["2025-02"] == 1300.0

    cat_df = compute_category_revenue(enriched)
    cat_map = {r["category"]: r["net_revenue"] for r in cat_df.collect()}
    assert cat_map["Fashion"] == 1200.0
    assert cat_map["Electronics"] == 500.0
    assert cat_map["Home & Kitchen"] == 100.0

    # Window functions: DENSE_RANK, RANK, ROW_NUMBER, cumulative sum, LAG
    prod_ranks = compute_product_rankings(enriched).collect()
    assert all(r["category_dense_rank"] == 1 for r in prod_ranks)

    cust_ranks = {r["customer_id"]: r["region_rank"] for r in compute_customer_rankings(enriched).collect()}
    assert cust_ranks["C1"] == 1
    assert cust_ranks["C2"] == 1

    latest = {r["customer_id"]: r["order_id"] for r in compute_latest_customer_orders(enriched).collect()}
    assert latest["C1"] == "O2"

    growth = compute_monthly_growth(monthly).collect()
    assert growth[0]["running_cumulative_revenue"] == 500.0
    assert growth[1]["running_cumulative_revenue"] == 1800.0
    assert growth[1]["mom_revenue_change"] == 800.0
    assert growth[1]["mom_growth_pct"] == 160.0

    # SQL vs DataFrame consistency
    sql_res = run_spark_sql_analytics(spark, enriched, custs, prods)
    sql_monthly = {r["order_month"]: r["net_revenue"] for r in sql_res["monthly_revenue"].collect()}
    assert sql_monthly == monthly_map

    sql_cat = {r["category"]: r["net_revenue"] for r in sql_res["category_performance"].collect()}
    assert sql_cat == cat_map

    # Customer segmentation
    segments = {
        r["customer_id"]: r["customer_segment"]
        for r in compute_customer_segments(compute_customer_rankings(enriched)).collect()
    }
    assert segments["C1"] == "High Value"
    assert segments["C2"] == "Occasional"

    # Inventory alerts
    inv = {r["product_id"]: r["stock_alert_status"] for r in compute_inventory_alerts(prods, enriched).collect()}
    assert inv["P1"] == "Out of Stock"
    assert inv["P2"] == "Low Stock"
    assert inv["P3"] == "Healthy"


def test_empty_dataset_handling(spark, tmp_path: Path):
    empty_cust = _df_from_rows(spark, tmp_path, "empty_cust.json", [], CUSTOMERS_RAW_SCHEMA)
    empty_prod = _df_from_rows(spark, tmp_path, "empty_prod.json", [], PRODUCTS_RAW_SCHEMA)
    empty_ord = _df_from_rows(spark, tmp_path, "empty_ord.json", [], ORDERS_RAW_SCHEMA)

    res = run_cleaning_pipeline(
        spark,
        {"customers": empty_cust, "products": empty_prod, "orders": empty_ord},
    )
    assert res.customers.count() == 0
    assert res.products.count() == 0
    assert res.orders.count() == 0
    assert res.quality_summary["total_input_records"] == 0
    assert res.quality_summary["data_quality_percentage"] == 0.0
