"""PySpark integration: join orders, customers, and products and derive financial metrics."""

from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_enriched_orders(
    cleaned_orders: DataFrame,
    cleaned_customers: DataFrame,
    cleaned_products: DataFrame,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    year: Optional[int] = None,
    month: Optional[str] = None,
) -> DataFrame:
    """Join orders with customers & products and calculate revenue, profit, and date dimensions.

    Business Rules:
    - gross_revenue = ROUND(unit_price * quantity, 2)
    - discount_amount = ROUND(gross_revenue * (discount_pct / 100.0), 2)
    - net_revenue = ROUND(gross_revenue - discount_amount, 2)
    - total_cost = ROUND(cost_price * quantity, 2)
    - profit = ROUND(net_revenue - total_cost, 2)
    - profit_margin = ROUND((profit / net_revenue) * 100, 2) when net_revenue > 0 else 0.0
    - order_month = yyyy-MM, order_year = yyyy
    """
    cust_cols = cleaned_customers.select(
        "customer_id",
        "customer_name",
        "gender",
        "age",
        "city",
        "state",
        "region",
        "signup_date",
    )
    prod_cols = cleaned_products.select(
        "product_id",
        "product_name",
        "category",
        "subcategory",
        "unit_price",
        "cost_price",
        "stock_quantity",
        "supplier",
    )

    joined = (
        cleaned_orders.join(F.broadcast(cust_cols), on="customer_id", how="inner")
        .join(F.broadcast(prod_cols), on="product_id", how="inner")
    )

    enriched = (
        joined.withColumn("gross_revenue", F.round(F.col("unit_price") * F.col("quantity"), 2))
        .withColumn(
            "discount_amount",
            F.round(F.col("gross_revenue") * (F.col("discount_pct") / F.lit(100.0)), 2),
        )
        .withColumn("net_revenue", F.round(F.col("gross_revenue") - F.col("discount_amount"), 2))
        .withColumn("total_cost", F.round(F.col("cost_price") * F.col("quantity"), 2))
        .withColumn("profit", F.round(F.col("net_revenue") - F.col("total_cost"), 2))
        .withColumn(
            "profit_margin",
            F.when(F.col("net_revenue") > 0, F.round((F.col("profit") / F.col("net_revenue")) * 100.0, 2))
            .otherwise(F.lit(0.0)),
        )
        .withColumn("order_month", F.date_format(F.col("order_date"), "yyyy-MM"))
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn(
            "is_realized",
            ~F.col("order_status").isin("Cancelled", "Returned"),
        )
    )

    return apply_date_filter(enriched, start_date=start_date, end_date=end_date, year=year, month=month)


def apply_date_filter(
    df: DataFrame,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    year: Optional[int] = None,
    month: Optional[str] = None,
) -> DataFrame:
    """Filter an order DataFrame by date range, year, or specific YYYY-MM month."""
    filtered = df
    if start_date:
        filtered = filtered.filter(F.col("order_date") >= F.to_date(F.lit(start_date), "yyyy-MM-dd"))
    if end_date:
        filtered = filtered.filter(F.col("order_date") <= F.to_date(F.lit(end_date), "yyyy-MM-dd"))
    if year is not None:
        filtered = filtered.filter(F.col("order_year") == int(year))
    if month:
        filtered = filtered.filter(F.col("order_month") == month)
    return filtered
