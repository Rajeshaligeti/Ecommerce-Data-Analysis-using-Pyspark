"""PySpark DataFrame analytics, window functions, customer segmentation, and inventory intelligence."""

from __future__ import annotations

from typing import Any, Dict

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.utils.config import (
    HIGH_VALUE_MIN_ORDERS,
    HIGH_VALUE_MIN_SPEND,
    LOW_STOCK_THRESHOLD,
    OUT_OF_STOCK_THRESHOLD,
    REGULAR_MIN_ORDERS,
    REGULAR_MIN_SPEND,
)
from src.utils.logger import get_logger


def compute_business_kpis(
    enriched_orders: DataFrame,
    cleaned_customers: DataFrame,
    cleaned_products: DataFrame,
) -> Dict[str, Any]:
    """Compute core executive KPIs and top-performing dimensions using PySpark."""
    total_all_orders = enriched_orders.count()
    returned_cancelled_count = enriched_orders.filter(~F.col("is_realized")).count()
    return_cancel_rate = (
        round((returned_cancelled_count / total_all_orders) * 100.0, 2)
        if total_all_orders > 0
        else 0.0
    )

    realized = enriched_orders.filter(F.col("is_realized"))
    agg_row = realized.agg(
        F.round(F.coalesce(F.sum("net_revenue"), F.lit(0.0)), 2).alias("total_revenue"),
        F.round(F.coalesce(F.sum("profit"), F.lit(0.0)), 2).alias("total_profit"),
        F.countDistinct("order_id").alias("realized_orders"),
        F.coalesce(F.sum("quantity"), F.lit(0)).alias("total_units_sold"),
        F.round(F.coalesce(F.avg("net_revenue"), F.lit(0.0)), 2).alias("average_order_value"),
    ).collect()[0]

    total_revenue = float(agg_row["total_revenue"] or 0.0)
    total_profit = float(agg_row["total_profit"] or 0.0)
    profit_margin_pct = round((total_profit / total_revenue) * 100.0, 2) if total_revenue > 0 else 0.0

    best_cat_row = (
        realized.groupBy("category")
        .agg(F.round(F.sum("net_revenue"), 2).alias("rev"))
        .orderBy(F.col("rev").desc())
        .limit(1)
        .collect()
    )
    best_reg_row = (
        realized.groupBy("region")
        .agg(F.round(F.sum("net_revenue"), 2).alias("rev"))
        .orderBy(F.col("rev").desc())
        .limit(1)
        .collect()
    )
    best_prod_row = (
        realized.groupBy("product_name")
        .agg(F.round(F.sum("net_revenue"), 2).alias("rev"))
        .orderBy(F.col("rev").desc())
        .limit(1)
        .collect()
    )

    return {
        "total_revenue": total_revenue,
        "total_profit": total_profit,
        "profit_margin_pct": profit_margin_pct,
        "average_order_value": float(agg_row["average_order_value"] or 0.0),
        "total_orders": int(total_all_orders),
        "realized_orders": int(agg_row["realized_orders"] or 0),
        "total_units_sold": int(agg_row["total_units_sold"] or 0),
        "total_customers": int(cleaned_customers.count()),
        "total_products": int(cleaned_products.count()),
        "return_cancellation_rate_pct": return_cancel_rate,
        "best_performing_category": best_cat_row[0]["category"] if best_cat_row else "N/A",
        "best_performing_region": best_reg_row[0]["region"] if best_reg_row else "N/A",
        "highest_selling_product": best_prod_row[0]["product_name"] if best_prod_row else "N/A",
    }


def compute_monthly_revenue(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate monthly revenue, orders, units sold, and profit."""
    return (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
        )
        .orderBy("order_month")
    )


def compute_monthly_growth(monthly_revenue_df: DataFrame) -> DataFrame:
    """Apply cumulative SUM and LAG window functions for running revenue and MoM growth."""
    ordered_win = Window.orderBy("order_month")
    cum_win = ordered_win.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    return (
        monthly_revenue_df.withColumn(
            "running_cumulative_revenue",
            F.round(F.sum("net_revenue").over(cum_win), 2),
        )
        .withColumn("prev_month_revenue", F.lag("net_revenue", 1).over(ordered_win))
        .withColumn(
            "mom_revenue_change",
            F.round(F.col("net_revenue") - F.col("prev_month_revenue"), 2),
        )
        .withColumn(
            "mom_growth_pct",
            F.when(
                F.col("prev_month_revenue").isNotNull() & (F.col("prev_month_revenue") > 0),
                F.round(
                    ((F.col("net_revenue") - F.col("prev_month_revenue")) / F.col("prev_month_revenue")) * 100.0,
                    2,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .orderBy("order_month")
    )


def compute_category_revenue(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate revenue, units, and profit margin by standardized category."""
    return (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("category")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
            F.round(
                F.when(F.sum("net_revenue") > 0, (F.sum("profit") / F.sum("net_revenue")) * 100.0).otherwise(0.0),
                2,
            ).alias("profit_margin_pct"),
        )
        .orderBy(F.col("net_revenue").desc())
    )


def compute_region_revenue(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate orders, customers, revenue, profit, and AOV by region."""
    return (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("region")
        .agg(
            F.countDistinct("customer_id").alias("active_customers"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
            F.round(F.avg("net_revenue"), 2).alias("avg_order_value"),
        )
        .orderBy(F.col("net_revenue").desc())
    )


def compute_city_revenue(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate revenue, orders, and profit by city, state, and region."""
    return (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("city", "state", "region")
        .agg(
            F.countDistinct("customer_id").alias("active_customers"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
        )
        .orderBy(F.col("net_revenue").desc())
    )


def compute_product_rankings(enriched_orders: DataFrame) -> DataFrame:
    """Rank products within each category using DENSE_RANK window function."""
    prod_agg = (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("product_id", "product_name", "category", "subcategory")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
        )
    )
    cat_window = Window.partitionBy("category").orderBy(F.col("net_revenue").desc())
    return prod_agg.withColumn("category_dense_rank", F.dense_rank().over(cat_window)).orderBy(
        "category", "category_dense_rank"
    )


def compute_customer_rankings(enriched_orders: DataFrame) -> DataFrame:
    """Rank customers within each region using RANK window function."""
    cust_agg = (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("customer_id", "customer_name", "city", "region")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units_bought"),
            F.round(F.sum("net_revenue"), 2).alias("total_spend"),
            F.round(F.avg("net_revenue"), 2).alias("avg_order_value"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    reg_window = Window.partitionBy("region").orderBy(F.col("total_spend").desc())
    return cust_agg.withColumn("region_rank", F.rank().over(reg_window)).orderBy(
        "region", "region_rank"
    )


def compute_latest_customer_orders(enriched_orders: DataFrame) -> DataFrame:
    """Identify each customer's most recent order using ROW_NUMBER window function."""
    cust_date_win = Window.partitionBy("customer_id").orderBy(
        F.col("order_date").desc(), F.col("order_id").desc()
    )
    return (
        enriched_orders.withColumn("order_recency_num", F.row_number().over(cust_date_win))
        .filter(F.col("order_recency_num") == 1)
        .select(
            "customer_id",
            "customer_name",
            "order_id",
            "order_date",
            "product_name",
            "category",
            "net_revenue",
            "order_status",
        )
        .orderBy(F.col("order_date").desc())
    )


def compute_customer_segments(customer_rankings_df: DataFrame) -> DataFrame:
    """Apply explainable rule-based segmentation: High Value, Regular, Occasional."""
    return (
        customer_rankings_df.withColumn(
            "customer_segment",
            F.when(
                (F.col("total_spend") >= HIGH_VALUE_MIN_SPEND)
                | (F.col("total_orders") >= HIGH_VALUE_MIN_ORDERS),
                F.lit("High Value"),
            )
            .when(
                (F.col("total_spend") >= REGULAR_MIN_SPEND)
                | (F.col("total_orders") >= REGULAR_MIN_ORDERS),
                F.lit("Regular"),
            )
            .otherwise(F.lit("Occasional")),
        )
        .orderBy(F.col("total_spend").desc())
    )


def compute_inventory_alerts(
    cleaned_products: DataFrame,
    enriched_orders: DataFrame,
) -> DataFrame:
    """Identify out-of-stock and low-stock products with sales velocity context."""
    demand = (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("product_id")
        .agg(F.sum("quantity").alias("units_sold_historical"))
    )

    return (
        cleaned_products.join(demand, on="product_id", how="left")
        .withColumn("units_sold_historical", F.coalesce(F.col("units_sold_historical"), F.lit(0)))
        .withColumn(
            "stock_alert_status",
            F.when(F.col("stock_quantity") <= OUT_OF_STOCK_THRESHOLD, F.lit("Out of Stock"))
            .when(F.col("stock_quantity") <= 5, F.lit("Critical Low Stock"))
            .when(F.col("stock_quantity") <= LOW_STOCK_THRESHOLD, F.lit("Low Stock"))
            .otherwise(F.lit("Healthy")),
        )
        .withColumn(
            "needs_reorder",
            F.col("stock_quantity") <= LOW_STOCK_THRESHOLD,
        )
        .orderBy(F.col("stock_quantity").asc(), F.col("units_sold_historical").desc())
    )


def compute_distributions(enriched_orders: DataFrame) -> Dict[str, DataFrame]:
    """Compute payment method, shipping status, order status, and daily sales distributions."""
    payment_dist = (
        enriched_orders.groupBy("payment_method")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        )
        .orderBy(F.col("order_count").desc())
    )
    shipping_dist = (
        enriched_orders.groupBy("shipping_status")
        .agg(F.countDistinct("order_id").alias("order_count"))
        .orderBy(F.col("order_count").desc())
    )
    order_status_dist = (
        enriched_orders.groupBy("order_status")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        )
        .orderBy(F.col("order_count").desc())
    )
    daily_sales = (
        enriched_orders.filter(F.col("is_realized"))
        .groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
            F.round(F.sum("profit"), 2).alias("total_profit"),
        )
        .orderBy("order_date")
    )
    return {
        "payment_distribution": payment_dist,
        "shipping_distribution": shipping_dist,
        "order_status_distribution": order_status_dist,
        "daily_sales": daily_sales,
    }


def run_all_dataframe_analytics(
    enriched_orders: DataFrame,
    cleaned_customers: DataFrame,
    cleaned_products: DataFrame,
) -> Dict[str, Any]:
    """Execute the full DataFrame analytics suite and return all tables and KPIs."""
    logger = get_logger("df_analytics")

    kpis = compute_business_kpis(enriched_orders, cleaned_customers, cleaned_products)
    monthly_rev = compute_monthly_revenue(enriched_orders)
    monthly_growth = compute_monthly_growth(monthly_rev)
    category_rev = compute_category_revenue(enriched_orders)
    region_rev = compute_region_revenue(enriched_orders)
    city_rev = compute_city_revenue(enriched_orders)
    product_rankings = compute_product_rankings(enriched_orders)
    top_10_products = product_rankings.orderBy(F.col("net_revenue").desc()).limit(10)
    bottom_10_products = product_rankings.orderBy(F.col("net_revenue").asc()).limit(10)
    customer_rankings = compute_customer_rankings(enriched_orders)
    customer_segments = compute_customer_segments(customer_rankings)
    latest_orders = compute_latest_customer_orders(enriched_orders)
    inventory_alerts = compute_inventory_alerts(cleaned_products, enriched_orders)
    dists = compute_distributions(enriched_orders)

    logger.info(
        "DataFrame analytics completed: Revenue=%.2f, Profit=%.2f, Orders=%d",
        kpis["total_revenue"],
        kpis["total_profit"],
        kpis["total_orders"],
    )

    return {
        "kpis": kpis,
        "tables": {
            "monthly_revenue": monthly_rev,
            "monthly_growth": monthly_growth,
            "category_revenue": category_rev,
            "region_revenue": region_rev,
            "city_revenue": city_rev,
            "product_rankings": product_rankings,
            "top_10_products": top_10_products,
            "bottom_products": bottom_10_products,
            "customer_rankings": customer_rankings,
            "customer_segments": customer_segments,
            "latest_customer_orders": latest_orders,
            "inventory_alerts": inventory_alerts,
            **dists,
        },
    }
