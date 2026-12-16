"""PySpark data cleaning, standardization, rejection tracking, and quality metrics."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import chain
from typing import Any, Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.utils.config import (
    CATEGORY_STANDARDIZATION_MAP,
    MAX_VALID_AGE,
    MAX_VALID_DISCOUNT_PCT,
    MIN_VALID_AGE,
)
from src.utils.logger import get_logger


REJECTED_SCHEMA = StructType([
    StructField("dataset", StringType(), False),
    StructField("record_id", StringType(), True),
    StructField("rejection_reason", StringType(), False),
    StructField("raw_payload", StringType(), True),
])


@dataclass
class CleaningResult:
    """Container holding cleaned DataFrames, rejected records, and quality metrics."""

    customers: DataFrame
    products: DataFrame
    orders: DataFrame
    rejected_records: DataFrame
    quality_summary: Dict[str, Any]


def _count_missing_cells(df: DataFrame) -> int:
    """Count total null or blank cells across all columns of a DataFrame."""
    if df.isEmpty():
        return 0
    exprs = []
    for field in df.schema.fields:
        col_ref = F.col(field.name)
        if isinstance(field.dataType, StringType):
            cond = col_ref.isNull() | (F.trim(col_ref) == "")
        else:
            cond = col_ref.isNull()
        exprs.append(F.sum(F.when(cond, 1).otherwise(0)).cast("long"))
    row = df.agg(*exprs).collect()[0]
    return int(sum(val or 0 for val in row))


def _format_rejected(
    df: DataFrame,
    dataset_name: str,
    id_col: str,
    reason_col: str = "rejection_reason",
) -> DataFrame:
    """Project any rejected DataFrame to the unified rejected_records schema."""
    payload_cols = [c for c in df.columns if c not in {reason_col, "_row_num", "_parsed_date"}]
    return df.select(
        F.lit(dataset_name).alias("dataset"),
        F.coalesce(F.col(id_col).cast("string"), F.lit("NULL_ID")).alias("record_id"),
        F.col(reason_col).alias("rejection_reason"),
        F.to_json(F.struct(*[F.col(c) for c in payload_cols])).alias("raw_payload"),
    )


def clean_customers(df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    """Validate, deduplicate, and impute customer records."""
    total_input = df.count()
    missing_cells = _count_missing_cells(df)

    # Parse signup date strictly
    staged = df.withColumn("_parsed_date", F.to_date(F.trim(F.col("signup_date")), "yyyy-MM-dd"))

    # Assign validation error reason if critical rules fail
    staged = staged.withColumn(
        "rejection_reason",
        F.when(F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == ""), F.lit("Missing customer_id"))
        .when(F.col("_parsed_date").isNull(), F.lit("Invalid or missing signup_date"))
        .when(F.col("_parsed_date") > F.current_date(), F.lit("Future signup_date"))
        .when(
            F.col("age").isNotNull() & ((F.col("age") < MIN_VALID_AGE) | (F.col("age") > MAX_VALID_AGE)),
            F.lit("Invalid customer age"),
        )
        .otherwise(F.lit(None).cast(StringType())),
    )

    invalid_df = staged.filter(F.col("rejection_reason").isNotNull())
    valid_candidates = staged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")

    # Deduplicate by customer_id
    win = Window.partitionBy("customer_id").orderBy(F.col("_parsed_date").asc())
    ranked = valid_candidates.withColumn("_row_num", F.row_number().over(win))
    dup_df = ranked.filter(F.col("_row_num") > 1).withColumn("rejection_reason", F.lit("Duplicate customer_id"))
    duplicate_count = dup_df.count()

    cleaned = (
        ranked.filter(F.col("_row_num") == 1)
        .drop("_row_num", "signup_date")
        .withColumnRenamed("_parsed_date", "signup_date")
        .withColumn(
            "customer_name",
            F.when(F.col("customer_name").isNull() | (F.trim(F.col("customer_name")) == ""), F.lit("Unknown Customer"))
            .otherwise(F.trim(F.col("customer_name"))),
        )
        .withColumn(
            "email",
            F.when(F.col("email").isNull() | (F.trim(F.col("email")) == ""), F.lit("unknown@synthmail.test"))
            .otherwise(F.lower(F.trim(F.col("email")))),
        )
        .withColumn("age", F.coalesce(F.col("age"), F.lit(35)).cast(IntegerType()))
        .withColumn(
            "gender",
            F.when(F.col("gender").isNull() | (F.trim(F.col("gender")) == ""), F.lit("Unspecified"))
            .otherwise(F.initcap(F.trim(F.col("gender")))),
        )
        .withColumn(
            "city",
            F.when(F.col("city").isNull() | (F.trim(F.col("city")) == ""), F.lit("Unknown"))
            .otherwise(F.initcap(F.trim(F.col("city")))),
        )
        .withColumn(
            "state",
            F.when(F.col("state").isNull() | (F.trim(F.col("state")) == ""), F.lit("Unknown"))
            .otherwise(F.initcap(F.trim(F.col("state")))),
        )
        .withColumn(
            "region",
            F.when(F.col("region").isNull() | (F.trim(F.col("region")) == ""), F.lit("Unknown"))
            .otherwise(F.initcap(F.trim(F.col("region")))),
        )
    )

    rejected = _format_rejected(invalid_df, "customers", "customer_id").unionByName(
        _format_rejected(dup_df, "customers", "customer_id")
    )
    stats = {
        "input_records": total_input,
        "valid_records": cleaned.count(),
        "rejected_records": rejected.count(),
        "duplicate_count": duplicate_count,
        "missing_value_count": missing_cells,
    }
    return cleaned, rejected, stats


def clean_products(df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    """Validate, deduplicate, and standardize product categories and prices."""
    total_input = df.count()
    missing_cells = _count_missing_cells(df)

    mapping_expr = F.create_map([F.lit(x) for x in chain(*CATEGORY_STANDARDIZATION_MAP.items())])

    staged = df.withColumn(
        "rejection_reason",
        F.when(F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""), F.lit("Missing product_id"))
        .when(F.col("product_name").isNull() | (F.trim(F.col("product_name")) == ""), F.lit("Missing product_name"))
        .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), F.lit("Invalid or non-positive unit_price"))
        .when(F.col("cost_price").isNull() | (F.col("cost_price") < 0), F.lit("Invalid or negative cost_price"))
        .when(F.col("cost_price") > F.col("unit_price"), F.lit("Cost price exceeds unit price"))
        .when(F.col("stock_quantity").isNull() | (F.col("stock_quantity") < 0), F.lit("Invalid negative stock_quantity"))
        .otherwise(F.lit(None).cast(StringType())),
    )

    invalid_df = staged.filter(F.col("rejection_reason").isNotNull())
    valid_candidates = staged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")

    win = Window.partitionBy("product_id").orderBy(F.col("product_name").asc())
    ranked = valid_candidates.withColumn("_row_num", F.row_number().over(win))
    dup_df = ranked.filter(F.col("_row_num") > 1).withColumn("rejection_reason", F.lit("Duplicate product_id"))
    duplicate_count = dup_df.count()

    cleaned = (
        ranked.filter(F.col("_row_num") == 1)
        .drop("_row_num")
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn(
            "category",
            F.coalesce(
                mapping_expr[F.lower(F.trim(F.col("category")))],
                F.initcap(F.trim(F.col("category"))),
                F.lit("Uncategorized"),
            ),
        )
        .withColumn(
            "subcategory",
            F.when(F.col("subcategory").isNull() | (F.trim(F.col("subcategory")) == ""), F.lit("General"))
            .otherwise(F.trim(F.col("subcategory"))),
        )
        .withColumn("unit_price", F.round(F.col("unit_price"), 2))
        .withColumn("cost_price", F.round(F.col("cost_price"), 2))
        .withColumn(
            "supplier",
            F.when(F.col("supplier").isNull() | (F.trim(F.col("supplier")) == ""), F.lit("Unknown Supplier"))
            .otherwise(F.trim(F.col("supplier"))),
        )
    )

    rejected = _format_rejected(invalid_df, "products", "product_id").unionByName(
        _format_rejected(dup_df, "products", "product_id")
    )
    stats = {
        "input_records": total_input,
        "valid_records": cleaned.count(),
        "rejected_records": rejected.count(),
        "duplicate_count": duplicate_count,
        "missing_value_count": missing_cells,
    }
    return cleaned, rejected, stats


def clean_orders(
    orders_df: DataFrame,
    cleaned_customers: DataFrame,
    cleaned_products: DataFrame,
) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    """Validate order fields, deduplicate, and enforce foreign-key integrity."""
    total_input = orders_df.count()
    missing_cells = _count_missing_cells(orders_df)

    valid_cust_ids = cleaned_customers.select("customer_id").distinct().withColumn("_cust_ok", F.lit(True))
    valid_prod_ids = cleaned_products.select("product_id").distinct().withColumn("_prod_ok", F.lit(True))

    staged = (
        orders_df.withColumn("_parsed_date", F.to_date(F.trim(F.col("order_date")), "yyyy-MM-dd"))
        .join(F.broadcast(valid_cust_ids), on="customer_id", how="left")
        .join(F.broadcast(valid_prod_ids), on="product_id", how="left")
    )

    staged = staged.withColumn(
        "rejection_reason",
        F.when(F.col("order_id").isNull() | (F.trim(F.col("order_id")) == ""), F.lit("Missing order_id"))
        .when(F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == ""), F.lit("Missing customer_id"))
        .when(F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""), F.lit("Missing product_id"))
        .when(F.col("_cust_ok").isNull(), F.lit("Unknown customer_id (FK violation)"))
        .when(F.col("_prod_ok").isNull(), F.lit("Unknown product_id (FK violation)"))
        .when(F.col("_parsed_date").isNull(), F.lit("Invalid or missing order_date"))
        .when(F.col("_parsed_date") > F.current_date(), F.lit("Future order_date"))
        .when(F.col("_parsed_date") < F.lit("2020-01-01").cast("date"), F.lit("Out-of-range historical order_date"))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("Invalid or non-positive quantity"))
        .when(
            F.col("discount_pct").isNotNull()
            & ((F.col("discount_pct") < 0.0) | (F.col("discount_pct") > MAX_VALID_DISCOUNT_PCT)),
            F.lit("Invalid discount_pct"),
        )
        .otherwise(F.lit(None).cast(StringType())),
    )

    fk_violations = staged.filter(
        F.col("rejection_reason").isin(
            "Unknown customer_id (FK violation)",
            "Unknown product_id (FK violation)",
        )
    ).count()

    invalid_df = staged.filter(F.col("rejection_reason").isNotNull()).drop("_cust_ok", "_prod_ok")
    valid_candidates = staged.filter(F.col("rejection_reason").isNull()).drop("rejection_reason", "_cust_ok", "_prod_ok")

    win = Window.partitionBy("order_id").orderBy(F.col("_parsed_date").asc())
    ranked = valid_candidates.withColumn("_row_num", F.row_number().over(win))
    dup_df = ranked.filter(F.col("_row_num") > 1).withColumn("rejection_reason", F.lit("Duplicate order_id"))
    duplicate_count = dup_df.count()

    cleaned = (
        ranked.filter(F.col("_row_num") == 1)
        .drop("_row_num", "order_date")
        .withColumnRenamed("_parsed_date", "order_date")
        .withColumn("discount_pct", F.round(F.coalesce(F.col("discount_pct"), F.lit(0.0)), 2))
        .withColumn(
            "payment_method",
            F.when(F.col("payment_method").isNull() | (F.trim(F.col("payment_method")) == ""), F.lit("Unknown"))
            .otherwise(F.trim(F.col("payment_method"))),
        )
        .withColumn(
            "order_status",
            F.when(F.col("order_status").isNull() | (F.trim(F.col("order_status")) == ""), F.lit("Processing"))
            .otherwise(F.initcap(F.trim(F.col("order_status")))),
        )
        .withColumn(
            "shipping_status",
            F.when(F.col("shipping_status").isNull() | (F.trim(F.col("shipping_status")) == ""), F.lit("Pending"))
            .otherwise(F.initcap(F.trim(F.col("shipping_status")))),
        )
    )

    rejected = _format_rejected(invalid_df, "orders", "order_id").unionByName(
        _format_rejected(dup_df, "orders", "order_id")
    )
    stats = {
        "input_records": total_input,
        "valid_records": cleaned.count(),
        "rejected_records": rejected.count(),
        "duplicate_count": duplicate_count,
        "missing_value_count": missing_cells,
        "foreign_key_violations": fk_violations,
    }
    return cleaned, rejected, stats


def run_cleaning_pipeline(
    spark: SparkSession,
    raw_datasets: Dict[str, DataFrame],
) -> CleaningResult:
    """Execute cleaning across customers, products, and orders and build quality summary."""
    logger = get_logger("cleaning")

    cleaned_customers, rej_cust, cust_stats = clean_customers(raw_datasets["customers"])
    cleaned_products, rej_prod, prod_stats = clean_products(raw_datasets["products"])
    cleaned_orders, rej_ord, ord_stats = clean_orders(
        raw_datasets["orders"], cleaned_customers, cleaned_products
    )

    all_rejected = rej_cust.unionByName(rej_prod).unionByName(rej_ord)

    reason_rows = (
        all_rejected.groupBy("dataset", "rejection_reason")
        .count()
        .orderBy(F.col("count").desc())
        .collect()
    )
    reason_breakdown: List[Dict[str, Any]] = [
        {"dataset": r["dataset"], "rejection_reason": r["rejection_reason"], "count": int(r["count"])}
        for r in reason_rows
    ]

    total_input = cust_stats["input_records"] + prod_stats["input_records"] + ord_stats["input_records"]
    total_valid = cust_stats["valid_records"] + prod_stats["valid_records"] + ord_stats["valid_records"]
    total_rejected = cust_stats["rejected_records"] + prod_stats["rejected_records"] + ord_stats["rejected_records"]
    total_duplicates = cust_stats["duplicate_count"] + prod_stats["duplicate_count"] + ord_stats["duplicate_count"]
    total_missing = cust_stats["missing_value_count"] + prod_stats["missing_value_count"] + ord_stats["missing_value_count"]
    fk_violations = ord_stats["foreign_key_violations"]
    quality_pct = round((total_valid / total_input) * 100.0, 2) if total_input > 0 else 0.0

    quality_summary: Dict[str, Any] = {
        "total_input_records": total_input,
        "valid_records": total_valid,
        "rejected_records": total_rejected,
        "duplicate_count": total_duplicates,
        "missing_value_count": total_missing,
        "foreign_key_violations": fk_violations,
        "data_quality_percentage": quality_pct,
        "by_dataset": {
            "customers": cust_stats,
            "products": prod_stats,
            "orders": ord_stats,
        },
        "rejection_reason_breakdown": reason_breakdown,
    }

    logger.info(
        "Cleaning completed: %d valid / %d input (%.2f%% quality), %d rejected, %d duplicates, %d FK violations",
        total_valid,
        total_input,
        quality_pct,
        total_rejected,
        total_duplicates,
        fk_violations,
    )

    return CleaningResult(
        customers=cleaned_customers,
        products=cleaned_products,
        orders=cleaned_orders,
        rejected_records=all_rejected,
        quality_summary=quality_summary,
    )
