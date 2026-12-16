"""PySpark data ingestion with explicit schemas and graceful error handling."""

from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.utils.logger import get_logger


class DataIngestionError(Exception):
    """Raised when required source files are missing or have an invalid schema."""


# Raw ingestion schemas keep date columns as StringType so malformed date strings
# are preserved for explicit validation and rejection-reason tracking.
CUSTOMERS_RAW_SCHEMA = StructType([
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("region", StringType(), True),
    StructField("signup_date", StringType(), True),
])

PRODUCTS_RAW_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("cost_price", DoubleType(), True),
    StructField("stock_quantity", IntegerType(), True),
    StructField("supplier", StringType(), True),
])

ORDERS_RAW_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("discount_pct", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("shipping_status", StringType(), True),
])

EXPECTED_COLUMNS: Dict[str, Tuple[str, ...]] = {
    "customers": tuple(f.name for f in CUSTOMERS_RAW_SCHEMA.fields),
    "products": tuple(f.name for f in PRODUCTS_RAW_SCHEMA.fields),
    "orders": tuple(f.name for f in ORDERS_RAW_SCHEMA.fields),
}

SCHEMAS_BY_NAME: Dict[str, StructType] = {
    "customers": CUSTOMERS_RAW_SCHEMA,
    "products": PRODUCTS_RAW_SCHEMA,
    "orders": ORDERS_RAW_SCHEMA,
}


def _validate_header_columns(file_path: Path, dataset_name: str, file_format: str) -> None:
    """Verify CSV header contains expected columns before enforcing Spark schema."""
    if file_format != "csv":
        return
    with open(file_path, "r", encoding="utf-8") as fh:
        header_line = fh.readline().strip()
    if not header_line:
        raise DataIngestionError(f"Empty CSV file encountered for '{dataset_name}': {file_path}")
    actual_cols = [col.strip().strip('"') for col in header_line.split(",")]
    missing = [col for col in EXPECTED_COLUMNS[dataset_name] if col not in actual_cols]
    if missing:
        raise DataIngestionError(
            f"Invalid schema in '{dataset_name}' ({file_path}): missing columns {missing}"
        )


def load_dataset(
    spark: SparkSession,
    file_path: Path,
    dataset_name: str,
    file_format: Optional[str] = None,
) -> DataFrame:
    """Load a CSV or JSON dataset into a Spark DataFrame using an explicit schema."""
    logger = get_logger("ingestion")
    path_obj = Path(file_path)

    if not path_obj.exists():
        raise DataIngestionError(f"Missing input file for '{dataset_name}': {path_obj}")

    fmt = (file_format or path_obj.suffix.lstrip(".")).lower()
    if fmt not in {"csv", "json"}:
        raise DataIngestionError(f"Unsupported file format '{fmt}' for {path_obj}")

    if dataset_name not in SCHEMAS_BY_NAME:
        raise DataIngestionError(f"Unknown dataset name '{dataset_name}'")

    schema = SCHEMAS_BY_NAME[dataset_name]
    _validate_header_columns(path_obj, dataset_name, fmt)

    try:
        if fmt == "csv":
            df = (
                spark.read.option("header", "true")
                .option("mode", "PERMISSIVE")
                .option("nullValue", "")
                .schema(schema)
                .csv(str(path_obj))
            )
        else:
            df = (
                spark.read.option("mode", "PERMISSIVE")
                .schema(schema)
                .json(str(path_obj))
            )
    except Exception as exc:
        raise DataIngestionError(f"Failed to read '{dataset_name}' from {path_obj}: {exc}") from exc

    row_count = df.count()
    logger.info("Loaded '%s' (%s) -> %d rows", dataset_name, fmt.upper(), row_count)
    logger.info("Schema for '%s': %s", dataset_name, df.schema.simpleString())
    return df


def ingest_all_datasets(
    spark: SparkSession,
    input_dir: Path,
    file_format: str = "csv",
) -> Dict[str, DataFrame]:
    """Load customers, products, and orders datasets from input_dir."""
    logger = get_logger("ingestion")
    ext = file_format.lower()
    datasets: Dict[str, DataFrame] = {}

    for name in ("customers", "products", "orders"):
        target = Path(input_dir) / f"{name}.{ext}"
        df = load_dataset(spark, target, name, file_format=ext)
        print(f"\n--- Ingested {name.upper()} ({df.count()} rows) ---")
        df.printSchema()
        datasets[name] = df

    logger.info("All 3 datasets ingested successfully from %s", input_dir)
    return datasets
