"""Spark SQL runner executing analytical queries from sql/business_queries.sql."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession

from src.utils.config import SQL_DIR
from src.utils.logger import get_logger


def parse_named_sql_queries(sql_file: Path) -> Dict[str, str]:
    """Parse `-- name: <query_name>` blocks from a .sql file."""
    if not sql_file.exists():
        raise FileNotFoundError(f"SQL query file not found: {sql_file}")

    content = sql_file.read_text(encoding="utf-8")
    pattern = re.compile(r"--\s*name:\s*([A-Za-z0-9_]+)\s*\n(.*?)(?=(?:--\s*name:)|\Z)", re.DOTALL)
    queries: Dict[str, str] = {}
    for match in pattern.finditer(content):
        q_name = match.group(1).strip()
        q_sql = match.group(2).strip().rstrip(";")
        if q_sql:
            queries[q_name] = q_sql
    return queries


def run_spark_sql_analytics(
    spark: SparkSession,
    enriched_orders: DataFrame,
    cleaned_customers: DataFrame,
    cleaned_products: DataFrame,
    sql_path: Path = SQL_DIR / "business_queries.sql",
) -> Dict[str, DataFrame]:
    """Register temporary Spark SQL views and execute all named business queries."""
    logger = get_logger("spark_sql")

    enriched_orders.createOrReplaceTempView("enriched_orders")
    cleaned_customers.createOrReplaceTempView("cleaned_customers")
    cleaned_products.createOrReplaceTempView("cleaned_products")

    queries = parse_named_sql_queries(sql_path)
    results: Dict[str, DataFrame] = {}

    for name, sql_text in queries.items():
        results[name] = spark.sql(sql_text)
        logger.info("Executed Spark SQL query '%s'", name)

    return results
