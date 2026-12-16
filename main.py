"""Main PySpark E-Commerce Data Analytics Pipeline Orchestrator.

Runs end-to-end:
1. Ingestion (CSV / optional JSON with explicit schemas)
2. Cleaning & Data Quality Monitoring (with rejection reason tracking)
3. Integration & Feature Derivation (joins + revenue/profit metrics)
4. DataFrame Analytics, Window Functions, Customer Segmentation & Inventory Intelligence
5. Spark SQL Analytical Queries (from sql/business_queries.sql)
6. Exports (CSV, Parquet, Data Quality Reports, HTML/JSON Business Report, Execution Metrics)
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

# Ensure project root is importable regardless of working directory
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from generate_data import generate_all_datasets
from src.analytics.df_analytics import run_all_dataframe_analytics
from src.analytics.sql_analytics import run_spark_sql_analytics
from src.cleaning.cleaner import run_cleaning_pipeline
from src.ingestion.loader import ingest_all_datasets
from src.reporting.exporter import (
    export_business_report,
    export_datasets,
    export_execution_metrics,
    export_quality_report,
)
from src.transformations.integrator import build_enriched_orders
from src.utils.config import GENERATED_DATA_DIR, ensure_directories
from src.utils.logger import get_logger
from src.utils.spark_session import create_spark_session


def run_pipeline(
    input_dir: Path = GENERATED_DATA_DIR,
    file_format: str = "csv",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    year: Optional[int] = None,
    month: Optional[str] = None,
    auto_generate_if_missing: bool = True,
) -> Dict[str, Any]:
    """Execute the complete PySpark analytics pipeline and return execution summary."""
    ensure_directories()
    logger = get_logger("main_pipeline")

    start_wall = datetime.now(timezone.utc)
    start_perf = time.perf_counter()
    stages_status: Dict[str, str] = {}
    failed_stages: list[str] = []

    logger.info("============================================================")
    logger.info("Starting E-Commerce PySpark Analytics Pipeline (format=%s)", file_format)
    logger.info("============================================================")

    if auto_generate_if_missing:
        expected_file = Path(input_dir) / f"orders.{file_format.lower()}"
        if not expected_file.exists():
            logger.info("Input file %s not found; generating synthetic datasets...", expected_file)
            generate_all_datasets(output_dir=Path(input_dir))

    spark = create_spark_session()
    execution_metrics: Dict[str, Any] = {
        "pipeline_start_time": start_wall.isoformat(),
        "input_dir": str(input_dir),
        "file_format": file_format,
        "date_filter": {
            "start_date": start_date,
            "end_date": end_date,
            "year": year,
            "month": month,
        },
        "stages": stages_status,
        "failed_stages": failed_stages,
        "status": "RUNNING",
    }

    current_stage = "initialization"
    try:
        # Stage 1: Ingestion
        current_stage = "ingestion"
        raw_datasets = ingest_all_datasets(spark, input_dir=Path(input_dir), file_format=file_format)
        stages_status[current_stage] = "SUCCESS"

        # Stage 2: Cleaning & Data Quality Monitoring
        current_stage = "cleaning"
        cleaning_res = run_cleaning_pipeline(spark, raw_datasets)
        cleaning_res.customers.cache()
        cleaning_res.products.cache()
        cleaning_res.orders.cache()
        stages_status[current_stage] = "SUCCESS"

        # Stage 3: Integration & Enrichment
        current_stage = "integration"
        enriched_orders = build_enriched_orders(
            cleaning_res.orders,
            cleaning_res.customers,
            cleaning_res.products,
            start_date=start_date,
            end_date=end_date,
            year=year,
            month=month,
        )
        enriched_orders.cache()
        stages_status[current_stage] = "SUCCESS"

        # Stage 4: DataFrame Analytics, Windows, Segmentation & Inventory
        current_stage = "dataframe_analytics"
        df_analytics_res = run_all_dataframe_analytics(
            enriched_orders,
            cleaning_res.customers,
            cleaning_res.products,
        )
        stages_status[current_stage] = "SUCCESS"

        # Stage 5: Spark SQL Analytics
        current_stage = "spark_sql"
        sql_results = run_spark_sql_analytics(
            spark,
            enriched_orders,
            cleaning_res.customers,
            cleaning_res.products,
        )
        stages_status[current_stage] = "SUCCESS"

        # Stage 6: Exports & Automated Reporting
        current_stage = "export_and_reporting"
        all_export_tables = {
            "cleaned_customers": cleaning_res.customers,
            "cleaned_products": cleaning_res.products,
            "cleaned_orders": cleaning_res.orders,
            "rejected_records": cleaning_res.rejected_records,
            "enriched_orders": enriched_orders,
            **df_analytics_res["tables"],
        }
        export_manifest = export_datasets(all_export_tables)
        quality_paths = export_quality_report(cleaning_res.quality_summary)

        end_wall = datetime.now(timezone.utc)
        duration = round(time.perf_counter() - start_perf, 3)

        execution_metrics.update({
            "pipeline_end_time": end_wall.isoformat(),
            "duration_seconds": duration,
            "records_processed": {
                "total_input": cleaning_res.quality_summary["total_input_records"],
                "total_valid": cleaning_res.quality_summary["valid_records"],
                "total_rejected": cleaning_res.quality_summary["rejected_records"],
                "enriched_orders": int(enriched_orders.count()),
            },
            "output_table_counts": {k: int(v["row_count"]) for k, v in export_manifest.items()},
            "sql_queries_executed": list(sql_results.keys()),
            "status": "SUCCESS",
        })
        stages_status[current_stage] = "SUCCESS"

        report_paths = export_business_report(
            kpis=df_analytics_res["kpis"],
            quality_summary=cleaning_res.quality_summary,
            execution_metrics=execution_metrics,
            tables=all_export_tables,
        )
        metrics_path = export_execution_metrics(execution_metrics)

        logger.info("Pipeline completed successfully in %.2fs", duration)
        return {
            "execution_metrics": execution_metrics,
            "kpis": df_analytics_res["kpis"],
            "quality_summary": cleaning_res.quality_summary,
            "export_manifest": export_manifest,
            "quality_paths": quality_paths,
            "report_paths": report_paths,
            "metrics_path": metrics_path,
        }

    except Exception as exc:
        failed_stages.append(current_stage)
        stages_status[current_stage] = f"FAILED: {exc}"
        end_wall = datetime.now(timezone.utc)
        execution_metrics.update({
            "pipeline_end_time": end_wall.isoformat(),
            "duration_seconds": round(time.perf_counter() - start_perf, 3),
            "status": "FAILED",
            "error": str(exc),
        })
        export_execution_metrics(execution_metrics)
        logger.exception("Pipeline failed at stage '%s': %s", current_stage, exc)
        raise
    finally:
        spark.stop()
        logger.info("SparkSession stopped.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run E-Commerce PySpark Analytics Pipeline")
    parser.add_argument("--input-dir", type=Path, default=GENERATED_DATA_DIR, help="Directory with source datasets")
    parser.add_argument("--format", choices=["csv", "json"], default="csv", help="Input file format")
    parser.add_argument("--start-date", type=str, default=None, help="Filter orders >= YYYY-MM-DD")
    parser.add_argument("--end-date", type=str, default=None, help="Filter orders <= YYYY-MM-DD")
    parser.add_argument("--year", type=int, default=None, help="Filter orders by calendar year")
    parser.add_argument("--month", type=str, default=None, help="Filter orders by YYYY-MM month")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    summary = run_pipeline(
        input_dir=args.input_dir,
        file_format=args.format,
        start_date=args.start_date,
        end_date=args.end_date,
        year=args.year,
        month=args.month,
    )
    print("\n=== PIPELINE SUMMARY ===")
    print(f"Status: {summary['execution_metrics']['status']}")
    print(f"Duration: {summary['execution_metrics']['duration_seconds']}s")
    print(f"KPIs: {summary['kpis']}")
    print(f"Quality Score: {summary['quality_summary']['data_quality_percentage']}%")
