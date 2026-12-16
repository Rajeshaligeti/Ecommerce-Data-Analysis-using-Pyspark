"""Central configuration for paths, schema rules, and analytics thresholds."""

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[2]

DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
GENERATED_DATA_DIR = DATA_DIR / "generated"
PROCESSED_DATA_DIR = DATA_DIR / "processed"

OUTPUT_DIR = BASE_DIR / "output"
CSV_OUTPUT_DIR = OUTPUT_DIR / "csv"
PARQUET_OUTPUT_DIR = OUTPUT_DIR / "parquet"
REPORTS_OUTPUT_DIR = OUTPUT_DIR / "reports"
QUALITY_OUTPUT_DIR = OUTPUT_DIR / "quality"

SQL_DIR = BASE_DIR / "sql"
LOGS_DIR = BASE_DIR / "logs"

# Business rules & thresholds
RANDOM_SEED = 42
MAX_VALID_DISCOUNT_PCT = 80.0
MIN_VALID_AGE = 13
MAX_VALID_AGE = 100
LOW_STOCK_THRESHOLD = 15
OUT_OF_STOCK_THRESHOLD = 0

# Customer segmentation thresholds (explainable rule-based)
HIGH_VALUE_MIN_SPEND = 1500.0
HIGH_VALUE_MIN_ORDERS = 8
REGULAR_MIN_SPEND = 400.0
REGULAR_MIN_ORDERS = 3

# Canonical category standardization map (lowercase keys -> canonical title)
CATEGORY_STANDARDIZATION_MAP = {
    "electronics": "Electronics",
    "elec": "Electronics",
    "elec.": "Electronics",
    "electronic": "Electronics",
    "fashion": "Fashion",
    "apparel": "Fashion",
    "clothing": "Fashion",
    "home & kitchen": "Home & Kitchen",
    "home and kitchen": "Home & Kitchen",
    "home&kitchen": "Home & Kitchen",
    "home": "Home & Kitchen",
    "beauty & personal care": "Beauty & Personal Care",
    "beauty": "Beauty & Personal Care",
    "personal care": "Beauty & Personal Care",
    "sports & outdoors": "Sports & Outdoors",
    "sports": "Sports & Outdoors",
    "outdoors": "Sports & Outdoors",
    "books & media": "Books & Media",
    "books": "Books & Media",
    "toys & games": "Toys & Games",
    "toys": "Toys & Games",
}

ALL_DIRECTORIES = [
    RAW_DATA_DIR,
    GENERATED_DATA_DIR,
    PROCESSED_DATA_DIR,
    CSV_OUTPUT_DIR,
    PARQUET_OUTPUT_DIR,
    REPORTS_OUTPUT_DIR,
    QUALITY_OUTPUT_DIR,
    LOGS_DIR,
]


def ensure_directories() -> None:
    """Create all project data, output, and log directories if missing."""
    for directory in ALL_DIRECTORIES:
        directory.mkdir(parents=True, exist_ok=True)
