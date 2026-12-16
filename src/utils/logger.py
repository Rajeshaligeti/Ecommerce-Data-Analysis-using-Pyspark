"""Logging utility for pipeline execution monitoring and diagnostics."""

import logging
from pathlib import Path
from typing import Optional

from src.utils.config import LOGS_DIR, ensure_directories


def get_logger(
    name: str = "ecommerce_pipeline",
    log_file: Optional[Path] = None,
    level: int = logging.INFO,
) -> logging.Logger:
    """Configure and return a logger that writes to both console and a log file."""
    ensure_directories()
    logger = logging.getLogger(name)
    logger.setLevel(level)

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    target_log_file = log_file or (LOGS_DIR / "pipeline_execution.log")
    target_log_file.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(target_log_file, mode="a", encoding="utf-8")
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    logger.propagate = False
    return logger
