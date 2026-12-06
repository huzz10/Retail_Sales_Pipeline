"""Task 2: Extract retail sales data from CSV using Python."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

from etl.config import RAW_CSV_PATH

logger = logging.getLogger(__name__)

COLUMN_MAP = {
    "Transaction ID": "transaction_id",
    "Date": "sale_date",
    "Customer ID": "customer_id",
    "Gender": "gender",
    "Age": "age",
    "Product Category": "product_category",
    "Quantity": "quantity",
    "Price per Unit": "price_per_unit",
    "Total Amount": "total_amount",
}


def extract_from_csv(csv_path: Path | str | None = None) -> pd.DataFrame:
    """Read the source CSV and normalize column names."""
    path = Path(csv_path) if csv_path else RAW_CSV_PATH
    if not path.exists():
        raise FileNotFoundError(f"Source CSV not found: {path}")

    logger.info("Extracting data from %s", path)
    df = pd.read_csv(path)
    missing = [c for c in COLUMN_MAP if c not in df.columns]
    if missing:
        raise ValueError(f"CSV missing required columns: {missing}")

    df = df.rename(columns=COLUMN_MAP)
    logger.info("Extracted %s rows, %s columns", len(df), len(df.columns))
    return df
