"""Database and path configuration for the retail sales ETL."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_CSV_PATH = DATA_DIR / "retail_sales_dataset.csv"

POSTGRES_USER = os.getenv("POSTGRES_USER", "retail")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "retail_pass")
POSTGRES_DB = os.getenv("POSTGRES_DB", "retail_dw")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")


def get_database_url() -> str:
    return (
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
