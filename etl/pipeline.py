"""End-to-end retail sales ETL runner (tasks 2-6)."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

# Allow `python -m etl.pipeline` and Airflow imports from project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from etl.extract import extract_from_csv
from etl.load import get_engine, load_star_schema
from etl.quality import run_dataframe_quality_checks, run_warehouse_quality_checks
from etl.transform import build_star_frames, clean_data

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


def run_etl(csv_path: str | None = None, incremental: bool = True) -> dict:
    """
    Execute extract -> clean -> quality -> star build -> load -> warehouse DQ.
    """
    # Task 2: Extract
    raw = extract_from_csv(csv_path)

    # Task 3: Clean
    cleaned = clean_data(raw)

    # Task 6a: Pre-load data quality
    dq = run_dataframe_quality_checks(cleaned)
    if not dq.passed:
        failed = [c for c in dq.checks if not c["passed"]]
        raise ValueError(f"Data quality checks failed: {failed}")

    # Task 5: Star schema frames
    frames = build_star_frames(cleaned)

    # Task 4 + 6b: Load with incremental watermark
    engine = get_engine()
    load_stats = load_star_schema(frames, engine=engine, incremental=incremental)

    # Task 6c: Post-load warehouse checks (skip emptiness on no-op incremental)
    if load_stats["fact_rows_loaded"] > 0 or not incremental:
        wh_dq = run_warehouse_quality_checks(engine)
        if not wh_dq.passed:
            failed = [c for c in wh_dq.checks if not c["passed"]]
            raise ValueError(f"Warehouse quality checks failed: {failed}")
    else:
        wh_dq = None
        logger.info("Skipped warehouse DQ (no new rows loaded)")

    result = {
        "raw_rows": len(raw),
        "cleaned_rows": len(cleaned),
        "load_stats": load_stats,
        "dataframe_dq": dq.checks,
        "warehouse_dq": None if wh_dq is None else wh_dq.checks,
    }
    logger.info("ETL completed: %s", result)
    return result


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Run retail sales ETL pipeline")
    parser.add_argument("--csv", default=None, help="Optional path to source CSV")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore watermark and attempt full load",
    )
    args = parser.parse_args()
    run_etl(csv_path=args.csv, incremental=not args.full_refresh)
