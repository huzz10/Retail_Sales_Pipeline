"""
Task 7: Schedule the retail sales ETL pipeline with Apache Airflow (local, no Docker).

DAG runs daily: extract -> clean -> quality checks -> incremental load -> warehouse DQ.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _run_retail_etl(**_context):
    from etl.pipeline import run_etl

    return run_etl(incremental=True)


default_args = {
    "owner": "retail_data_eng",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="retail_sales_etl",
    description="Retail sales ETL: CSV -> clean -> PostgreSQL star schema (incremental)",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["retail", "etl", "postgres"],
) as dag:
    run_pipeline = PythonOperator(
        task_id="run_retail_sales_etl",
        python_callable=_run_retail_etl,
    )

    run_pipeline
