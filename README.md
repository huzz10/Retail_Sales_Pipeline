# Retail Sales ETL Pipeline

Python + Pandas ETL that extracts retail sales CSV data, cleans it, loads a PostgreSQL star schema, supports incremental loads with data quality checks, and is scheduled with Apache Airflow 
<img width="1414" height="768" alt="image" src="https://github.com/user-attachments/assets/4d86e3b7-fea5-4cf7-921f-0f41969e4f0b" />

## Tasks covered

| # | Task | Location |
|---|------|----------|
| 1 | Extract data using Python | `etl/extract.py` |
| 2 | Clean missing values, duplicates, inconsistent records | `etl/transform.py` |
| 3 | Load cleaned data into PostgreSQL | `etl/load.py` |
| 4 | Star schema: Fact Sales, Dim Customer, Dim Product, Dim Date | `sql/star_schema.sql` |
| 5 | Incremental loading + data quality checks | `etl/load.py`, `etl/quality.py` |
| 6 | Schedule with Airflow (local) | `dags/retail_sales_etl_dag.py` |

## Star schema

```
dim_customer (customer_id, gender, age)
dim_product  (product_key, product_category)
dim_date     (date_key, sale_date, year, quarter, month, day, day_of_week, week_of_year)
fact_sales   (transaction_id, customer_id, product_key, date_key, quantity, price_per_unit, total_amount)
```

Incremental watermark: `retail.etl_watermark`.

## Prerequisites

1. **Python 3.10+**
2. **PostgreSQL** installed locally and running on `localhost:5432`
3. Copy env file: `copy .env.example .env` (already points at localhost)

## Setup

```powershell
cd "e:\Python Projects\Retail_Sales_Pipeline"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# Optional (Task 7): pip install -r requirements-airflow.txt
```

Create the DW role/database (uses admin URL; override with `POSTGRES_ADMIN_URL` if needed):

```powershell
$env:POSTGRES_ADMIN_URL = "postgresql+psycopg2://postgres:YOUR_PASSWORD@localhost:5432/postgres"
python scripts\setup_database.py
```

Or create manually in `psql`:

```sql
CREATE USER retail WITH PASSWORD 'retail_pass';
CREATE DATABASE retail_dw OWNER retail;
```

## Run the pipeline (tasks 2–5)

```powershell
python -m etl.pipeline
# Re-run is incremental (no new rows once watermark caught up)
python -m etl.pipeline --full-refresh
```

## Schedule with Airflow (task 6)

```powershell
.\scripts\start_airflow.ps1
```

- UI: http://localhost:8080 (admin / admin on first standalone start, or the user created by the script)
- Unpause the `retail_sales_etl` DAG (runs `@daily`)

If Airflow fails on native Windows, run the same steps inside **WSL2** with the project mounted — Airflow’s supported path on Windows.

Manual Airflow (any OS):

```powershell
$env:AIRFLOW_HOME = "$PWD\airflow_home"
$env:AIRFLOW__CORE__DAGS_FOLDER = "$PWD\dags"
$env:AIRFLOW__CORE__LOAD_EXAMPLES = "False"
$env:PYTHONPATH = "$PWD"
airflow db migrate
airflow standalone
```

## Project layout

```
data/retail_sales_dataset.csv   # source CSV
etl/                            # extract, transform, load, quality, pipeline
sql/star_schema.sql             # star schema DDL
dags/retail_sales_etl_dag.py    # Airflow schedule
scripts/setup_database.py       # local Postgres bootstrap
scripts/start_airflow.ps1       # local Airflow launcher
```
