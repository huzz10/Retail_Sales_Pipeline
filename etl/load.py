"""Task 4 + 6: Load cleaned data into PostgreSQL with incremental support."""

from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from etl.config import PROJECT_ROOT, get_database_url

logger = logging.getLogger(__name__)

SCHEMA_SQL = PROJECT_ROOT / "sql" / "star_schema.sql"
PIPELINE_NAME = "retail_sales_etl"


def get_engine() -> Engine:
    return create_engine(get_database_url())


def init_schema(engine: Engine | None = None) -> None:
    """Create star-schema tables if they do not exist."""
    eng = engine or get_engine()
    sql = Path(SCHEMA_SQL).read_text(encoding="utf-8")
    # Strip comment-only lines, then run statement-by-statement for psycopg2
    cleaned_lines = []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        cleaned_lines.append(line)
    statements = [
        stmt.strip()
        for stmt in "\n".join(cleaned_lines).split(";")
        if stmt.strip()
    ]
    with eng.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))
    logger.info("Star schema initialized")


def get_watermark(engine: Engine) -> int:
    """Return the last successfully loaded transaction_id."""
    query = text(
        """
        SELECT last_transaction_id
        FROM retail.etl_watermark
        WHERE pipeline_name = :name
        """
    )
    with engine.connect() as conn:
        result = conn.execute(query, {"name": PIPELINE_NAME}).scalar()
    return int(result or 0)


def update_watermark(
    engine: Engine,
    last_transaction_id: int,
    last_sale_date: pd.Timestamp | None,
) -> None:
    query = text(
        """
        UPDATE retail.etl_watermark
        SET last_transaction_id = :txn,
            last_sale_date = :sale_date,
            updated_at = NOW()
        WHERE pipeline_name = :name
        """
    )
    with engine.begin() as conn:
        conn.execute(
            query,
            {
                "txn": int(last_transaction_id),
                "sale_date": None if last_sale_date is None else last_sale_date.date(),
                "name": PIPELINE_NAME,
            },
        )
    logger.info("Watermark updated to transaction_id=%s", last_transaction_id)


def filter_incremental(fact_df: pd.DataFrame, last_txn_id: int) -> pd.DataFrame:
    """Keep only rows newer than the watermark."""
    incremental = fact_df.loc[fact_df["transaction_id"] > last_txn_id].copy()
    logger.info(
        "Incremental filter: %s of %s fact rows after watermark %s",
        len(incremental),
        len(fact_df),
        last_txn_id,
    )
    return incremental


def _upsert_dim_customer(engine: Engine, df: pd.DataFrame) -> None:
    if df.empty:
        return
    sql = text(
        """
        INSERT INTO retail.dim_customer (customer_id, gender, age)
        VALUES (:customer_id, :gender, :age)
        ON CONFLICT (customer_id) DO UPDATE
        SET gender = EXCLUDED.gender,
            age = EXCLUDED.age
        """
    )
    records = df.to_dict(orient="records")
    with engine.begin() as conn:
        conn.execute(sql, records)


def _upsert_dim_product(engine: Engine, df: pd.DataFrame) -> pd.DataFrame:
    """Insert new product categories and return the authoritative key map."""
    if not df.empty:
        sql = text(
            """
            INSERT INTO retail.dim_product (product_category)
            VALUES (:product_category)
            ON CONFLICT (product_category) DO NOTHING
            """
        )
        records = df[["product_category"]].to_dict(orient="records")
        with engine.begin() as conn:
            conn.execute(sql, records)

    with engine.connect() as conn:
        return pd.read_sql(
            "SELECT product_key, product_category FROM retail.dim_product",
            conn,
        )


def _upsert_dim_date(engine: Engine, df: pd.DataFrame) -> None:
    if df.empty:
        return
    payload = df.copy()
    payload["sale_date"] = pd.to_datetime(payload["sale_date"]).dt.date
    sql = text(
        """
        INSERT INTO retail.dim_date (
            date_key, sale_date, year, quarter, month, day, day_of_week, week_of_year
        )
        VALUES (
            :date_key, :sale_date, :year, :quarter, :month, :day,
            :day_of_week, :week_of_year
        )
        ON CONFLICT (date_key) DO NOTHING
        """
    )
    records = payload.to_dict(orient="records")
    with engine.begin() as conn:
        conn.execute(sql, records)


def _insert_fact_sales(engine: Engine, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    sql = text(
        """
        INSERT INTO retail.fact_sales (
            transaction_id, customer_id, product_key, date_key,
            quantity, price_per_unit, total_amount
        )
        VALUES (
            :transaction_id, :customer_id, :product_key, :date_key,
            :quantity, :price_per_unit, :total_amount
        )
        ON CONFLICT (transaction_id) DO NOTHING
        """
    )
    records = df.to_dict(orient="records")
    with engine.begin() as conn:
        result = conn.execute(sql, records)
    return result.rowcount if result.rowcount and result.rowcount > 0 else len(records)


def load_star_schema(
    frames: dict[str, pd.DataFrame],
    engine: Engine | None = None,
    incremental: bool = True,
) -> dict[str, int]:
    """
    Load dimensions then facts into PostgreSQL.
    When incremental=True, only facts beyond the watermark are inserted.
    """
    eng = engine or get_engine()
    init_schema(eng)

    dim_customer = frames["dim_customer"]
    dim_product = frames["dim_product"]
    dim_date = frames["dim_date"]
    fact_sales = frames["fact_sales"]

    last_txn = get_watermark(eng) if incremental else 0
    fact_incremental = filter_incremental(fact_sales, last_txn) if incremental else fact_sales

    if fact_incremental.empty:
        logger.info("No new fact rows to load")
        return {"fact_rows_loaded": 0, "watermark": last_txn}

    # Restrict dimensions to keys referenced by the incremental batch
    cust_ids = set(fact_incremental["customer_id"])
    date_keys = set(fact_incremental["date_key"])

    _upsert_dim_customer(eng, dim_customer[dim_customer["customer_id"].isin(cust_ids)])
    product_map_df = _upsert_dim_product(eng, dim_product)
    _upsert_dim_date(eng, dim_date[dim_date["date_key"].isin(date_keys)])

    # Remap product_key to DB-assigned keys (stable by category)
    category_by_key = dict(zip(dim_product["product_key"], dim_product["product_category"]))
    db_key_by_category = dict(
        zip(product_map_df["product_category"], product_map_df["product_key"])
    )
    fact_to_load = fact_incremental.copy()
    fact_to_load["product_key"] = fact_to_load["product_key"].map(
        lambda k: db_key_by_category[category_by_key[k]]
    )
    fact_to_load = fact_to_load[fact_to_load["product_key"].notna()]
    fact_to_load["product_key"] = fact_to_load["product_key"].astype(int)

    loaded = _insert_fact_sales(eng, fact_to_load)

    max_txn = int(fact_to_load["transaction_id"].max())
    # Resolve sale_date from dim_date for watermark
    max_date_key = int(fact_to_load["date_key"].max())
    max_date_row = dim_date.loc[dim_date["date_key"] == max_date_key, "sale_date"]
    last_date = max_date_row.iloc[0] if not max_date_row.empty else None
    update_watermark(eng, max_txn, last_date)

    logger.info("Loaded %s fact rows; watermark=%s", loaded, max_txn)
    return {"fact_rows_loaded": loaded, "watermark": max_txn}
