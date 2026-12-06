"""Task 3: Clean missing values, duplicates, and inconsistent records."""

from __future__ import annotations

import logging

import pandas as pd

logger = logging.getLogger(__name__)

VALID_GENDERS = {"Male", "Female"}
VALID_CATEGORIES = {"Beauty", "Clothing", "Electronics"}


def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """Clean missing values, duplicates, and inconsistent records."""
    working = df.copy()
    initial = len(working)
    logger.info("Cleaning %s raw rows", initial)

    # Standardize text fields
    for col in ("customer_id", "gender", "product_category"):
        if col in working.columns:
            working[col] = working[col].astype(str).str.strip()

    working["gender"] = working["gender"].str.title()
    working["product_category"] = working["product_category"].str.title()

    # Parse dates; drop unparseable
    working["sale_date"] = pd.to_datetime(working["sale_date"], errors="coerce")
    bad_dates = working["sale_date"].isna().sum()
    if bad_dates:
        logger.warning("Dropping %s rows with invalid dates", bad_dates)
        working = working.dropna(subset=["sale_date"])

    # Coerce numerics
    for col in ("transaction_id", "age", "quantity", "price_per_unit", "total_amount"):
        working[col] = pd.to_numeric(working[col], errors="coerce")

    # Drop rows missing critical fields
    critical = [
        "transaction_id",
        "sale_date",
        "customer_id",
        "gender",
        "age",
        "product_category",
        "quantity",
        "price_per_unit",
        "total_amount",
    ]
    before_null = len(working)
    working = working.dropna(subset=critical)
    null_dropped = before_null - len(working)
    if null_dropped:
        logger.warning("Dropped %s rows with missing critical values", null_dropped)

    # Remove exact duplicates and duplicate transaction IDs (keep first)
    before_dup = len(working)
    working = working.drop_duplicates()
    working = working.drop_duplicates(subset=["transaction_id"], keep="first")
    dup_dropped = before_dup - len(working)
    if dup_dropped:
        logger.warning("Dropped %s duplicate rows", dup_dropped)

    # Inconsistent domain values
    invalid_gender = ~working["gender"].isin(VALID_GENDERS)
    invalid_category = ~working["product_category"].isin(VALID_CATEGORIES)
    invalid_qty = working["quantity"] <= 0
    invalid_price = working["price_per_unit"] <= 0
    invalid_age = (working["age"] < 1) | (working["age"] > 120)
    expected_total = working["quantity"] * working["price_per_unit"]
    invalid_total = working["total_amount"] != expected_total

    inconsistent = (
        invalid_gender
        | invalid_category
        | invalid_qty
        | invalid_price
        | invalid_age
        | invalid_total
    )
    inconsistent_count = int(inconsistent.sum())
    if inconsistent_count:
        logger.warning("Dropping %s inconsistent records", inconsistent_count)
        working = working.loc[~inconsistent].copy()

    # Final types
    working["transaction_id"] = working["transaction_id"].astype(int)
    working["age"] = working["age"].astype(int)
    working["quantity"] = working["quantity"].astype(int)
    working["price_per_unit"] = working["price_per_unit"].astype(float)
    working["total_amount"] = working["total_amount"].astype(float)
    working["sale_date"] = working["sale_date"].dt.normalize()

    logger.info(
        "Cleaning complete: %s -> %s rows (removed %s)",
        initial,
        len(working),
        initial - len(working),
    )
    return working.reset_index(drop=True)


def build_star_frames(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Task 5 helper: build dimension and fact DataFrames from cleaned sales."""
    dim_customer = (
        df[["customer_id", "gender", "age"]]
        .drop_duplicates(subset=["customer_id"])
        .sort_values("customer_id")
        .reset_index(drop=True)
    )

    dim_product = (
        df[["product_category"]]
        .drop_duplicates()
        .sort_values("product_category")
        .reset_index(drop=True)
    )
    dim_product.insert(0, "product_key", range(1, len(dim_product) + 1))

    dates = pd.to_datetime(df["sale_date"].unique())
    dim_date = pd.DataFrame({"sale_date": sorted(dates)})
    dim_date["date_key"] = dim_date["sale_date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["year"] = dim_date["sale_date"].dt.year
    dim_date["quarter"] = dim_date["sale_date"].dt.quarter
    dim_date["month"] = dim_date["sale_date"].dt.month
    dim_date["day"] = dim_date["sale_date"].dt.day
    dim_date["day_of_week"] = dim_date["sale_date"].dt.day_name()
    dim_date["week_of_year"] = dim_date["sale_date"].dt.isocalendar().week.astype(int)

    product_map = dict(
        zip(dim_product["product_category"], dim_product["product_key"])
    )
    fact_sales = df.copy()
    fact_sales["product_key"] = fact_sales["product_category"].map(product_map)
    fact_sales["date_key"] = (
        pd.to_datetime(fact_sales["sale_date"]).dt.strftime("%Y%m%d").astype(int)
    )
    fact_sales = fact_sales[
        [
            "transaction_id",
            "customer_id",
            "product_key",
            "date_key",
            "quantity",
            "price_per_unit",
            "total_amount",
        ]
    ].copy()

    return {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_date": dim_date,
        "fact_sales": fact_sales,
    }
