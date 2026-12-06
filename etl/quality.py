"""Task 6: Basic data quality checks for cleaned data and loaded warehouse."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import pandas as pd
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


@dataclass
class QualityReport:
    passed: bool = True
    checks: list[dict] = field(default_factory=list)

    def add(self, name: str, ok: bool, detail: str) -> None:
        self.checks.append({"name": name, "passed": ok, "detail": detail})
        if not ok:
            self.passed = False
        level = logging.INFO if ok else logging.ERROR
        logger.log(level, "DQ [%s] %s - %s", "PASS" if ok else "FAIL", name, detail)


def run_dataframe_quality_checks(df: pd.DataFrame) -> QualityReport:
    """Validate cleaned DataFrame before load."""
    report = QualityReport()

    report.add(
        "not_empty",
        not df.empty,
        f"row_count={len(df)}",
    )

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
    nulls = {c: int(df[c].isna().sum()) for c in critical if c in df.columns}
    report.add(
        "no_nulls_critical",
        all(v == 0 for v in nulls.values()),
        f"null_counts={nulls}",
    )

    dup_txn = int(df["transaction_id"].duplicated().sum()) if "transaction_id" in df else -1
    report.add(
        "unique_transaction_id",
        dup_txn == 0,
        f"duplicate_transaction_ids={dup_txn}",
    )

    if {"quantity", "price_per_unit", "total_amount"}.issubset(df.columns):
        bad_math = int(
            (df["quantity"] * df["price_per_unit"] != df["total_amount"]).sum()
        )
        report.add(
            "amount_equals_qty_times_price",
            bad_math == 0,
            f"mismatched_totals={bad_math}",
        )

    if "quantity" in df.columns:
        bad_qty = int((df["quantity"] <= 0).sum())
        report.add("positive_quantity", bad_qty == 0, f"non_positive={bad_qty}")

    if "price_per_unit" in df.columns:
        bad_price = int((df["price_per_unit"] <= 0).sum())
        report.add("positive_price", bad_price == 0, f"non_positive={bad_price}")

    return report


def run_warehouse_quality_checks(engine: Engine) -> QualityReport:
    """Validate loaded star schema integrity."""
    report = QualityReport()

    with engine.connect() as conn:
        fact_count = int(
            pd.read_sql("SELECT COUNT(*) AS c FROM retail.fact_sales", conn)["c"].iloc[0]
        )
        orphan_customers = int(
            pd.read_sql(
                """
                SELECT COUNT(*) AS c
                FROM retail.fact_sales f
                LEFT JOIN retail.dim_customer c ON f.customer_id = c.customer_id
                WHERE c.customer_id IS NULL
                """,
                conn,
            )["c"].iloc[0]
        )
        orphan_products = int(
            pd.read_sql(
                """
                SELECT COUNT(*) AS c
                FROM retail.fact_sales f
                LEFT JOIN retail.dim_product p ON f.product_key = p.product_key
                WHERE p.product_key IS NULL
                """,
                conn,
            )["c"].iloc[0]
        )
        orphan_dates = int(
            pd.read_sql(
                """
                SELECT COUNT(*) AS c
                FROM retail.fact_sales f
                LEFT JOIN retail.dim_date d ON f.date_key = d.date_key
                WHERE d.date_key IS NULL
                """,
                conn,
            )["c"].iloc[0]
        )
        bad_totals = int(
            pd.read_sql(
                """
                SELECT COUNT(*) AS c
                FROM retail.fact_sales
                WHERE total_amount <> (quantity * price_per_unit)
                """,
                conn,
            )["c"].iloc[0]
        )

    report.add("fact_table_not_empty", fact_count > 0, f"fact_rows={fact_count}")
    report.add(
        "no_orphan_customers",
        orphan_customers == 0,
        f"orphans={orphan_customers}",
    )
    report.add(
        "no_orphan_products",
        orphan_products == 0,
        f"orphans={orphan_products}",
    )
    report.add("no_orphan_dates", orphan_dates == 0, f"orphans={orphan_dates}")
    report.add("fact_amount_integrity", bad_totals == 0, f"bad_totals={bad_totals}")

    return report
