"""Create local PostgreSQL role and database for the retail DW (no Docker)."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

ADMIN_URL = os.getenv(
    "POSTGRES_ADMIN_URL",
    "postgresql+psycopg2://postgres:postgres@localhost:5432/postgres",
)
USER = os.getenv("POSTGRES_USER", "retail")
PASSWORD = os.getenv("POSTGRES_PASSWORD", "retail_pass")
DB = os.getenv("POSTGRES_DB", "retail_dw")


def _safe_ident(value: str, label: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Unsafe {label}: {value!r}")
    return value


def main() -> None:
    user = _safe_ident(USER, "POSTGRES_USER")
    db = _safe_ident(DB, "POSTGRES_DB")
    escaped_pw = PASSWORD.replace("'", "''")

    engine = create_engine(ADMIN_URL, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM pg_roles WHERE rolname = :u"),
            {"u": user},
        ).scalar()
        if not exists:
            conn.execute(
                text(f"CREATE ROLE {user} LOGIN PASSWORD '{escaped_pw}'")
            )
            print(f"Created role {user}")
        else:
            print(f"Role {user} already exists")

        db_exists = conn.execute(
            text("SELECT 1 FROM pg_database WHERE datname = :d"),
            {"d": db},
        ).scalar()
        if not db_exists:
            conn.execute(text(f"CREATE DATABASE {db} OWNER {user}"))
            print(f"Created database {db}")
        else:
            print(f"Database {db} already exists")

    db_url = (
        f"postgresql+psycopg2://{user}:{PASSWORD}"
        f"@{os.getenv('POSTGRES_HOST', 'localhost')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/{db}"
    )
    dw = create_engine(db_url)
    with dw.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS retail"))
        conn.execute(text(f"GRANT ALL ON SCHEMA retail TO {user}"))
    print("Schema retail ready. Next: python -m etl.pipeline")


if __name__ == "__main__":
    main()
