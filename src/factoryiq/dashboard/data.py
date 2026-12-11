"""Read-only PostgreSQL access for the Streamlit dashboard."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from factoryiq.config import Settings

QUERY_FILES = {
    "executive_summary.sql",
    "executive_line_performance.sql",
    "machine_overview.sql",
    "maintenance_overview.sql",
    "quality_trend.sql",
    "inventory_status.sql",
}
SQL_DIR = Path(__file__).resolve().parents[3] / "sql" / "queries"


def read_dashboard_query(filename: str) -> str:
    """Read an allowlisted dashboard SELECT query."""
    if filename not in QUERY_FILES:
        raise ValueError(f"Unknown dashboard query: {filename}")
    sql_dir = Path(os.environ.get("FACTORYIQ_SQL_DIR", SQL_DIR))
    return (sql_dir / filename).read_text(encoding="utf-8")


def fetch_dashboard_rows(filename: str) -> list[dict[str, Any]]:
    """Execute one static dashboard query in an enforced read-only transaction."""
    import psycopg
    from psycopg.rows import dict_row

    settings = Settings.from_env()
    with psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    ) as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute("SET TRANSACTION READ ONLY")
        cursor.execute("SET LOCAL statement_timeout = '10s'")
        cursor.execute(read_dashboard_query(filename))
        return list(cursor.fetchall())
