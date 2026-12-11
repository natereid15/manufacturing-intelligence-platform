"""Merge staged events into warehouse fact tables idempotently."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from factoryiq.config import Settings

if TYPE_CHECKING:
    import psycopg

SQL_DIR = Path(__file__).resolve().parents[3] / "sql" / "queries"
SOURCE_REQUIREMENTS = {
    "machine_event": (True, True, True, True),
    "quality": (True, True, True, True),
    "maintenance": (True, False, False, True),
    "inventory": (False, False, False, False),
}


def _read_sql(filename: str) -> str:
    sql_dir = Path(os.environ.get("FACTORYIQ_SQL_DIR", SQL_DIR))
    return (sql_dir / filename).read_text(encoding="utf-8")


def _assert_dimension_coverage(
    cursor: psycopg.Cursor,
    source: str,
    start: datetime,
    end: datetime,
    needs_machine: bool,
    needs_line: bool,
    needs_product: bool,
    needs_shift: bool,
) -> None:
    cursor.execute(
        _read_sql("dimension_coverage.sql"),
        {
            "source": source,
            "start": start,
            "end": end,
            "needs_machine": needs_machine,
            "needs_line": needs_line,
            "needs_product": needs_product,
            "needs_shift": needs_shift,
        },
    )
    unmapped = cursor.fetchone()[0]
    if unmapped:
        raise ValueError(
            f"{unmapped} staged {source} event(s) have no matching warehouse dimensions"
        )


def load_warehouse_facts(
    start: datetime,
    end: datetime,
    settings: Settings | None = None,
    labor_rate_per_hour: float = 45.0,
) -> dict[str, int]:
    """Transform staged source records to facts within the half-open time interval."""
    import psycopg

    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ValueError("start and end must be timezone-aware and end must follow start")
    if labor_rate_per_hour < 0:
        raise ValueError("labor_rate_per_hour must not be negative")

    config = settings or Settings.from_env()
    loaded: dict[str, int] = {}
    with psycopg.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    ) as connection, connection.cursor() as cursor:
        for source, requirements in SOURCE_REQUIREMENTS.items():
            _assert_dimension_coverage(cursor, source, start, end, *requirements)

        for source, filename in (
            ("machine_event", "load_production.sql"),
            ("machine_event", "load_downtime.sql"),
            ("quality", "load_quality.sql"),
            ("maintenance", "load_maintenance.sql"),
            ("inventory", "load_inventory.sql"),
        ):
            cursor.execute(
                _read_sql(filename),
                {
                    "start": start,
                    "end": end,
                    "labor_rate": labor_rate_per_hour,
                },
            )
            loaded[filename.removeprefix("load_").removesuffix(".sql")] = cursor.rowcount

    return loaded
