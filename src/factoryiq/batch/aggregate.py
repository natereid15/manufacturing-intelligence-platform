"""Refresh daily warehouse aggregates for one backfill interval."""

from __future__ import annotations

from datetime import datetime

from factoryiq.batch.transform import _read_sql
from factoryiq.config import Settings


def refresh_daily_line_kpis(
    start: datetime,
    end: datetime,
    settings: Settings | None = None,
) -> int:
    """Recompute and upsert line-level OEE components for dates in ``[start, end)``."""
    import psycopg

    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ValueError("start and end must be timezone-aware and end must follow start")

    config = settings or Settings.from_env()
    with psycopg.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    ) as connection, connection.cursor() as cursor:
        cursor.execute(
            _read_sql("refresh_daily_line_kpi.sql"),
            {"start": start, "end": end},
        )
        return cursor.rowcount
