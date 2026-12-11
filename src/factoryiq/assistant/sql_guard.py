"""Validate model-proposed SQL against a narrow read-only warehouse contract."""

from __future__ import annotations

from sqlglot import exp, parse
from sqlglot.errors import ParseError

MAX_ROWS = 200
ALLOWED_FUNCTIONS = {
    "ABS",
    "AVG",
    "CEIL",
    "COALESCE",
    "COUNT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "DATE_PART",
    "DATE_TRUNC",
    "EXTRACT",
    "FLOOR",
    "GREATEST",
    "LEAST",
    "MAX",
    "MIN",
    "NULLIF",
    "NOW",
    "ROUND",
    "SUM",
}
APPROVED_SCHEMA: dict[str, set[str]] = {
    "dim_date": {
        "date_key",
        "calendar_date",
        "day_of_week",
        "day_name",
        "day_of_month",
        "day_of_year",
        "week_of_year",
        "month_number",
        "month_name",
        "quarter_number",
        "calendar_year",
        "is_weekend",
        "is_holiday",
    },
    "dim_line": {"line_key", "line_id", "line_name", "factory_id", "is_active"},
    "dim_machine": {
        "machine_key",
        "machine_id",
        "machine_name",
        "line_key",
        "commissioned_on",
        "is_active",
    },
    "dim_product": {
        "product_key",
        "product_id",
        "product_name",
        "product_family",
        "ideal_cycle_time_seconds",
        "material_cost_per_unit",
        "conversion_cost_per_unit",
        "is_active",
    },
    "dim_shift": {"shift_key", "shift_code", "shift_name", "start_time", "end_time"},
    "fact_production": {
        "production_key",
        "source_event_id",
        "date_key",
        "machine_key",
        "line_key",
        "product_key",
        "shift_key",
        "event_time",
        "units_produced",
        "good_units",
        "run_time_seconds",
        "planned_production_seconds",
        "ideal_cycle_time_seconds",
        "material_cost",
        "conversion_cost",
    },
    "fact_downtime": {
        "downtime_key",
        "source_event_id",
        "date_key",
        "machine_key",
        "line_key",
        "shift_key",
        "started_at",
        "ended_at",
        "duration_seconds",
        "downtime_type",
        "reason",
        "is_failure",
        "failure_code",
    },
    "fact_quality": {
        "quality_key",
        "source_event_id",
        "inspection_id",
        "date_key",
        "machine_key",
        "line_key",
        "product_key",
        "shift_key",
        "event_time",
        "units_inspected",
        "defects_count",
        "defect_type",
        "disposition",
    },
    "fact_maintenance": {
        "maintenance_key",
        "source_event_id",
        "work_order_id",
        "date_key",
        "machine_key",
        "line_key",
        "shift_key",
        "event_time",
        "completed_at",
        "maintenance_type",
        "status",
        "labor_hours",
        "labor_cost",
        "parts_cost",
        "failure_code",
    },
    "fact_inventory_snapshot": {
        "inventory_key",
        "source_event_id",
        "date_key",
        "snapshot_time",
        "item_id",
        "category",
        "quantity",
        "reorder_level",
        "unit_cost",
        "inventory_value",
    },
    "daily_line_kpi": {
        "date_key",
        "line_key",
        "planned_seconds",
        "run_seconds",
        "ideal_run_seconds",
        "units_produced",
        "good_units",
        "availability",
        "performance",
        "quality",
        "oee",
        "refreshed_at",
    },
    "machine_failure_risk": {
        "risk_key",
        "machine_key",
        "scored_at",
        "model_version",
        "risk_score",
        "predicted_failure_within_hours",
        "feature_snapshot",
    },
}


class SQLValidationError(ValueError):
    """Raised when a proposed analytics query exceeds the safe SQL contract."""


def schema_description() -> str:
    """Return the allowed tables and columns for the query-generation prompt."""
    return "\n".join(
        f"- {table}: {', '.join(sorted(columns))}"
        for table, columns in sorted(APPROVED_SCHEMA.items())
    )


def _query_tables(query: exp.Select) -> dict[str, str]:
    tables = list(query.find_all(exp.Table))
    if not tables:
        raise SQLValidationError("Query must read at least one approved warehouse table")

    aliases: dict[str, str] = {}
    for table in tables:
        name = table.name.lower()
        schema = table.db.lower() if table.db else None
        if table.catalog or schema not in (None, "public"):
            raise SQLValidationError("Only tables in the public schema are allowed")
        if name not in APPROVED_SCHEMA:
            raise SQLValidationError(f"Table is not allowed: {name}")
        alias = table.alias_or_name.lower()
        if alias in aliases and aliases[alias] != name:
            raise SQLValidationError(f"Table alias is ambiguous: {alias}")
        aliases[alias] = name
        aliases[name] = name
    return aliases


def _validate_columns(query: exp.Select, table_aliases: dict[str, str]) -> None:
    table_names = set(table_aliases.values())
    output_aliases = {
        projection.alias.lower()
        for projection in query.expressions
        if isinstance(projection, exp.Alias)
    }

    for join in query.args.get("joins") or []:
        for identifier in join.args.get("using") or []:
            name = identifier.name.lower()
            if not any(name in APPROVED_SCHEMA[table] for table in table_names):
                raise SQLValidationError(f"Column is not allowed in join: {name}")

    for projection in query.expressions:
        if isinstance(projection, exp.Star) or (
            isinstance(projection, exp.Column) and projection.is_star
        ):
            raise SQLValidationError("Wildcard projections are not allowed")

    for column in query.find_all(exp.Column):
        if column.is_star:
            continue
        name = column.name.lower()
        if not column.table and name in output_aliases:
            continue
        if column.table:
            table = table_aliases.get(column.table.lower())
            if table is None:
                raise SQLValidationError(f"Unknown table alias: {column.table}")
            if name not in APPROVED_SCHEMA[table]:
                raise SQLValidationError(f"Column is not allowed: {table}.{name}")
            continue

        candidates = [
            table for table in table_names if name in APPROVED_SCHEMA[table]
        ]
        if not candidates:
            raise SQLValidationError(f"Column is not allowed: {name}")
        if len(candidates) > 1:
            raise SQLValidationError(f"Qualify ambiguous column references: {name}")


def validate_readonly_sql(sql: str, max_rows: int = MAX_ROWS) -> str:
    """Allow one bounded SELECT over approved tables, columns, and functions."""
    if not sql.strip():
        raise SQLValidationError("SQL query must not be empty")
    if max_rows < 1:
        raise ValueError("max_rows must be greater than zero")
    try:
        statements = parse(sql, read="postgres")
    except ParseError as error:
        raise SQLValidationError(f"Could not parse SQL: {error}") from error
    if len(statements) != 1 or statements[0] is None:
        raise SQLValidationError("Exactly one SQL statement is allowed")

    query = statements[0]
    if not isinstance(query, exp.Select):
        raise SQLValidationError("Only SELECT statements are allowed")
    if len(list(query.find_all(exp.Select))) > 1:
        raise SQLValidationError("Subqueries and common table expressions are not allowed")
    if query.args.get("into") or query.args.get("locks"):
        raise SQLValidationError("SELECT INTO and row-locking clauses are not allowed")
    if query.args.get("offset"):
        raise SQLValidationError("OFFSET is not allowed")

    aliases = _query_tables(query)
    _validate_columns(query, aliases)
    for function in query.find_all(exp.Func):
        function_name = function.sql_name().upper()
        if function_name not in ALLOWED_FUNCTIONS:
            raise SQLValidationError(f"Function is not allowed: {function_name}")

    limit = query.args.get("limit")
    if limit is None:
        query.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))
    else:
        limit_value = limit.expression
        if not isinstance(limit_value, exp.Literal) or not limit_value.is_int:
            raise SQLValidationError("LIMIT must be a positive integer literal")
        requested_rows = int(limit_value.this)
        if requested_rows < 1:
            raise SQLValidationError("LIMIT must be greater than zero")
        if requested_rows > max_rows:
            query.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))

    return query.sql(dialect="postgres")
