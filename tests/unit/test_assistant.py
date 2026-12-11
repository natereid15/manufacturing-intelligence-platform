from __future__ import annotations

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from typing import Self

import pytest

from factoryiq.assistant.anomaly import detect_anomalies
from factoryiq.assistant.service import (
    QUERY_TOOL,
    _json_value,
    execute_readonly_query,
    generate_analytics_query,
)
from factoryiq.assistant.sql_guard import MAX_ROWS, SQLValidationError, validate_readonly_sql
from factoryiq.config import Settings


def test_sql_guard_accepts_approved_query_and_adds_limit() -> None:
    validated = validate_readonly_sql(
        "SELECT line_name, SUM(units_produced) AS total "
        "FROM fact_production JOIN dim_line USING (line_key) "
        "GROUP BY line_name ORDER BY total DESC"
    )

    assert validated.endswith(f"LIMIT {MAX_ROWS}")


def test_sql_guard_clamps_large_limit() -> None:
    validated = validate_readonly_sql(
        "SELECT line_name FROM dim_line LIMIT 5000"
    )

    assert validated.endswith(f"LIMIT {MAX_ROWS}")


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("DELETE FROM fact_production", "Only SELECT"),
        (
            "SELECT line_name FROM dim_line; SELECT line_id FROM dim_line",
            "Exactly one SQL statement",
        ),
        ("SELECT * FROM dim_line", "Wildcard"),
        ("SELECT password FROM dim_line", "Column is not allowed"),
        ("SELECT line_id FROM staged_event", "Table is not allowed"),
        ("SELECT pg_sleep(1) FROM dim_line", "Function is not allowed"),
        ("SELECT line_id FROM dim_line OFFSET 1000000", "OFFSET"),
        (
            "SELECT line_name FROM dim_line JOIN fact_production USING (secret)",
            "Column is not allowed in join",
        ),
        ("SELECT line_id FROM dim_line FOR UPDATE", "row-locking"),
        (
            (
                "SELECT line_name FROM dim_line WHERE line_key IN "
                "(SELECT line_key FROM dim_line)"
            ),
            "Subqueries",
        ),
    ],
)
def test_sql_guard_rejects_unsafe_queries(sql: str, message: str) -> None:
    with pytest.raises(SQLValidationError, match=message):
        validate_readonly_sql(sql)


def test_sql_guard_requires_literal_positive_limit() -> None:
    with pytest.raises(SQLValidationError, match="positive integer literal"):
        validate_readonly_sql("SELECT line_name FROM dim_line LIMIT 1 + 1")
    with pytest.raises(SQLValidationError, match="greater than zero"):
        validate_readonly_sql("SELECT line_name FROM dim_line LIMIT 0")


def test_anomaly_detector_flags_extreme_value_and_caps_results() -> None:
    rows = [{"value": value} for value in (1, 1, 1, 1, 10)]

    flags = detect_anomalies(rows, max_flags=1)

    assert flags == [{"column": "value", "value": 10.0, "direction": "high", "z_score": 2.0}]


def test_anomaly_detector_ignores_small_or_constant_samples() -> None:
    assert detect_anomalies([{"value": 1}, {"value": 2}, {"value": 3}]) == []
    assert detect_anomalies([{"value": 5}] * 4) == []
    assert detect_anomalies(
        [{"machine_key": value} for value in (1, 1, 1, 1, 100)]
    ) == []


def test_query_generation_validates_structured_anthropic_response() -> None:
    response = SimpleNamespace(
        content=[
            SimpleNamespace(
                type="tool_use",
                name=QUERY_TOOL["name"],
                input={
                    "sql": "SELECT line_name FROM dim_line",
                    "explanation": "Lists production lines.",
                },
            )
        ]
    )
    create = lambda **_: response
    client = SimpleNamespace(messages=SimpleNamespace(create=create))

    sql, explanation = generate_analytics_query("List production lines", client)

    assert sql.endswith(f"LIMIT {MAX_ROWS}")
    assert explanation == "Lists production lines."


def test_query_generation_rejects_invalid_model_sql_before_execution() -> None:
    response = SimpleNamespace(
        content=[
            SimpleNamespace(
                type="tool_use",
                name=QUERY_TOOL["name"],
                input={"sql": "DROP TABLE dim_line", "explanation": "Unsafe."},
            )
        ]
    )
    client = SimpleNamespace(messages=SimpleNamespace(create=lambda **_: response))

    with pytest.raises(SQLValidationError, match="Only SELECT"):
        generate_analytics_query("Delete data", client)


def test_query_execution_uses_reader_credentials_and_readonly_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executed: list[str] = []
    connection_args: dict[str, object] = {}

    class FakeCursor:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, query: str) -> None:
            executed.append(query)

        def fetchmany(self, size: int) -> list[dict[str, str]]:
            assert size == MAX_ROWS
            return [{"line_name": "Line 1"}]

    class FakeConnection:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self, **_: object) -> FakeCursor:
            return FakeCursor()

    def fake_connect(**kwargs: object) -> FakeConnection:
        connection_args.update(kwargs)
        return FakeConnection()

    monkeypatch.setattr("factoryiq.assistant.service.psycopg.connect", fake_connect)
    monkeypatch.setenv("ASSISTANT_POSTGRES_USER", "factoryiq_readonly")
    monkeypatch.setenv("ASSISTANT_POSTGRES_PASSWORD", "test-only")

    rows = execute_readonly_query(
        "SELECT line_name FROM dim_line",
        settings=Settings.from_env({}),
    )

    assert connection_args["user"] == "factoryiq_readonly"
    assert connection_args["password"] == "test-only"
    assert executed[:2] == [
        "SET TRANSACTION READ ONLY",
        "SET LOCAL statement_timeout = '5s'",
    ]
    assert executed[2].endswith(f"LIMIT {MAX_ROWS}")
    assert rows == [{"line_name": "Line 1"}]


def test_query_execution_requires_dedicated_reader_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ASSISTANT_POSTGRES_USER", raising=False)
    monkeypatch.delenv("ASSISTANT_POSTGRES_PASSWORD", raising=False)

    with pytest.raises(ValueError, match="dedicated read-only"):
        execute_readonly_query(
            "SELECT line_name FROM dim_line",
            settings=Settings.from_env({}),
        )


def test_json_serializer_supports_dates_and_decimal_values() -> None:
    assert _json_value(date(2025, 1, 2)) == "2025-01-02"
    assert _json_value(Decimal("2.50")) == 2.5
