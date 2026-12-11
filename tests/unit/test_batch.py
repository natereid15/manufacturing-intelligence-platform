from argparse import ArgumentTypeError
from datetime import UTC, datetime

import pytest

from factoryiq.batch.cli import _parse_timestamp
from factoryiq.contracts import EventSource
from factoryiq.warehouse.staging import row_to_staged_event


def test_row_to_staged_event_extracts_schema_payload_and_kafka_position() -> None:
    event_time = "2025-03-04T05:06:07Z"
    row = {
        "event_id": "sensor-1",
        "event_time": event_time,
        "schema_version": "1.0",
        "machine_id": "M-100",
        "line_id": "L-1",
        "temperature_c": 70.0,
        "vibration_mm_s": 1.0,
        "pressure_bar": 6.0,
        "rpm": 1500,
        "power_kw": 4.0,
        "topic": "factory.sensors.v1",
        "partition": 2,
        "offset": 99,
        "event_date": "2025-03-04",
    }

    staged = row_to_staged_event(EventSource.SENSOR, row)

    assert staged == (
        "sensor",
        "sensor-1",
        datetime(2025, 3, 4, 5, 6, 7, tzinfo=UTC),
        {
            "event_id": "sensor-1",
            "event_time": event_time,
            "schema_version": "1.0",
            "machine_id": "M-100",
            "line_id": "L-1",
            "temperature_c": 70.0,
            "vibration_mm_s": 1.0,
            "pressure_bar": 6.0,
            "rpm": 1500,
            "power_kw": 4.0,
        },
        "factory.sensors.v1",
        2,
        99,
    )


@pytest.mark.parametrize(
    ("field", "value", "exception", "message"),
    [
        ("event_id", None, ValueError, "no event_id"),
        ("event_time", None, TypeError, "event_time"),
        ("event_time", "2025-03-04T05:06:07", None, "timezone-naive"),
    ],
)
def test_row_to_staged_event_rejects_missing_or_naive_identity(
    field: str,
    value: str | None,
    exception: type[Exception] | None,
    message: str,
) -> None:
    row = {
        "event_id": "sensor-1",
        "event_time": "2025-03-04T05:06:07Z",
        "schema_version": "1.0",
        "topic": "factory.sensors.v1",
        "partition": 0,
        "offset": 1,
        field: value,
    }

    with pytest.raises(exception or ValueError, match=message):
        row_to_staged_event(EventSource.SENSOR, row)


def test_batch_cli_timestamp_requires_timezone() -> None:
    with pytest.raises(ArgumentTypeError, match="timestamp must include a timezone"):
        _parse_timestamp("2025-03-04T05:06:07")

    assert _parse_timestamp("2025-03-04T05:06:07+02:00") == datetime(
        2025, 3, 4, 3, 6, 7, tzinfo=UTC
    )
