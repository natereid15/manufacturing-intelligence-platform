import json
from datetime import UTC, datetime, timedelta

import pytest

from factoryiq.contracts import EventSource
from factoryiq.simulator.generator import FaultRates, SyntheticFactory
from factoryiq.streaming.validation import validate_payload


def sensor_payload() -> str:
    event = next(
        SyntheticFactory(fault_rates=FaultRates(0, 0, 0, 0)).generate(
            EventSource.SENSOR, 1, datetime(2025, 1, 1, tzinfo=UTC)
        )
    )
    return json.dumps(event)


def test_payload_validator_accepts_valid_event() -> None:
    now = datetime(2025, 1, 1, tzinfo=UTC)

    assert validate_payload(EventSource.SENSOR, sensor_payload(), now=now) is None


@pytest.mark.parametrize(
    ("raw_payload", "expected_reason"),
    [
        ("{not-json", "invalid JSON"),
        ("NaN", "invalid JSON"),
        ("[]", "JSON object"),
        (None, "payload is null"),
    ],
)
def test_payload_validator_rejects_malformed_input(
    raw_payload: str | None, expected_reason: str
) -> None:
    assert expected_reason in (validate_payload(EventSource.SENSOR, raw_payload) or "")


def test_payload_validator_reports_missing_measurements() -> None:
    event = json.loads(sensor_payload())
    event["vibration_mm_s"] = None

    reason = validate_payload(
        EventSource.SENSOR,
        json.dumps(event),
        now=datetime(2025, 1, 1, tzinfo=UTC),
    )

    assert reason == "missing required measurement(s): vibration_mm_s"


def test_payload_validator_rejects_out_of_range_event() -> None:
    event = json.loads(sensor_payload())
    event["temperature_c"] = 160

    reason = validate_payload(
        EventSource.SENSOR,
        json.dumps(event),
        now=datetime(2025, 1, 1, tzinfo=UTC),
    )

    assert reason is not None
    assert "schema validation failed" in reason


@pytest.mark.parametrize(
    ("source", "field", "value", "related_field", "related_value", "expected_reason"),
    [
        (
            EventSource.MACHINE_EVENT,
            "good_units",
            2,
            "units_produced",
            1,
            "good_units exceeds units_produced",
        ),
        (
            EventSource.QUALITY,
            "defects_count",
            3,
            "units_inspected",
            2,
            "defects_count exceeds units_inspected",
        ),
    ],
)
def test_payload_validator_rejects_fact_constraint_violations(
    source: EventSource,
    field: str,
    value: int,
    related_field: str,
    related_value: int,
    expected_reason: str,
) -> None:
    event = next(
        SyntheticFactory(fault_rates=FaultRates(0, 0, 0, 0)).generate(
            source, 1, datetime(2025, 1, 1, tzinfo=UTC)
        )
    )
    event[field] = value
    event[related_field] = related_value

    reason = validate_payload(
        source,
        json.dumps(event),
        now=datetime(2025, 1, 1, tzinfo=UTC),
    )

    assert reason == expected_reason


def test_payload_validator_rejects_late_event() -> None:
    event = json.loads(sensor_payload())
    now = datetime(2025, 1, 1, 0, 10, tzinfo=UTC)

    reason = validate_payload(
        EventSource.SENSOR,
        json.dumps(event),
        now=now,
        max_lateness=timedelta(minutes=5),
    )

    assert reason == "event is late by more than 0:05:00"


def test_payload_validator_requires_timezone_aware_now() -> None:
    with pytest.raises(ValueError, match="timezone"):
        validate_payload(
            EventSource.SENSOR,
            sensor_payload(),
            now=datetime(2025, 1, 1),
        )
