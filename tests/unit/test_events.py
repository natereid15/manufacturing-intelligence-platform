from datetime import UTC, datetime

import pytest
from jsonschema import ValidationError

from factoryiq.contracts import EventSource, load_schema, validate_event
from factoryiq.simulator.generator import MISSING_FIELDS, FaultRates, SyntheticFactory


@pytest.mark.parametrize("source", list(EventSource))
def test_generated_healthy_events_match_source_schema(source: EventSource) -> None:
    factory = SyntheticFactory(seed=7, fault_rates=FaultRates(0, 0, 0, 0))
    start = datetime(2025, 1, 1, tzinfo=UTC)

    events = list(factory.generate(source, 10, start_time=start))

    assert len(events) == 10
    for event in events:
        validate_event(source, event)


def test_fault_injection_is_repeatable_and_emits_invalid_anomaly() -> None:
    rates = FaultRates(anomaly=1, duplicate=0, late=0, missing=0)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    first = list(SyntheticFactory(seed=23, fault_rates=rates).generate(EventSource.SENSOR, 2, start))
    second = list(SyntheticFactory(seed=23, fault_rates=rates).generate(EventSource.SENSOR, 2, start))

    assert first == second
    with pytest.raises(ValidationError):
        validate_event(EventSource.SENSOR, first[0])


@pytest.mark.parametrize("source", list(EventSource))
def test_anomaly_injection_violates_source_schema(source: EventSource) -> None:
    rates = FaultRates(anomaly=1, duplicate=0, late=0, missing=0)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    event = next(SyntheticFactory(seed=5, fault_rates=rates).generate(source, 1, start))

    with pytest.raises(ValidationError):
        validate_event(source, event)


@pytest.mark.parametrize("source", list(EventSource))
def test_missing_value_injection_sets_nullable_measurement(source: EventSource) -> None:
    rates = FaultRates(anomaly=0, duplicate=0, late=0, missing=1)
    event = next(
        SyntheticFactory(seed=5, fault_rates=rates).generate(
            source, 1, datetime(2025, 1, 1, tzinfo=UTC)
        )
    )

    assert any(event[field] is None for field in MISSING_FIELDS[source])
    validate_event(source, event)


def test_contract_rejects_invalid_event_timestamp() -> None:
    event = next(
        SyntheticFactory(fault_rates=FaultRates(0, 0, 0, 0)).generate(
            EventSource.SENSOR, 1, datetime(2025, 1, 1, tzinfo=UTC)
        )
    )
    event["event_time"] = "not-a-timestamp"

    with pytest.raises(ValidationError):
        validate_event(EventSource.SENSOR, event)


def test_fault_injection_emits_nulls_late_records_and_duplicate_ids() -> None:
    rates = FaultRates(anomaly=0, duplicate=1, late=1, missing=1)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    events = list(SyntheticFactory(seed=4, fault_rates=rates).generate(EventSource.SENSOR, 1, start))

    assert len(events) == 2
    assert events[0] == events[1]
    assert events[0]["event_id"] == events[1]["event_id"]
    assert any(events[0][field] is None for field in MISSING_FIELDS[EventSource.SENSOR])
    assert events[0]["event_time"] < "2025-01-01T00:00:00Z"


def test_schema_loading_checks_each_contract() -> None:
    for source in EventSource:
        assert load_schema(source)["$schema"].endswith("2020-12/schema")


def test_generator_rejects_naive_start_time_and_invalid_rates() -> None:
    factory = SyntheticFactory(fault_rates=FaultRates(0, 0, 0, 0))
    with pytest.raises(ValueError, match="timezone"):
        list(factory.generate(EventSource.SENSOR, 1, datetime(2025, 1, 1)))
    with pytest.raises(ValueError, match="between 0 and 1"):
        FaultRates(anomaly=1.1)
