"""Reusable event validation for streaming and batch quality checks."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from jsonschema import ValidationError

from factoryiq.contracts import EventSource, validate_event
from factoryiq.simulator.generator import MISSING_FIELDS


def parse_json_payload(raw_payload: str) -> Any:
    """Parse strict JSON, rejecting JavaScript-style NaN and Infinity tokens."""
    def reject_constant(value: str) -> None:
        raise ValueError(f"non-standard JSON constant: {value}")

    return json.loads(raw_payload, parse_constant=reject_constant)


def validate_payload(
    source: EventSource,
    raw_payload: str | None,
    *,
    now: datetime | None = None,
    max_lateness: timedelta = timedelta(minutes=5),
) -> str | None:
    """Return a rejection reason, or ``None`` for a schema-valid, timely event."""
    if max_lateness < timedelta(0):
        raise ValueError("max_lateness must not be negative")
    if raw_payload is None:
        return "payload is null"

    try:
        event: Any = parse_json_payload(raw_payload)
    except ValueError as error:
        return f"invalid JSON: {error}"
    if not isinstance(event, dict):
        return "event payload must be a JSON object"

    try:
        validate_event(source, event)
    except ValidationError as error:
        return f"schema validation failed: {error.message}"

    missing = [field for field in MISSING_FIELDS[source] if event.get(field) is None]
    if missing:
        return f"missing required measurement(s): {', '.join(missing)}"

    if (
        source is EventSource.MACHINE_EVENT
        and event["good_units"] > event["units_produced"]
    ):
        return "good_units exceeds units_produced"
    if (
        source is EventSource.QUALITY
        and event["defects_count"] > event["units_inspected"]
    ):
        return "defects_count exceeds units_inspected"

    event_time = datetime.fromisoformat(event["event_time"])
    current_time = now or datetime.now(UTC)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("now must include a timezone")
    if event_time < current_time - max_lateness:
        return f"event is late by more than {max_lateness}"

    return None
