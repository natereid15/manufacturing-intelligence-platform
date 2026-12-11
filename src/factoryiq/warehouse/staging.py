"""Convert cleaned source rows into idempotent warehouse staging records."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from factoryiq.contracts import EventSource, load_schema


def row_to_staged_event(
    source: EventSource, row: dict[str, Any]
) -> tuple[str, str, datetime, dict[str, Any], str, int, int]:
    """Convert one cleaned Parquet row into a typed staging record."""
    payload = {field: row.get(field) for field in load_schema(source)["properties"]}
    event_id = payload.get("event_id")
    event_time = payload.get("event_time")
    if not isinstance(event_id, str) or not event_id:
        raise ValueError(f"{source.value} event has no event_id")
    if not isinstance(event_time, str):
        raise TypeError(f"{source.value} event {event_id} has an invalid event_time")

    timestamp = datetime.fromisoformat(event_time)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError(f"{source.value} event {event_id} has a timezone-naive event_time")

    topic = row.get("topic")
    partition = row.get("partition")
    offset = row.get("offset")
    if not isinstance(topic, str) or partition is None or offset is None:
        raise ValueError(f"{source.value} event {event_id} has incomplete Kafka metadata")

    return (
        source.value,
        event_id,
        timestamp.astimezone(UTC),
        payload,
        topic,
        int(partition),
        int(offset),
    )
