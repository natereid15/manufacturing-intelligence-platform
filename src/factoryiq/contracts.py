"""Versioned JSON event contracts and validation helpers."""

from __future__ import annotations

import json
from enum import StrEnum
from functools import lru_cache
from importlib.resources import files
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

Event = dict[str, str | int | float | None]
FORMAT_CHECKER = FormatChecker()


class EventSource(StrEnum):
    """Source-specific event topics supported by FactoryIQ."""

    SENSOR = "sensor"
    MACHINE_EVENT = "machine_event"
    INVENTORY = "inventory"
    MAINTENANCE = "maintenance"
    QUALITY = "quality"

    @property
    def topic(self) -> str:
        """Return the versioned Kafka topic for this event source."""
        return {
            EventSource.SENSOR: "factory.sensors.v1",
            EventSource.MACHINE_EVENT: "factory.machine-events.v1",
            EventSource.INVENTORY: "factory.inventory.v1",
            EventSource.MAINTENANCE: "factory.maintenance.v1",
            EventSource.QUALITY: "factory.quality.v1",
        }[self]


@lru_cache(maxsize=len(EventSource))
def load_schema(source: EventSource) -> dict[str, Any]:
    """Load and check the packaged JSON Schema for an event source."""
    schema_path = files("factoryiq").joinpath("schemas", f"{source.value}.json")
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return schema


def validate_event(source: EventSource, event: Event) -> None:
    """Raise ``jsonschema.ValidationError`` when an event violates its contract."""
    Draft202012Validator(load_schema(source), format_checker=FORMAT_CHECKER).validate(event)
