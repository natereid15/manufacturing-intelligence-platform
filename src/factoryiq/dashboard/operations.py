"""Read recent Kafka events to present the live machine and line state."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from factoryiq.config import Settings
from factoryiq.contracts import EventSource

LOGGER = logging.getLogger("factoryiq.dashboard.operations")
MAX_MESSAGES_PER_PARTITION = 500
KAFKA_READ_TIMEOUT_SECONDS = 2.0


class KafkaTopicUnavailableError(RuntimeError):
    """Raised when an expected FactoryIQ source topic is not present."""


def read_recent_kafka_events(
    source: EventSource,
    settings: Settings | None = None,
    max_messages_per_partition: int = MAX_MESSAGES_PER_PARTITION,
    timeout_seconds: float = KAFKA_READ_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Read a bounded tail of a topic without committing consumer offsets."""
    from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

    if max_messages_per_partition <= 0:
        raise ValueError("max_messages_per_partition must be greater than zero")
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be greater than zero")

    config = settings or Settings.from_env()
    consumer = Consumer(
        {
            "bootstrap.servers": config.kafka_bootstrap_servers,
            "group.id": "factoryiq-dashboard-readonly",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "error",
        }
    )
    events: list[dict[str, Any]] = []
    try:
        metadata = consumer.list_topics(source.topic, timeout=timeout_seconds)
        topic_metadata = metadata.topics.get(source.topic)
        if topic_metadata is None:
            raise KafkaTopicUnavailableError(f"Kafka topic {source.topic} was not found")
        if topic_metadata.error is not None:
            raise KafkaException(topic_metadata.error)

        assignments = []
        targets: dict[tuple[str, int], int] = {}
        for partition in topic_metadata.partitions:
            topic_partition = TopicPartition(source.topic, partition)
            low, high = consumer.get_watermark_offsets(
                topic_partition,
                timeout=timeout_seconds,
            )
            start_offset = max(low, high - max_messages_per_partition)
            if start_offset < high:
                assignments.append(TopicPartition(source.topic, partition, start_offset))
                targets[(source.topic, partition)] = high
        if not assignments:
            return events

        consumer.assign(assignments)
        deadline = time.monotonic() + timeout_seconds
        while targets and time.monotonic() < deadline:
            message = consumer.poll(min(0.25, max(0.0, deadline - time.monotonic())))
            if message is None:
                continue
            partition_key = (message.topic(), message.partition())
            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    targets.pop(partition_key, None)
                    continue
                raise KafkaException(error)

            try:
                payload = json.loads(message.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                LOGGER.warning(
                    "Skipping invalid live %s Kafka payload at %s[%d]@%d: %s",
                    source.value,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                    error,
                )
                payload = None
            if isinstance(payload, dict):
                events.append(payload)
            elif payload is not None:
                LOGGER.warning(
                    "Skipping non-object live %s Kafka payload at %s[%d]@%d",
                    source.value,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )
            if message.offset() >= targets.get(partition_key, 0) - 1:
                targets.pop(partition_key, None)
    finally:
        consumer.close()
    return events


def _event_timestamp(event: dict[str, Any]) -> datetime | None:
    value = event.get("event_time")
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        return None
    return timestamp.astimezone(UTC)


def _latest_by_machine(events: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    timestamps: dict[str, datetime] = {}
    for event in events:
        machine_id = event.get("machine_id")
        timestamp = _event_timestamp(event)
        if not isinstance(machine_id, str) or timestamp is None:
            continue
        if machine_id not in timestamps or timestamp > timestamps[machine_id]:
            latest[machine_id] = event
            timestamps[machine_id] = timestamp
    return latest


def combine_live_machine_state(
    machine_events: Iterable[dict[str, Any]],
    sensor_events: Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Join the newest machine status and sensor event per machine."""
    machine_latest = _latest_by_machine(machine_events)
    sensor_latest = _latest_by_machine(sensor_events)
    rows = []
    for machine_id in sorted(machine_latest.keys() | sensor_latest.keys()):
        machine = machine_latest.get(machine_id, {})
        sensor = sensor_latest.get(machine_id, {})
        rows.append(
            {
                "machine_id": machine_id,
                "line_id": machine.get("line_id") or sensor.get("line_id"),
                "status": machine.get("status", "unknown"),
                "machine_event_time": _event_timestamp(machine) if machine else None,
                "sensor_event_time": _event_timestamp(sensor) if sensor else None,
                "temperature_c": sensor.get("temperature_c"),
                "vibration_mm_s": sensor.get("vibration_mm_s"),
                "pressure_bar": sensor.get("pressure_bar"),
                "rpm": sensor.get("rpm"),
                "power_kw": sensor.get("power_kw"),
            }
        )
    return rows
