"""Kafka producer for versioned FactoryIQ JSON events."""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Producer

from factoryiq.contracts import Event, EventSource


class KafkaEventProducer:
    """Publish source events to their versioned Kafka topics as JSON."""

    def __init__(self, bootstrap_servers: str) -> None:
        if not bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must not be empty")
        self._producer = Producer({"bootstrap.servers": bootstrap_servers})

    def publish(
        self,
        source: EventSource,
        events: Iterable[Event],
        flush_timeout: float = 30,
    ) -> int:
        """Publish events and raise if any broker delivery fails or times out."""
        if flush_timeout <= 0:
            raise ValueError("flush_timeout must be greater than zero")

        delivered_errors: list[KafkaError] = []
        published = 0

        def on_delivery(error: KafkaError | None, _message: Any) -> None:
            if error is not None:
                delivered_errors.append(error)

        for event in events:
            key = self._message_key(event)
            payload = json.dumps(event, separators=(",", ":"), sort_keys=True)
            while True:
                try:
                    self._producer.produce(
                        source.topic,
                        key=key.encode("utf-8"),
                        value=payload.encode("utf-8"),
                        callback=on_delivery,
                    )
                    published += 1
                    break
                except BufferError:
                    self._producer.poll(0.1)
            self._producer.poll(0)

        remaining = self._producer.flush(flush_timeout)
        if remaining:
            raise TimeoutError(f"{remaining} Kafka message(s) were not delivered in time")
        if delivered_errors:
            raise KafkaException(delivered_errors[0])

        return published

    @staticmethod
    def _message_key(event: Event) -> str:
        for field in ("machine_id", "item_id", "work_order_id", "inspection_id", "event_id"):
            value = event.get(field)
            if value is not None:
                return str(value)
        raise ValueError("event must contain a source identifier or event_id")
