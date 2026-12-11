import json
from collections.abc import Callable

import pytest

from factoryiq.contracts import EventSource
from factoryiq.producers import kafka


def test_producer_serializes_events_to_source_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    produced: list[tuple[str, bytes, bytes]] = []

    class FakeProducer:
        def __init__(self, _config: dict[str, str]) -> None:
            pass

        def produce(
            self,
            topic: str,
            key: bytes,
            value: bytes,
            callback: Callable[[object | None, object], None],
        ) -> None:
            produced.append((topic, key, value))
            callback(None, None)

        def poll(self, _timeout: float) -> None:
            pass

        def flush(self, _timeout: float) -> int:
            return 0

    monkeypatch.setattr(kafka, "Producer", FakeProducer)
    producer = kafka.KafkaEventProducer("localhost:9092")
    event = {"event_id": "sensor-1", "machine_id": "M-100", "temperature_c": 72.5}

    published = producer.publish(EventSource.SENSOR, [event])

    assert published == 1
    assert produced[0][0] == "factory.sensors.v1"
    assert produced[0][1] == b"M-100"
    assert json.loads(produced[0][2]) == event


def test_producer_raises_when_flush_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    class PendingProducer:
        def __init__(self, _config: dict[str, str]) -> None:
            pass

        def produce(self, _topic: str, **_kwargs: object) -> None:
            pass

        def poll(self, _timeout: float) -> None:
            pass

        def flush(self, _timeout: float) -> int:
            return 1

    monkeypatch.setattr(kafka, "Producer", PendingProducer)
    producer = kafka.KafkaEventProducer("localhost:9092")

    with pytest.raises(TimeoutError, match="not delivered in time"):
        producer.publish(EventSource.SENSOR, [{"event_id": "sensor-1"}])
