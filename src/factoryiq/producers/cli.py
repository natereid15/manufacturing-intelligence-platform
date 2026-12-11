"""Command-line entry point for generating and publishing synthetic events."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta

from factoryiq.config import Settings
from factoryiq.contracts import EventSource
from factoryiq.producers.kafka import KafkaEventProducer
from factoryiq.simulator.generator import FaultRates, SyntheticFactory

DEFAULT_INTERVAL_SECONDS = {
    EventSource.SENSOR: 5,
    EventSource.MACHINE_EVENT: 60,
    EventSource.INVENTORY: 300,
    EventSource.MAINTENANCE: 3600,
    EventSource.QUALITY: 300,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish synthetic FactoryIQ events to Kafka.")
    parser.add_argument("--source", choices=[source.value for source in EventSource], required=True)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--interval-seconds", type=float)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--duplicate-rate", type=float, default=0.02)
    parser.add_argument("--late-rate", type=float, default=0.05)
    parser.add_argument("--missing-rate", type=float, default=0.02)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.count < 0:
        raise SystemExit("--count must not be negative")
    if args.interval_seconds is not None and args.interval_seconds < 1:
        raise SystemExit("--interval-seconds must be at least one second")

    try:
        rates = FaultRates(
            anomaly=args.anomaly_rate,
            duplicate=args.duplicate_rate,
            late=args.late_rate,
            missing=args.missing_rate,
        )
    except ValueError as error:
        raise SystemExit(str(error)) from error

    source = EventSource(args.source)
    interval_seconds = (
        args.interval_seconds
        if args.interval_seconds is not None
        else DEFAULT_INTERVAL_SECONDS[source]
    )
    settings = Settings.from_env()
    factory = SyntheticFactory(seed=args.seed, fault_rates=rates)
    interval = timedelta(seconds=interval_seconds)
    events = factory.generate(
        source,
        args.count,
        start_time=datetime.now(UTC) - max(args.count - 1, 0) * interval,
        interval=interval,
    )
    published = KafkaEventProducer(settings.kafka_bootstrap_servers).publish(source, events)
    print(f"Published {published} {source.value} event(s) to {source.topic}")


if __name__ == "__main__":
    main()
