"""Run FactoryIQ lake-to-warehouse batch jobs manually or from a scheduler."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime

from factoryiq.batch.aggregate import refresh_daily_line_kpis
from factoryiq.batch.loader import stage_cleaned_events
from factoryiq.batch.transform import load_warehouse_facts


def _parse_timestamp(value: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an ISO-8601 timestamp") from error
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return timestamp.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run an idempotent FactoryIQ batch interval.")
    parser.add_argument("--start", type=_parse_timestamp, required=True)
    parser.add_argument("--end", type=_parse_timestamp, required=True)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.end <= args.start:
        raise SystemExit("--end must be later than --start")

    staged = stage_cleaned_events(args.start, args.end)
    facts = load_warehouse_facts(args.start, args.end)
    aggregates = refresh_daily_line_kpis(args.start, args.end)
    print(
        f"Read {staged} cleaned events; loaded facts {facts}; "
        f"refreshed {aggregates} daily KPI row(s)"
    )


if __name__ == "__main__":
    main()
