"""Seedable factory-event simulator with deliberate data-quality faults."""

from __future__ import annotations

import random
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from factoryiq.contracts import Event, EventSource

MACHINES = ("M-100", "M-101", "M-200", "M-201")
LINES = {"M-100": "L-1", "M-101": "L-1", "M-200": "L-2", "M-201": "L-2"}
PRODUCTS = ("P-ALPHA", "P-BRAVO", "P-CHARLIE")
ITEMS = (
    ("MAT-STEEL", "raw_material", 4.2),
    ("MAT-RESIN", "raw_material", 2.8),
    ("WIP-BRACKET", "work_in_progress", 18.0),
    ("FG-UNIT", "finished_good", 64.0),
)
DEFECTS = ("dimension", "surface", "assembly", "electrical")
MISSING_FIELDS: dict[EventSource, tuple[str, ...]] = {
    EventSource.SENSOR: (
        "temperature_c",
        "vibration_mm_s",
        "pressure_bar",
        "rpm",
        "power_kw",
    ),
    EventSource.MACHINE_EVENT: (
        "units_produced",
        "good_units",
        "cycle_time_seconds",
    ),
    EventSource.INVENTORY: ("quantity", "reorder_level", "unit_cost"),
    EventSource.MAINTENANCE: ("labor_hours", "parts_cost"),
    EventSource.QUALITY: ("units_inspected", "defects_count"),
}


@dataclass(frozen=True)
class FaultRates:
    """Independent per-event probabilities for injected data-quality faults."""

    anomaly: float = 0.02
    duplicate: float = 0.02
    late: float = 0.05
    missing: float = 0.02

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if not 0 <= value <= 1:
                raise ValueError(f"{name} fault rate must be between 0 and 1")


class SyntheticFactory:
    """Generate repeatable source events and optionally inject common data faults."""

    def __init__(self, seed: int = 0, fault_rates: FaultRates | None = None) -> None:
        self.seed = seed
        self.fault_rates = fault_rates or FaultRates()

    def generate(
        self,
        source: EventSource,
        count: int,
        start_time: datetime | None = None,
        interval: timedelta = timedelta(seconds=5),
    ) -> Iterator[Event]:
        """Yield ``count`` events, plus injected duplicate records where selected."""
        if count < 0:
            raise ValueError("count must not be negative")
        if interval.total_seconds() < 1:
            raise ValueError("interval must be at least one second")

        start = start_time or datetime.now(UTC)
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("start_time must include a timezone")

        rng = random.Random(self.seed)
        for sequence in range(count):
            event_time = start + sequence * interval
            event = self._build_event(
                source, sequence, event_time, interval.total_seconds(), rng
            )

            if rng.random() < self.fault_rates.late:
                late_by = timedelta(minutes=rng.randint(1, 10))
                event["event_time"] = self._timestamp(event_time - late_by)

            if rng.random() < self.fault_rates.missing:
                event[rng.choice(MISSING_FIELDS[source])] = None

            if rng.random() < self.fault_rates.anomaly:
                self._inject_anomaly(source, event)

            yield event
            if rng.random() < self.fault_rates.duplicate:
                yield event.copy()

    def _build_event(
        self,
        source: EventSource,
        sequence: int,
        event_time: datetime,
        interval_seconds: float,
        rng: random.Random,
    ) -> Event:
        event: Event = {
            "event_id": f"{source.value}-{event_time.strftime('%Y%m%dT%H%M%S%f')}-{sequence:08d}",
            "event_time": self._timestamp(event_time),
            "schema_version": "1.0",
        }

        if source is EventSource.SENSOR:
            machine = rng.choice(MACHINES)
            event.update(
                {
                    "machine_id": machine,
                    "line_id": LINES[machine],
                    "temperature_c": round(rng.uniform(62, 88), 2),
                    "vibration_mm_s": round(rng.uniform(0.1, 4.5), 3),
                    "pressure_bar": round(rng.uniform(5.0, 7.5), 2),
                    "rpm": rng.randint(1200, 1800),
                    "power_kw": round(rng.uniform(2.0, 7.0), 2),
                }
            )
        elif source is EventSource.MACHINE_EVENT:
            machine = rng.choice(MACHINES)
            status = rng.choices(
                ("running", "idle", "stopped", "maintenance"),
                weights=(0.82, 0.08, 0.07, 0.03),
                k=1,
            )[0]
            cycle_time = round(rng.uniform(12, 45), 2)
            units_produced = (
                rng.randint(0, min(50, int(interval_seconds // cycle_time)))
                if status == "running"
                else 0
            )
            good_units = units_produced - rng.randint(0, min(1, units_produced))
            event.update(
                {
                    "machine_id": machine,
                    "line_id": LINES[machine],
                    "status": status,
                    "event_interval_seconds": interval_seconds,
                    "units_produced": units_produced,
                    "good_units": good_units,
                    "cycle_time_seconds": cycle_time,
                    "stop_reason": rng.choice(("jam", "changeover", "material_wait"))
                    if status == "stopped"
                    else None,
                    "product_id": rng.choice(PRODUCTS),
                }
            )
        elif source is EventSource.INVENTORY:
            item_id, category, base_cost = rng.choice(ITEMS)
            event.update(
                {
                    "item_id": item_id,
                    "category": category,
                    "quantity": round(rng.uniform(10, 500), 2),
                    "reorder_level": round(rng.uniform(25, 150), 2),
                    "unit_cost": round(rng.uniform(base_cost * 0.8, base_cost * 1.2), 4),
                }
            )
        elif source is EventSource.MAINTENANCE:
            maintenance_type = rng.choices(
                ("scheduled", "unplanned"), weights=(0.7, 0.3), k=1
            )[0]
            event.update(
                {
                    "work_order_id": (
                        f"WO-{event_time.strftime('%Y%m%dT%H%M%S%f')}-{sequence:08d}"
                    ),
                    "machine_id": rng.choice(MACHINES),
                    "maintenance_type": maintenance_type,
                    "status": rng.choice(("open", "completed")),
                    "labor_hours": round(rng.uniform(0.5, 8.0), 2),
                    "parts_cost": round(rng.uniform(0, 2500), 2),
                    "failure_code": rng.choice(("bearing", "motor", "sensor"))
                    if maintenance_type == "unplanned"
                    else None,
                }
            )
        else:
            units_inspected = rng.randint(20, 100)
            defects_count = rng.randint(0, 4)
            machine = rng.choice(MACHINES)
            disposition = (
                "accepted"
                if defects_count == 0
                else "rework"
                if defects_count < 3
                else "scrap"
            )
            event.update(
                {
                    "inspection_id": (
                        f"QC-{event_time.strftime('%Y%m%dT%H%M%S%f')}-{sequence:08d}"
                    ),
                    "machine_id": machine,
                    "line_id": LINES[machine],
                    "product_id": rng.choice(PRODUCTS),
                    "units_inspected": units_inspected,
                    "defects_count": defects_count,
                    "defect_type": rng.choice(DEFECTS) if defects_count else None,
                    "disposition": disposition,
                }
            )

        return event

    @staticmethod
    def _inject_anomaly(source: EventSource, event: Event) -> None:
        if source is EventSource.SENSOR:
            event["temperature_c"] = 160
        elif source is EventSource.MACHINE_EVENT:
            event["units_produced"] = -1
        elif source is EventSource.INVENTORY:
            event["quantity"] = -5
        elif source is EventSource.MAINTENANCE:
            event["parts_cost"] = -10
        else:
            event["defects_count"] = -1

    @staticmethod
    def _timestamp(value: datetime) -> str:
        return value.isoformat().replace("+00:00", "Z")
