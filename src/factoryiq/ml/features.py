"""Shared sensor-window features used by training and live scoring."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from statistics import fmean, pstdev
from typing import Any

SENSOR_MEASURES = (
    "temperature_c",
    "vibration_mm_s",
    "pressure_bar",
    "rpm",
    "power_kw",
)
FEATURE_NAMES = tuple(
    feature
    for measure in SENSOR_MEASURES
    for feature in (f"{measure}_mean", f"{measure}_std")
)


def engineer_sensor_features(
    events: Iterable[Mapping[str, Any]],
) -> dict[str, float]:
    """Aggregate raw readings into stable per-machine means and population deviations."""
    measurements = {name: [] for name in SENSOR_MEASURES}
    for event in events:
        for name in SENSOR_MEASURES:
            value = event.get(name)
            if value is None:
                continue
            numeric_value = float(value)
            if not math.isfinite(numeric_value):
                raise ValueError(f"{name} must be a finite number")
            measurements[name].append(numeric_value)

    if not any(measurements.values()):
        raise ValueError("sensor window contains no usable measurements")

    features: dict[str, float] = {}
    for name, values in measurements.items():
        if not values:
            raise ValueError(f"sensor window has no usable {name} measurements")
        features[f"{name}_mean"] = fmean(values)
        features[f"{name}_std"] = pstdev(values)
    return features
