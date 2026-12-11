"""Flag statistical outliers in a bounded query result."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from decimal import Decimal
from statistics import fmean, pstdev
from typing import Any


def detect_anomalies(
    rows: Sequence[Mapping[str, Any]],
    z_threshold: float = 2.0,
    max_flags: int = 10,
) -> list[dict[str, Any]]:
    """Return high/low numeric observations outside a simple population z-score band."""
    if z_threshold <= 0 or max_flags < 1:
        raise ValueError("z_threshold and max_flags must be positive")
    if len(rows) < 4:
        return []

    numeric_columns = set.intersection(
        *(
            {
                name
                for name, value in row.items()
                if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
            }
            for row in rows
        )
    )
    numeric_columns = {
        column
        for column in numeric_columns
        if not column.lower().endswith(("_key", "_id"))
    }
    flags = []
    for column in sorted(numeric_columns):
        values = [float(row[column]) for row in rows]
        if not all(math.isfinite(value) for value in values):
            continue
        deviation = pstdev(values)
        if deviation == 0:
            continue
        mean = fmean(values)
        for value in values:
            z_score = (value - mean) / deviation
            if abs(z_score) >= z_threshold:
                flags.append(
                    {
                        "column": column,
                        "value": value,
                        "direction": "high" if z_score > 0 else "low",
                        "z_score": round(z_score, 2),
                    }
                )
    return sorted(flags, key=lambda flag: abs(flag["z_score"]), reverse=True)[:max_flags]
