"""Score recent machine sensor windows and persist risk estimates to PostgreSQL."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from factoryiq.config import Settings
from factoryiq.ml.features import FEATURE_NAMES, SENSOR_MEASURES, engineer_sensor_features

SQL_DIR = Path(__file__).resolve().parents[3] / "sql" / "queries"


def _read_sql(filename: str) -> str:
    sql_dir = Path(os.environ.get("FACTORYIQ_SQL_DIR", SQL_DIR))
    return (sql_dir / filename).read_text(encoding="utf-8")


def _load_model_bundle(model_path: Path) -> dict[str, Any]:
    import joblib

    bundle = joblib.load(model_path)
    if not isinstance(bundle, dict):
        raise TypeError(f"Model artifact at {model_path} is not a FactoryIQ model bundle")
    if bundle.get("feature_names") != list(FEATURE_NAMES):
        raise ValueError("Model feature names do not match the current sensor feature contract")
    if not isinstance(bundle.get("model_version"), str):
        raise TypeError("Model artifact has no valid model_version")
    if not hasattr(bundle.get("model"), "predict_proba"):
        raise ValueError("Model artifact does not provide probability estimates")

    threshold = bundle.get("decision_threshold")
    horizon = bundle.get("failure_horizon_hours")
    if not isinstance(threshold, (float, int)) or not 0 <= threshold <= 1:
        raise ValueError("Model artifact has an invalid decision threshold")
    if not isinstance(horizon, (float, int)) or horizon <= 0:
        raise ValueError("Model artifact has an invalid failure horizon")
    return bundle


def score_machines(
    model_path: Path = Path("artifacts/failure-risk-model.joblib"),
    window_minutes: int = 60,
    minimum_records: int = 5,
    settings: Settings | None = None,
) -> list[dict[str, Any]]:
    """Score each machine with enough recent staged sensor records and upsert its risk."""
    import psycopg
    from psycopg.types.json import Jsonb

    if window_minutes <= 0:
        raise ValueError("window_minutes must be greater than zero")
    if minimum_records < 2:
        raise ValueError("minimum_records must be at least two")

    bundle = _load_model_bundle(model_path)
    model = bundle["model"]
    model_version = bundle["model_version"]
    threshold = float(bundle["decision_threshold"])
    horizon = float(bundle["failure_horizon_hours"])
    scored_at = datetime.now(UTC)
    window_start = scored_at - timedelta(minutes=window_minutes)
    config = settings or Settings.from_env()

    with psycopg.connect(
        host=config.postgres_host,
        port=config.postgres_port,
        dbname=config.postgres_db,
        user=config.postgres_user,
        password=config.postgres_password,
    ) as connection, connection.cursor() as cursor:
        cursor.execute(
            _read_sql("latest_sensor_features.sql"),
            {
                "window_start": window_start,
            },
        )
        columns = [column.name for column in cursor.description]
        sensor_rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        if not sensor_rows:
            return []

        windows: dict[tuple[int, str], list[dict[str, Any]]] = {}
        for row in sensor_rows:
            identity = (row["machine_key"], row["machine_id"])
            windows.setdefault(identity, []).append(row)

        sensor_windows = []
        for (machine_key, machine_id), readings in windows.items():
            if len(readings) < minimum_records:
                continue
            features = engineer_sensor_features(
                [
                    {measure: reading[measure] for measure in SENSOR_MEASURES}
                    for reading in readings
                ]
            )
            sensor_windows.append(
                {
                    "machine_key": machine_key,
                    "machine_id": machine_id,
                    "window_start": readings[0]["event_time"],
                    "window_end": readings[-1]["event_time"],
                    "sensor_count": len(readings),
                    **features,
                }
            )
        if not sensor_windows:
            return []

        matrix = [
            [float(sensor_window[name]) for name in FEATURE_NAMES]
            for sensor_window in sensor_windows
        ]
        probabilities = model.predict_proba(matrix)[:, 1]
        score_rows = []
        results = []
        for sensor_window, probability in zip(sensor_windows, probabilities, strict=True):
            probability_value = float(probability)
            risk_score = round(probability_value, 4)
            predicted_failure_hours = horizon if probability_value >= threshold else None
            feature_snapshot = {
                "window_start": sensor_window["window_start"].isoformat(),
                "window_end": sensor_window["window_end"].isoformat(),
                "sensor_count": sensor_window["sensor_count"],
                "features": {
                    name: float(sensor_window[name]) for name in FEATURE_NAMES
                },
            }
            score_rows.append(
                (
                    sensor_window["machine_key"],
                    scored_at,
                    model_version,
                    risk_score,
                    predicted_failure_hours,
                    Jsonb(feature_snapshot),
                )
            )
            results.append(
                {
                    "machine_id": sensor_window["machine_id"],
                    "risk_score": risk_score,
                    "predicted_failure_within_hours": predicted_failure_hours,
                }
            )

        cursor.executemany(
            """
                INSERT INTO machine_failure_risk (
                    machine_key, scored_at, model_version, risk_score,
                    predicted_failure_within_hours, feature_snapshot
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (machine_key, scored_at, model_version) DO UPDATE
                SET risk_score = EXCLUDED.risk_score,
                    predicted_failure_within_hours = EXCLUDED.predicted_failure_within_hours,
                    feature_snapshot = EXCLUDED.feature_snapshot
            """,
            score_rows,
        )
    return results
