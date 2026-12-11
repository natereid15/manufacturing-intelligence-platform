"""Train and evaluate the synthetic sensor-based machine failure model."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import precision_score, recall_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from factoryiq.ml.features import FEATURE_NAMES

MODEL_VERSION = "factoryiq-logistic-v1"
FAILURE_HORIZON_HOURS = 24.0
DECISION_THRESHOLD = 0.5


def generate_synthetic_training_data(
    sample_count: int = 10_000,
    seed: int = 42,
) -> tuple[list[list[float]], list[int]]:
    """Generate sensor windows with transparent, latent-wear-linked failure labels."""
    if sample_count < 500:
        raise ValueError("sample_count must be at least 500 for a useful train/test split")

    rng = np.random.default_rng(seed)
    wear = rng.beta(2.2, 2.2, size=sample_count)

    mean_columns = (
        62.0 + 26.0 * wear + rng.normal(0.0, 3.0, sample_count),
        0.1 + 4.4 * wear + rng.normal(0.0, 0.6, sample_count),
        7.5 - 2.5 * wear + rng.normal(0.0, 0.35, sample_count),
        1800.0 - 600.0 * wear + rng.normal(0.0, 75.0, sample_count),
        2.0 + 5.0 * wear + rng.normal(0.0, 0.6, sample_count),
    )
    deviation_columns = (
        5.0 + 5.0 * wear + rng.normal(0.0, 1.0, sample_count),
        0.8 + 1.3 * wear + rng.normal(0.0, 0.25, sample_count),
        0.35 + 0.7 * wear + rng.normal(0.0, 0.15, sample_count),
        130.0 + 100.0 * wear + rng.normal(0.0, 25.0, sample_count),
        0.8 + 1.0 * wear + rng.normal(0.0, 0.2, sample_count),
    )
    feature_columns = [
        column
        for mean, deviation in zip(mean_columns, deviation_columns, strict=True)
        for column in (mean, deviation)
    ]
    features = np.column_stack(feature_columns)
    failure_probability = 1.0 / (1.0 + np.exp(-(-4.2 + 8.5 * wear)))
    labels = rng.binomial(1, failure_probability)
    return features.tolist(), labels.astype(int).tolist()


def train_and_save_model(
    model_path: Path,
    metrics_path: Path | None = None,
    sample_count: int = 10_000,
    seed: int = 42,
) -> dict[str, Any]:
    """Train a reproducible classifier, report held-out metrics, and persist its bundle."""
    features, labels = generate_synthetic_training_data(sample_count, seed)
    train_features, test_features, train_labels, test_labels = train_test_split(
        features,
        labels,
        test_size=0.25,
        random_state=seed,
        stratify=labels,
    )
    model = make_pipeline(
        StandardScaler(),
        LogisticRegression(max_iter=1000, random_state=seed),
    )
    model.fit(train_features, train_labels)
    probabilities = model.predict_proba(test_features)[:, 1]
    predictions = probabilities >= DECISION_THRESHOLD
    metrics: dict[str, Any] = {
        "model_version": MODEL_VERSION,
        "failure_horizon_hours": FAILURE_HORIZON_HOURS,
        "decision_threshold": DECISION_THRESHOLD,
        "sample_count": sample_count,
        "test_sample_count": len(test_labels),
        "positive_rate": float(np.mean(labels)),
        "precision": float(precision_score(test_labels, predictions, zero_division=0)),
        "recall": float(recall_score(test_labels, predictions, zero_division=0)),
        "roc_auc": float(roc_auc_score(test_labels, probabilities)),
    }

    bundle = {
        "model": model,
        "feature_names": list(FEATURE_NAMES),
        "model_version": MODEL_VERSION,
        "failure_horizon_hours": FAILURE_HORIZON_HOURS,
        "decision_threshold": DECISION_THRESHOLD,
        "metrics": metrics,
    }
    model_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(bundle, model_path)
    saved_metrics_path = metrics_path or model_path.with_name(
        f"{model_path.stem}-metrics.json"
    )
    saved_metrics_path.parent.mkdir(parents=True, exist_ok=True)
    saved_metrics_path.write_text(
        json.dumps(metrics, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return metrics
