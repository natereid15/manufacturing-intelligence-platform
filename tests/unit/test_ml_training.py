import importlib

import pytest


@pytest.fixture
def training_module():
    pytest.importorskip("sklearn")
    return importlib.import_module("factoryiq.ml.training")


@pytest.fixture
def feature_names():
    return importlib.import_module("factoryiq.ml.features").FEATURE_NAMES


def test_synthetic_training_data_is_repeatable_and_matches_feature_contract(
    training_module, feature_names
) -> None:
    features, labels = training_module.generate_synthetic_training_data(
        sample_count=700, seed=18
    )
    repeat_features, repeat_labels = training_module.generate_synthetic_training_data(
        sample_count=700, seed=18
    )

    assert features == repeat_features
    assert labels == repeat_labels
    assert len(features) == len(labels) == 700
    assert len(features[0]) == len(feature_names)
    assert set(labels) == {0, 1}


def test_training_saves_model_and_held_out_evaluation(
    tmp_path, training_module, feature_names
) -> None:
    model_path = tmp_path / "failure-risk.joblib"
    metrics_path = tmp_path / "metrics.json"

    metrics = training_module.train_and_save_model(
        model_path,
        metrics_path=metrics_path,
        sample_count=1200,
        seed=42,
    )

    assert model_path.exists()
    assert metrics_path.exists()
    bundle = training_module.joblib.load(model_path)
    assert bundle["feature_names"] == list(feature_names)
    assert bundle["model_version"] == metrics["model_version"]
    assert metrics["test_sample_count"] == 300
    assert 0 <= metrics["precision"] <= 1
    assert 0 <= metrics["recall"] <= 1
    assert metrics["roc_auc"] > 0.75
