import pytest

from factoryiq.ml.features import FEATURE_NAMES, engineer_sensor_features


def test_engineer_sensor_features_builds_means_and_population_deviations() -> None:
    events = [
        {
            "temperature_c": 70,
            "vibration_mm_s": 1,
            "pressure_bar": 6,
            "rpm": 1400,
            "power_kw": 3,
        },
        {
            "temperature_c": 74,
            "vibration_mm_s": 3,
            "pressure_bar": 8,
            "rpm": 1600,
            "power_kw": 5,
        },
    ]

    features = engineer_sensor_features(events)

    assert features["temperature_c_mean"] == 72
    assert features["temperature_c_std"] == 2
    assert features["vibration_mm_s_mean"] == 2
    assert features["vibration_mm_s_std"] == 1
    assert features["rpm_mean"] == 1500
    assert features["rpm_std"] == 100
    assert tuple(features) == FEATURE_NAMES


def test_engineer_sensor_features_rejects_empty_or_non_finite_windows() -> None:
    with pytest.raises(ValueError, match="no usable measurements"):
        engineer_sensor_features([])

    event = {
        "temperature_c": float("nan"),
        "vibration_mm_s": 1,
        "pressure_bar": 6,
        "rpm": 1400,
        "power_kw": 3,
    }
    with pytest.raises(ValueError, match="finite number"):
        engineer_sensor_features([event])
