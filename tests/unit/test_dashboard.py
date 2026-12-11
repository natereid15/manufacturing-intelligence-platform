import pytest

from factoryiq.dashboard.data import read_dashboard_query
from factoryiq.dashboard.operations import combine_live_machine_state


def test_live_operations_state_uses_latest_machine_and_sensor_events() -> None:
    machine_events = [
        {
            "event_time": "2025-01-01T10:00:00Z",
            "machine_id": "M-100",
            "line_id": "L-1",
            "status": "idle",
        },
        {
            "event_time": "2025-01-01T10:01:00Z",
            "machine_id": "M-100",
            "line_id": "L-1",
            "status": "running",
        },
    ]
    sensor_events = [
        {
            "event_time": "2025-01-01T10:02:00Z",
            "machine_id": "M-100",
            "line_id": "L-1",
            "temperature_c": 77.0,
            "vibration_mm_s": 1.4,
            "pressure_bar": 6.2,
            "rpm": 1500,
            "power_kw": 4.1,
        },
        {
            "event_time": "2025-01-01T10:03:00Z",
            "machine_id": "M-200",
            "line_id": "L-2",
            "temperature_c": 81.0,
            "vibration_mm_s": 2.5,
            "pressure_bar": 5.9,
            "rpm": 1450,
            "power_kw": 4.8,
        },
    ]

    states = combine_live_machine_state(machine_events, sensor_events)

    assert [state["machine_id"] for state in states] == ["M-100", "M-200"]
    assert states[0]["status"] == "running"
    assert states[0]["temperature_c"] == 77.0
    assert states[1]["status"] == "unknown"
    assert states[1]["line_id"] == "L-2"


def test_dashboard_query_loader_rejects_non_allowlisted_paths() -> None:
    query = read_dashboard_query("executive_summary.sql")

    assert query.lstrip().startswith("WITH")
    with pytest.raises(ValueError, match="Unknown dashboard query"):
        read_dashboard_query("../migrations/001_create_warehouse.sql")
