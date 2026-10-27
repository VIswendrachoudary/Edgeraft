import pytest

from server.data_ingestion import normalize_reading
from server.task_manager import execute_local


def test_serial_payload_is_normalized_and_anomaly_flagged():
    result = normalize_reading({"sequence": 3, "uptime_ms": 3000, "temperature_c": 91,
                                "vibration_g": 2.4, "current_a": 1.0}, "arduino_synthetic")
    assert result["source"] == "arduino_synthetic"
    assert "temperature_c above 80" in result["anomaly"]
    assert "vibration_g above 2" in result["anomaly"]


def test_malformed_serial_value_is_rejected():
    with pytest.raises(ValueError):
        normalize_reading({"temperature_c": "hot", "vibration_g": .2, "current_a": 1}, "simulated")


def test_anomaly_task_finds_outlier():
    result = execute_local("anomaly", [{"temperature_c": 91, "vibration_g": .3, "current_a": 1}])
    assert result["anomaly_count"] == 1
