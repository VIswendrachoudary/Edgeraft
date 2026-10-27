import pytest
from pydantic import ValidationError

from server.models import EdgeMessage, ResourceReport, TaskRequest


def test_valid_resource_report_preserves_unknown_measurements():
    report = ResourceReport(cpu_cores=8, memory_mb=None, battery_pct=74, rtt_ms=12.5)
    assert report.memory_mb is None
    assert report.cpu_cores == 8


def test_invalid_battery_is_rejected():
    with pytest.raises(ValidationError):
        ResourceReport(battery_pct=150)


def test_edge_protocol_rejects_unknown_message_type():
    with pytest.raises(ValidationError):
        EdgeMessage(type="execute_code", node_id="phone")


def test_task_schema_rejects_empty_sample_set():
    with pytest.raises(ValidationError):
        TaskRequest(task_type="statistics", samples=[])
