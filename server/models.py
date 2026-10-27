"""Validated API and WebSocket payload models."""

from typing import Any, Literal

from pydantic import BaseModel, Field


class ResourceReport(BaseModel):
    cpu_cores: int | None = Field(default=None, ge=1, le=256)
    memory_mb: float | None = Field(default=None, ge=0)
    memory_is_simulated: bool = False
    battery_pct: float | None = Field(default=None, ge=0, le=100)
    battery_is_simulated: bool = False
    battery_charging: bool | None = None
    rtt_ms: float | None = Field(default=None, ge=0)
    active_tasks: int = Field(default=0, ge=0)
    assigned_tasks: int = Field(default=0, ge=0)
    capabilities: list[str] = Field(default_factory=list)


class EdgeMessage(BaseModel):
    type: Literal["register", "heartbeat", "resource_report", "task_ack", "task_result", "task_error"]
    node_id: str | None = Field(default=None, min_length=1, max_length=80)
    display_name: str | None = Field(default=None, max_length=80)
    resources: ResourceReport | None = None
    task_id: str | None = None
    result: Any = None
    error: str | None = None


class TaskRequest(BaseModel):
    task_type: Literal["statistics", "filter", "anomaly"] = "statistics"
    samples: list[dict[str, Any]] = Field(min_length=1, max_length=5000)
    requirements: dict[str, float] = Field(default_factory=dict)
    prefer_node_id: str | None = None
    force_local: bool = False


class SchedulerRequest(BaseModel):
    policy: Literal["resource_aware", "round_robin"]


class SimulatedReading(BaseModel):
    sequence: int = Field(ge=0)
    timestamp: str
    temperature_c: float
    vibration_g: float
    current_a: float
    source: Literal["simulated"] = "simulated"
