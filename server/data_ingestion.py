"""Sensor schema normalization and simple threshold anomaly detection."""

from datetime import datetime, timezone
from typing import Any


def normalize_reading(payload: dict[str, Any], source: str) -> dict[str, Any]:
    sequence = payload.get("sequence")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
        raise ValueError("sequence must be a non-negative integer")

    def finite_number(name: str) -> float:
        value = payload.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be numeric")
        number = float(value)
        if number != number or abs(number) == float("inf"):
            raise ValueError(f"{name} must be finite")
        return number

    values = {name: finite_number(name) for name in ("temperature_c", "vibration_g", "current_a")}
    limits = (("temperature_c", 80), ("vibration_g", 2), ("current_a", 10))
    flags = [f"{field} above {limit:g}" for field, limit in limits if values[field] > limit]
    return {
        "sequence": sequence,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "device_timestamp": payload.get("uptime_ms", payload.get("timestamp")),
        **values,
        "source": source,
        "anomaly": ", ".join(flags) if flags else None,
    }
