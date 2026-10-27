"""Deterministic node eligibility and resource-aware selection."""

from typing import Any


def resource_score(node: Any) -> float | None:
    """Return the same higher-is-better score used by resource-aware selection."""
    resources = node.resources
    cores = resources.get("cpu_cores")
    if cores is None:
        return None
    assigned = max(node.assigned_tasks, resources.get("assigned_tasks", 0))
    active = max(resources.get("active_tasks", 0), assigned)
    rtt = resources.get("rtt_ms")
    battery = resources.get("battery_pct")
    charging = resources.get("battery_charging")
    memory_mb = resources.get("memory_mb")
    latency_factor = 1 / (1 + rtt / 100) if rtt is not None else 0
    battery_factor = 1.0 if battery is None or charging else 0.5 + battery / 200
    memory_factor = max(0.25, min(memory_mb / 1024, 8)) if memory_mb is not None else 1.0
    return (cores / (1 + active + assigned)) * latency_factor * battery_factor * memory_factor


def eligible_nodes(nodes: list[Any], task_type: str, requirements: dict[str, float] | None = None) -> list[Any]:
    requirements = requirements or {}
    eligible = []
    for node in nodes:
        if task_type not in node.resources.get("capabilities", []):
            continue
        cores = node.resources.get("cpu_cores")
        memory_mb = node.resources.get("memory_mb")
        battery_pct = node.resources.get("battery_pct")
        if cores is None:
            continue
        if battery_pct is not None and battery_pct <= 0:
            continue
        if memory_mb is None and requirements.get("min_memory_mb", 0) > 0:
            continue
        if battery_pct is None and requirements.get("min_battery_pct", 0) > 0:
            continue
        if cores is not None and cores < requirements.get("min_cpu_cores", 0):
            continue
        if memory_mb is not None and memory_mb < requirements.get("min_memory_mb", 0):
            continue
        if battery_pct is not None and battery_pct < requirements.get("min_battery_pct", 0):
            continue
        eligible.append(node)
    return eligible


class Scheduler:
    def __init__(self) -> None:
        self._round_robin_cursor = 0

    def choose(self, nodes: list[Any], task_type: str, requirements: dict[str, float] | None = None,
               policy: str = "resource_aware", prefer_node_id: str | None = None) -> tuple[Any | None, str]:
        candidates = eligible_nodes(nodes, task_type, requirements)
        if not candidates:
            return None, "No online node meets task requirements; use laptop fallback."
        if prefer_node_id:
            preferred = next((n for n in candidates if n.node_id == prefer_node_id), None)
            if preferred:
                return preferred, f"Selected requested node {preferred.display_name}."
        if policy == "round_robin":
            candidates.sort(key=lambda n: n.node_id)
            node = candidates[self._round_robin_cursor % len(candidates)]
            self._round_robin_cursor += 1
            r = node.resources
            return node, (f"Round-robin selected {node.display_name}; it met the committed limits "
                          f"({r.get('memory_mb', 'unknown')} MB RAM, {r.get('battery_pct', 'unknown')}% battery, "
                          f"{r.get('cpu_cores', 'unknown')} cores).")
        node = max(candidates, key=lambda candidate: resource_score(candidate) or 0)
        selected_score = resource_score(node) or 0
        r = node.resources
        battery = "unknown" if r.get("battery_pct") is None else f"{r['battery_pct']}%" + (" and charging" if r.get("battery_charging") else "")
        requirements = requirements or {}
        limits = f"limits: {requirements.get('min_memory_mb', 0):g} MB RAM, {requirements.get('min_battery_pct', 0):g}% battery, {requirements.get('min_cpu_cores', 0):g} CPU cores minimum"
        reason = (f"Resource-aware score selected {node.display_name}: {r.get('cpu_cores')} cores, "
                  f"{r.get('memory_mb', 'unknown')} MB advertised RAM, battery {battery}, "
                  f"{r.get('rtt_ms', 'unknown')} ms RTT, {max(r.get('active_tasks', 0), node.assigned_tasks)} active tasks; "
                  f"score {selected_score:.3f}; "
                  f"RAM, battery, latency, cores, and queue contribute to the score; {limits}.")
        return node, reason

