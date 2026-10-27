from dataclasses import dataclass, field

from server.scheduler import Scheduler, eligible_nodes


@dataclass
class FakeNode:
    node_id: str
    display_name: str
    resources: dict = field(default_factory=dict)
    assigned_tasks: int = 0


def nodes():
    return [
        FakeNode("a", "Phone A", {"capabilities": ["statistics"], "cpu_cores": 4, "rtt_ms": 25}),
        FakeNode("b", "Phone B", {"capabilities": ["statistics"], "cpu_cores": 8, "rtt_ms": 80}),
        FakeNode("c", "Phone C", {"capabilities": ["statistics"], "cpu_cores": None, "memory_mb": None}),
    ]


def test_resource_aware_scoring_uses_cores_queue_and_rtt():
    selected, reason = Scheduler().choose(nodes(), "statistics")
    assert selected.node_id == "b"
    assert "Resource-aware" in reason


def test_requirements_exclude_nodes_with_missing_measurement():
    eligible = eligible_nodes(nodes(), "statistics", {"min_cpu_cores": 2})
    assert [node.node_id for node in eligible] == ["a", "b"]


def test_ram_and_battery_limits_filter_workers_and_unknown_battery():
    candidates = [
        FakeNode("low-ram", "Low RAM", {"capabilities": ["statistics"], "cpu_cores": 4,
                                           "memory_mb": 512, "battery_pct": 90}),
        FakeNode("low-battery", "Low battery", {"capabilities": ["statistics"], "cpu_cores": 4,
                                                  "memory_mb": 4096, "battery_pct": 25}),
        FakeNode("unknown-battery", "Unknown battery", {"capabilities": ["statistics"], "cpu_cores": 4,
                                                          "memory_mb": 4096, "battery_pct": None}),
        FakeNode("eligible", "Eligible", {"capabilities": ["statistics"], "cpu_cores": 4,
                                            "memory_mb": 4096, "battery_pct": 80}),
    ]
    eligible = eligible_nodes(candidates, "statistics", {"min_memory_mb": 2048, "min_battery_pct": 50})
    assert [node.node_id for node in eligible] == ["eligible"]


def test_resource_aware_score_prefers_more_available_ram_when_other_factors_match():
    candidates = [
        FakeNode("small", "Low RAM", {"capabilities": ["statistics"], "cpu_cores": 4,
                                        "memory_mb": 512, "battery_pct": 80, "rtt_ms": 20}),
        FakeNode("large", "High RAM", {"capabilities": ["statistics"], "cpu_cores": 4,
                                         "memory_mb": 4096, "battery_pct": 80, "rtt_ms": 20}),
    ]
    selected, _ = Scheduler().choose(candidates, "statistics")
    assert selected.node_id == "large"


def test_task_capability_is_required():
    assert eligible_nodes(nodes(), "unknown-task") == []


def test_round_robin_rotates_deterministically():
    scheduler = Scheduler()
    assert scheduler.choose(nodes(), "statistics", policy="round_robin")[0].node_id == "a"
    assert scheduler.choose(nodes(), "statistics", policy="round_robin")[0].node_id == "b"
