"""
core/metrics.py
───────────────
Per-node metrics collection for EdgeRaft.

Tracks elections, votes, heartbeats, log commits, and terms across
the lifetime of a simulation run. Prints a formatted summary table
at the end of a demo.

Usage
-----
    from core.metrics import METRICS

    m = METRICS.get_or_create("node-1")
    m.elections_started += 1

    METRICS.print_summary()   # at end of run
    METRICS.reset()           # between test runs
"""
from dataclasses import dataclass, field


@dataclass
class NodeMetrics:
    node_id: str
    elections_started: int = 0
    elections_won: int = 0
    votes_granted: int = 0
    heartbeats_sent: int = 0
    heartbeats_received: int = 0
    log_entries_committed: int = 0
    messages_received: int = 0
    highest_term: int = 0


class MetricsCollector:
    def __init__(self):
        self.nodes: dict[str, NodeMetrics] = {}

    def get_or_create(self, node_id: str) -> NodeMetrics:
        if node_id not in self.nodes:
            self.nodes[node_id] = NodeMetrics(node_id=node_id)
        return self.nodes[node_id]

    def reset(self):
        """Clear all collected metrics — call between test scenarios."""
        self.nodes.clear()

    def print_summary(self):
        if not self.nodes:
            return
        sep = "═" * 72
        print(f"\n{sep}")
        print("  EdgeRaft Metrics Summary")
        print(sep)
        header = (
            f"  {'Node':<16} {'Elections':>10} {'Won':>6} "
            f"{'Votes':>7} {'HB Sent':>9} {'Committed':>10} {'Max Term':>9}"
        )
        print(header)
        print("  " + "─" * 68)
        for m in self.nodes.values():
            print(
                f"  {m.node_id:<16} {m.elections_started:>10} {m.elections_won:>6} "
                f"{m.votes_granted:>7} {m.heartbeats_sent:>9} "
                f"{m.log_entries_committed:>10} {m.highest_term:>9}"
            )
        print(f"{sep}\n")


# ── Module-level singleton ────────────────────────────────────────────────────
METRICS = MetricsCollector()
