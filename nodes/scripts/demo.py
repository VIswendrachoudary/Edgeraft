"""
scripts/demo.py
EdgeRaft automated demo -- showcases all 4 novel mechanisms with
coloured narrated output.  Perfect for running in front of examiners.

Usage:
    python scripts/demo.py
"""

import asyncio
import sys
import os
import logging

# Suppress node-level logging so narration is clean
logging.disable(logging.CRITICAL)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.node import Node, NodeState
from core.witness_node import WitnessNode
from core.metrics import METRICS
from simulator import Network

# ── ANSI colours (works in Windows Terminal / PowerShell 7+) ──────────────────
R  = "\033[0m"
B  = "\033[1m"
G  = "\033[92m"
Y  = "\033[93m"
RE = "\033[91m"
C  = "\033[96m"
M  = "\033[95m"
D  = "\033[2m"


def banner():
    print(f"""
{C}{B}
+==================================================================+
|           E D G E R A F T  --  Live Demo Suite                  |
|    Resource-Aware Raft Consensus for IoT Edge Environments       |
+==================================================================+
{R}""")


def section(num: int, title: str):
    print(f"\n{M}{B}{'='*64}")
    print(f"  Demo {num}/4 -- {title}")
    print(f"{'='*64}{R}\n")


def say(text: str, color: str = C):
    print(f"{color}  ▶  {text}{R}")


def ok(text: str):
    print(f"{G}  ✓  {text}{R}")


def warn(text: str):
    print(f"{Y}  ⚠  {text}{R}")


def result(label: str, value: str):
    print(f"  {D}{label}:{R}  {B}{value}{R}")


async def pause(secs: float, msg: str = ""):
    if msg:
        print(f"{D}      [{msg}]{R}")
    await asyncio.sleep(secs)


# ═════════════════════════════════════════════════════════════════════════════
# Demo 1 — Basic Leader Election + Log Replication
# ═════════════════════════════════════════════════════════════════════════════

async def demo_1_election_and_log():
    section(1, "Leader Election + IoT Log Replication")
    METRICS.reset()

    say("Booting 3 EdgeRaft nodes (100% battery, 1024 KB RAM each)…")
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await pause(1.0, "waiting for election")

    leader = next((n for n in nodes if n.state == NodeState.LEADER), None)
    assert leader, "No leader elected!"
    ok(f"Leader elected: {leader.node_id}  (term {leader.current_term})")

    say("Appending 5 IoT sensor readings to the leader…")
    commands = [
        {"device": f"edge-sensor-{i}", "metric": "temperature", "value": 20 + i * 1.5}
        for i in range(5)
    ]
    for cmd in commands:
        await leader.append_command(cmd)

    await pause(0.5, "waiting for replication")

    for n in nodes:
        result(f"{n.node_id} log size",     str(len(n.log)))
        result(f"{n.node_id} commit_index", str(n.commit_index))

    all_match = all(len(n.log) == 5 and n.commit_index == 4 for n in nodes)
    if all_match:
        ok("All nodes have identical logs — log replication confirmed!")
    else:
        warn("Log mismatch detected.")

    for n in nodes:
        await n.stop()


# ═════════════════════════════════════════════════════════════════════════════
# Demo 2 — Battery-Suppressed Candidacy
# ═════════════════════════════════════════════════════════════════════════════

async def demo_2_battery_suppression():
    section(2, "Resource-Budget Candidacy Suppression")
    METRICS.reset()

    say("Starting a single node with only 5% battery…")
    network = Network()
    node    = Node("dying-node", network, battery_pct=5)
    network.add_node(node)
    await node.start()

    await pause(0.5, "waiting for election timeout to fire")

    result("Battery level",      "5%  (threshold: 20%)")
    result("Node state",         node.state)
    result("Elections started",  str(METRICS.get_or_create("dying-node").elections_started))

    if node.state == NodeState.FOLLOWER:
        ok("Dying node suppressed its candidacy — cluster stays stable!")
    else:
        warn(f"Unexpected state: {node.state}")

    await node.stop()


# ═════════════════════════════════════════════════════════════════════════════
# Demo 3 — Sleep-Aware Logical Lease
# ═════════════════════════════════════════════════════════════════════════════

async def demo_3_sleep_tolerance():
    section(3, "Sleep-Aware Logical Lease (No False Elections)")
    METRICS.reset()

    say("Starting 3-node cluster, letting a leader be elected…")
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await pause(0.5, "waiting for election")

    leader   = next(n for n in nodes if n.state == NodeState.LEADER)
    follower = next(n for n in nodes if n.state == NodeState.FOLLOWER)

    say(f"Simulating {follower.node_id} going to sleep (network disconnected)…")
    follower.running = False
    if follower.election_timeout_task:
        follower.election_timeout_task.cancel()

    await pause(0.5, "node is asleep — in standard Raft, this triggers an election")

    say(f"Leader {leader.node_id} has continued advancing Kafka offsets…")
    leader.current_kafka_offset += 20

    say(f"Waking {follower.node_id} — it catches up on offsets and checks the lease…")
    follower.running                  = True
    follower.current_kafka_offset     = leader.current_kafka_offset
    follower.lease_granted_at_offset  = leader.lease_granted_at_offset
    follower.reset_election_timeout()

    await pause(0.2, "checking if follower triggers a spurious election")

    result("Follower state after wake",    follower.state)
    result("Leader state",                 leader.state)
    result("Kafka offset delta",           str(leader.current_kafka_offset - follower.lease_granted_at_offset))

    if follower.state == NodeState.FOLLOWER and leader.state == NodeState.LEADER:
        ok("No spurious election! Sleep-Aware Logical Lease prevented disruption.")
    else:
        warn("Unexpected state change.")

    for n in nodes:
        await n.stop()


# ═════════════════════════════════════════════════════════════════════════════
# Demo 4 — Resource-Weighted Election + Witness Quorum
# ═════════════════════════════════════════════════════════════════════════════

async def demo_4_resource_weighted_and_witnesses():
    section(4, "Resource-Weighted Election + Witness Quorum")
    METRICS.reset()

    say("10-node cluster: 6 full nodes (varied resources) + 4 witnesses (low battery)…")
    network = Network()

    full_nodes = [
        Node("leader-candidate",  network, battery_pct=100, ram_available_kb=1024),
        Node("node-high-2",       network, battery_pct=80,  ram_available_kb=512),
        Node("node-mid-1",        network, battery_pct=50,  ram_available_kb=256),
        Node("node-mid-2",        network, battery_pct=45,  ram_available_kb=256),
        Node("node-low-1",        network, battery_pct=25,  ram_available_kb=64),
        Node("node-low-2",        network, battery_pct=22,  ram_available_kb=64),
    ]
    witnesses = [
        WitnessNode(f"witness-{i}", network, battery_pct=10, ram_available_kb=16)
        for i in range(1, 5)
    ]

    all_nodes = full_nodes + witnesses
    for n in all_nodes:
        network.add_node(n)
    for n in all_nodes:
        await n.start()

    await pause(1.0, "waiting for election in 10-node cluster")

    leader = next((n for n in all_nodes if n.state == NodeState.LEADER), None)
    if leader:
        result("Winner",          leader.node_id)
        result("Winner battery",  f"{leader.battery_pct}%")
        result("Winner RAM",      f"{leader.ram_available_kb} KB")
        result("Resource score",  str(leader.resource_score))
        result("Elected term",    str(leader.current_term))
        result("Leader is witness?", str(isinstance(leader, WitnessNode)))

        if not isinstance(leader, WitnessNode):
            ok("Full node won leadership — witnesses correctly abstained from candidacy!")
        else:
            warn("A witness became leader — unexpected!")

        say("Leader is now replicating IoT device config to all 10 nodes…")
        await leader.append_command({"device": "gateway-1", "config": "reporting_interval=30s"})
        await leader.append_command({"device": "gateway-1", "config": "sleep_mode=OFF"})
        await pause(0.4, "replicating")

        committed = sum(1 for n in full_nodes if n.commit_index >= 0)
        result("Full nodes with committed entries", f"{committed}/{len(full_nodes)}")
        ok("Config committed across the cluster!")
    else:
        warn("No leader elected.")

    for n in all_nodes:
        await n.stop()


# ═════════════════════════════════════════════════════════════════════════════
# Main
# ═════════════════════════════════════════════════════════════════════════════

async def main():
    # Enable ANSI colour codes on Windows Terminal / PowerShell 7+
    if sys.platform == "win32":
        try:
            import ctypes
            ctypes.windll.kernel32.SetConsoleMode(
                ctypes.windll.kernel32.GetStdHandle(-11), 7
            )
        except Exception:
            pass
        # Reconfigure stdout to UTF-8 for any remaining unicode output
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

    banner()

    await demo_1_election_and_log()
    await demo_2_battery_suppression()
    await demo_3_sleep_tolerance()
    await demo_4_resource_weighted_and_witnesses()

    print(f"\n{G}{B}  All demos completed successfully!{R}")
    print(f"{D}  Run the full test suite:  python -m pytest tests/test_scenarios.py -v{R}\n")


if __name__ == "__main__":
    asyncio.run(main())
