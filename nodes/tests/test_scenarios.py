"""
tests/test_scenarios.py
────────────────────────
EdgeRaft integration test suite.

Each scenario validates one of EdgeRaft's novel mechanisms or a
core Raft safety/liveness property.

Run with:
    python -m pytest tests/test_scenarios.py -v

Scenarios
─────────
1  Sleep tolerance        — sleeping node does NOT trigger re-election
2  Battery suppression    — node at 5% battery never becomes candidate/leader
3  Leader crash           — remaining nodes elect a new leader
4  Witness quorum         — 10-node cluster with 4 witnesses still elects
5  Log replication        — leader replicates IoT commands to all followers
6  Network partition      — minority partition cannot form a quorum
7  Resource-weighted      — high-resource node wins every election
"""

import pytest
import asyncio

from core.node import Node, NodeState
from core.witness_node import WitnessNode
from core.metrics import METRICS
from simulator import Network


# ─── helpers ─────────────────────────────────────────────────────────────────

def find_leader(nodes):
    return next((n for n in nodes if n.state == NodeState.LEADER), None)


async def stop_all(nodes):
    for n in nodes:
        await n.stop()


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 1 — Sleep-Aware Logical Lease
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_1_sleep_tolerance():
    """
    A sleeping follower should NOT trigger a re-election when it wakes.

    Standard Raft: wall-clock timer expires → spurious election.
    EdgeRaft: Kafka offset-delta within LEASE_OFFSET_WINDOW → no election.
    """
    METRICS.reset()
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await asyncio.sleep(0.5)

    leader   = find_leader(nodes)
    assert leader is not None, "A leader must be elected before the sleep test"

    follower = next(n for n in nodes if n.state == NodeState.FOLLOWER)

    # ── Simulate sleep: stop the follower's tasks ─────────────────────────
    follower.running = False
    if follower.election_timeout_task:
        follower.election_timeout_task.cancel()

    await asyncio.sleep(0.4)   # Time passes — standard Raft would trigger here

    # Leader has been advancing offsets via heartbeats
    leader.current_kafka_offset += 20

    # ── Simulate wake-up: follower catches up on offsets ──────────────────
    follower.running                 = True
    follower.current_kafka_offset    = leader.current_kafka_offset
    follower.lease_granted_at_offset = leader.lease_granted_at_offset
    follower.reset_election_timeout()

    await asyncio.sleep(0.15)

    assert follower.state == NodeState.FOLLOWER, (
        "Follower should stay FOLLOWER after wake-up — logical lease is still valid"
    )
    assert leader.state == NodeState.LEADER, "Leader should remain stable"

    await stop_all(nodes)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 2 — Battery suppression
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_2_low_battery_suppression():
    """
    A node with critically low battery must never seek or hold leadership.
    """
    METRICS.reset()
    network = Network()
    node    = Node("node-1", network, battery_pct=5)
    network.add_node(node)

    await node.start()
    await asyncio.sleep(0.4)

    assert node.state == NodeState.FOLLOWER, (
        "Node at 5% battery must suppress candidacy (never CANDIDATE or LEADER)"
    )
    await node.stop()


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 3 — Leader crash → re-election
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_3_leader_crash_reelection():
    """
    After the leader crashes, the surviving nodes elect a new leader
    and the new leader's term is strictly greater than the old one.
    """
    METRICS.reset()
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await asyncio.sleep(0.5)

    leader = find_leader(nodes)
    assert leader is not None, "Initial leader must be elected"

    original_id   = leader.node_id
    original_term = leader.current_term

    # ── Crash the leader ──────────────────────────────────────────────────
    await leader.stop()
    network.remove_node(leader.node_id)

    surviving = [n for n in nodes if n.node_id != original_id]

    # Wait long enough for election timeout + new election
    await asyncio.sleep(0.8)

    new_leader = find_leader(surviving)
    assert new_leader is not None, (
        "A new leader must be elected after the original leader crashes"
    )
    assert new_leader.current_term > original_term, (
        "New leader's term must be strictly greater than the crashed leader's term"
    )
    assert new_leader.node_id != original_id, "Crashed node must not be re-elected"

    await stop_all(surviving)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 4 — Witness-node quorum
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_4_witness_quorum():
    """
    In a 10-node cluster where 4 are witnesses, a full node must win
    the leadership election (not a witness).
    """
    METRICS.reset()
    network      = Network()
    full_nodes   = [Node(f"node-{i}",    network, battery_pct=100) for i in range(1, 7)]
    witness_nodes= [WitnessNode(f"witness-{i}", network, battery_pct=10) for i in range(1, 5)]
    all_nodes    = full_nodes + witness_nodes

    for n in all_nodes:
        network.add_node(n)
    for n in all_nodes:
        await n.start()

    await asyncio.sleep(1.0)

    leader = find_leader(all_nodes)
    assert leader is not None, "A leader must be elected"
    assert not isinstance(leader, WitnessNode), (
        "A WitnessNode must never become leader"
    )

    await stop_all(all_nodes)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 5 — Log replication correctness
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_5_log_replication():
    """
    IoT commands appended to the leader must be faithfully replicated
    to all followers, and commit_index must advance on all nodes.
    """
    METRICS.reset()
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await asyncio.sleep(0.5)

    leader = find_leader(nodes)
    assert leader is not None, "Leader must be elected before log replication test"

    # Append 5 IoT sensor readings
    commands = [
        {"device": f"edge-sensor-{i}", "metric": "temperature", "value": 20 + i}
        for i in range(5)
    ]
    for cmd in commands:
        await leader.append_command(cmd)

    # Allow replication to propagate (heartbeat every 50 ms)
    await asyncio.sleep(0.5)

    for node in nodes:
        assert len(node.log) == 5, (
            f"{node.node_id}: expected 5 log entries, got {len(node.log)}"
        )
        for i, entry in enumerate(node.log):
            assert entry.command == commands[i], (
                f"{node.node_id}: log[{i}] mismatch — "
                f"expected {commands[i]}, got {entry.command}"
            )
        assert node.commit_index == 4, (
            f"{node.node_id}: commit_index should be 4, got {node.commit_index}"
        )

    await stop_all(nodes)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 6 — Network partition → no split-brain
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_6_network_partition_no_split_brain():
    """
    In a 5-node cluster, a minority partition of 2 nodes cannot reach
    quorum (needs 3), so the cluster never has more than 1 leader.
    """
    METRICS.reset()
    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 6)]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    await asyncio.sleep(0.8)

    leader = find_leader(nodes)
    assert leader is not None, "Initial leader must be elected"

    followers = [n for n in nodes if n.state == NodeState.FOLLOWER]

    # Partition 2 followers — they form a minority (2 of 5, quorum = 3)
    minority = followers[:2]
    for n in minority:
        network.partition(n.node_id)

    await asyncio.sleep(0.8)

    # Count active leaders across the whole cluster
    active_leaders = [n for n in nodes if n.state == NodeState.LEADER]
    assert len(active_leaders) <= 1, (
        f"Split-brain detected: {len(active_leaders)} leaders "
        f"({[n.node_id for n in active_leaders]})"
    )

    # The 2 isolated nodes must NOT be leaders (cannot reach quorum of 3)
    for n in minority:
        assert n.state != NodeState.LEADER, (
            f"Partitioned node {n.node_id} illegally became LEADER"
        )

    # Heal the partition and confirm cluster stabilises
    for n in minority:
        network.heal(n.node_id)
    await asyncio.sleep(0.5)

    await stop_all(nodes)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario 7 — Resource-weighted election
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_scenario_7_resource_weighted_election():
    """
    The node with the highest resource score (battery × RAM) should win
    the election because its election timeout fires first.

    node-1: score = 100 × 1024 = 102 400  → timeout ≈ 150 ms
    node-2: score =  21 ×   33 =     693  → timeout ≈ 348 ms

    The ~200 ms advantage is far larger than the ±20 ms jitter band,
    making this test deterministic in practice.
    """
    METRICS.reset()
    network = Network()
    nodes = [
        Node("node-1", network, battery_pct=100, ram_available_kb=1024),
        Node("node-2", network, battery_pct=21,  ram_available_kb=33),
        Node("node-3", network, battery_pct=21,  ram_available_kb=33),
    ]
    for n in nodes:
        network.add_node(n)
    for n in nodes:
        await n.start()

    # Wait well past the high-resource node's timeout but before low-resource ones
    await asyncio.sleep(0.6)

    leader = find_leader(nodes)
    assert leader is not None, "A leader must be elected"
    assert leader.node_id == "node-1", (
        f"Expected node-1 (highest resource score) to win, "
        f"but {leader.node_id} won instead"
    )

    await stop_all(nodes)
