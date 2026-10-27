"""
simulator.py
────────────
In-memory network simulator for EdgeRaft.

Provides a lightweight Network that routes messages between Node
instances directly in-process, without any real transport layer.
Used for fast unit/integration testing (no Kafka required).

Fault injection
───────────────
network.partition("node-2")  — drop all messages to/from node-2
network.heal("node-2")       — restore connectivity
"""

import asyncio
import logging
from core.node import Node


class Network:
    def __init__(self):
        self.nodes:      dict[str, Node] = {}
        self.partitioned: set[str]       = set()   # isolated node IDs

    def add_node(self, node: Node):
        self.nodes[node.node_id] = node

    def remove_node(self, node_id: str):
        """Remove a node entirely (simulates a crash)."""
        self.nodes.pop(node_id, None)

    # ── Fault injection ───────────────────────────────────────────────────────

    def partition(self, node_id: str):
        """
        Isolate node_id from the rest of the cluster.
        All messages to or from this node are silently dropped,
        simulating a network partition.
        """
        self.partitioned.add(node_id)
        logging.getLogger("Network").info(f"[PARTITION] {node_id} isolated from cluster")

    def heal(self, node_id: str):
        """Restore full network connectivity for node_id."""
        self.partitioned.discard(node_id)
        logging.getLogger("Network").info(f"[HEAL] {node_id} reconnected to cluster")

    # ── Message routing ───────────────────────────────────────────────────────

    async def broadcast(self, sender_id: str, msg: dict):
        """Deliver msg to every node except the sender (respects partitions)."""
        if sender_id in self.partitioned:
            return  # Partitioned nodes cannot send
        for target_id, node in self.nodes.items():
            if target_id != sender_id and target_id not in self.partitioned:
                asyncio.create_task(node.handle_message(sender_id, msg))

    async def send_message(self, sender_id: str, target_id: str, msg: dict):
        """Deliver msg directly to target_id (respects partitions)."""
        if sender_id in self.partitioned or target_id in self.partitioned:
            return  # Drop the message
        if target_id in self.nodes:
            asyncio.create_task(self.nodes[target_id].handle_message(sender_id, msg))


# ─── Standalone demo ─────────────────────────────────────────────────────────

async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    logger = logging.getLogger("Simulator")
    logger.info("Starting EdgeRaft in-memory simulator…")

    network = Network()
    nodes   = [Node(f"node-{i}", network) for i in range(1, 4)]

    for node in nodes:
        network.add_node(node)
    for node in nodes:
        await node.start()

    # Let election and initial replication settle
    await asyncio.sleep(0.5)

    leader = next((n for n in nodes if n.state == "LEADER"), None)
    if leader:
        logger.info(f"Leader elected: {leader.node_id} (term {leader.current_term})")

        # Append some sample IoT commands
        for i in range(3):
            await leader.append_command({
                "device": f"edge-sensor-{i+1}",
                "metric": "temperature",
                "value":  22 + i,
            })

        await asyncio.sleep(0.3)   # Wait for replication

    logger.info("Stopping simulator…")
    for node in nodes:
        await node.stop()

    from core.metrics import METRICS
    METRICS.print_summary()


if __name__ == "__main__":
    asyncio.run(main())
