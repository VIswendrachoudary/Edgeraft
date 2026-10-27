"""
kafka_simulator.py
──────────────────
Live EdgeRaft simulator that runs real nodes connected via Apache Kafka.

Usage
─────
    # Start all 3 nodes in-process (default):
    python kafka_simulator.py

    # Start a single named node (run in separate terminals for realism):
    python kafka_simulator.py node-1
    python kafka_simulator.py node-2
    python kafka_simulator.py node-3

Prerequisites
─────────────
    docker compose up -d
    python scripts/setup_topics.py
"""

import asyncio
import logging
import signal
import sys

from core.node import Node
from core.kafka_client import KafkaNetwork
from core.metrics import METRICS

BROKER      = "localhost:9092"
CLUSTER_IDS = [f"node-{i}" for i in range(1, 4)]


async def run_node(node_id: str):
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    network = KafkaNetwork(
        broker       = BROKER,
        node_id      = node_id,
        known_peers  = CLUSTER_IDS,
    )
    node = Node(node_id, network)
    network.set_node(node)

    await network.start()
    await node.start()
    logging.info(f"Started EdgeRaft node: {node_id} on Kafka")

    # ── Graceful shutdown on SIGINT / KeyboardInterrupt ───────────────────
    stop_event = asyncio.Event()

    def _shutdown(*_):
        stop_event.set()

    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGINT,  _shutdown)
        loop.add_signal_handler(signal.SIGTERM, _shutdown)
    except NotImplementedError:
        # Windows does not support add_signal_handler for SIGINT
        pass

    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        pass
    finally:
        logging.info(f"Shutting down {node_id}…")
        await node.stop()
        await network.stop()


async def run_all():
    """Launch all cluster nodes in-process (demo / single-machine mode)."""
    print("Starting EdgeRaft cluster on Kafka…")
    print(f"Nodes: {', '.join(CLUSTER_IDS)}")
    print("Press Ctrl+C to stop.\n")

    loop  = asyncio.get_running_loop()
    tasks = [asyncio.create_task(run_node(nid)) for nid in CLUSTER_IDS]

    try:
        await asyncio.gather(*tasks)
    except (KeyboardInterrupt, asyncio.CancelledError):
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        METRICS.print_summary()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        asyncio.run(run_all())
    else:
        asyncio.run(run_node(sys.argv[1]))
