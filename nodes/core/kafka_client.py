"""
core/kafka_client.py
─────────────────────
Kafka network adapter for EdgeRaft.

Each node gets its own KafkaNetwork instance that wraps a Confluent
Kafka Producer and Consumer.  All Raft RPCs are serialised as JSON
and published to dedicated topics:

    raft-votes      — RequestVote / RequestVoteResponse
    raft-heartbeat  — AppendEntries / AppendEntriesResponse
    raft-log        — (reserved for future use)
    raft-state      — fallback / membership

Direct messages include a "target_id" field in the payload; each
consumer ignores messages not addressed to it (handled in node.py).

Dynamic cluster size
────────────────────
Pass known_peers (a list of all peer node_ids) so the network knows
the full cluster membership.  This replaces the previous hardcoded
[1, 2, 3] list and enables correct majority calculation for any
cluster size.
"""

import json
import asyncio
from confluent_kafka import Producer, Consumer
import logging


class KafkaNetwork:
    def __init__(
        self,
        broker: str = "localhost:9092",
        node_id: str = None,
        known_peers: list[str] | None = None,
    ):
        self.broker  = broker
        self.node_id = node_id

        # Full cluster membership (including self)
        self._known_peers = known_peers or []

        self.producer = Producer({"bootstrap.servers": self.broker})
        self.consumer = Consumer({
            "bootstrap.servers": self.broker,
            "group.id":          f"edgeraft-group-{self.node_id}",
            "auto.offset.reset": "latest",
        })

        self.logger      = logging.getLogger(f"KafkaNetwork-{self.node_id}")
        self.running     = False
        self.node        = None
        self.consume_task = None

        self.topic_mapping = {
            "RequestVote":            "raft-votes",
            "RequestVoteResponse":    "raft-votes",
            "AppendEntries":          "raft-heartbeat",
            "AppendEntriesResponse":  "raft-heartbeat",
        }

    # ── Cluster membership ────────────────────────────────────────────────────

    @property
    def nodes(self) -> dict:
        """
        Returns a dict keyed by every known node_id (including self).
        Used by node.py for majority calculation and peer iteration.
        """
        all_ids = list({self.node_id} | set(self._known_peers))
        return {nid: None for nid in all_ids}

    def set_node(self, node):
        self.node = node

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self):
        self.running = True
        self.consumer.subscribe(["raft-log", "raft-votes", "raft-heartbeat", "raft-state"])
        self.consume_task = asyncio.create_task(self._consume_loop())

    async def stop(self):
        self.running = False
        if self.consume_task:
            self.consume_task.cancel()
            try:
                await self.consume_task
            except asyncio.CancelledError:
                pass
        self.consumer.close()
        self.producer.flush()

    # ── Message consumption ───────────────────────────────────────────────────

    async def _consume_loop(self):
        try:
            while self.running:
                msg = self.consumer.poll(0.1)

                if msg is None:
                    await asyncio.sleep(0.01)
                    continue
                if msg.error():
                    self.logger.error(f"Consumer error: {msg.error()}")
                    continue
                if not self.node:
                    continue

                try:
                    val       = json.loads(msg.value().decode("utf-8"))
                    sender_id = val.get("sender_id")

                    # Ignore own reflections
                    if sender_id == self.node_id:
                        continue

                    # Inject Kafka offset as logical clock for heartbeats
                    if val.get("type") == "AppendEntries":
                        val["_kafka_offset"] = msg.offset()

                    await self.node.handle_message(sender_id, val)
                except Exception as e:
                    self.logger.error(f"Error processing message: {e}")

        except asyncio.CancelledError:
            pass

    # ── Message production ────────────────────────────────────────────────────

    async def broadcast(self, sender_id: str, msg: dict):
        """Publish a message to all peers via the appropriate topic."""
        msg["sender_id"] = sender_id
        topic = self.topic_mapping.get(msg["type"], "raft-state")
        self.producer.produce(topic, value=json.dumps(msg).encode("utf-8"))
        self.producer.poll(0)

    async def send_message(self, sender_id: str, target_id: str, msg: dict):
        """
        Publish a targeted message.  The target_id is embedded in the
        payload so each consuming node can self-filter.
        """
        msg["sender_id"] = sender_id
        msg["target_id"] = target_id
        topic = self.topic_mapping.get(msg["type"], "raft-state")
        self.producer.produce(topic, value=json.dumps(msg).encode("utf-8"))
        self.producer.poll(0)
