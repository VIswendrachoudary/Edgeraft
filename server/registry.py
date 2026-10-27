"""In-memory registry for connected browser edge nodes."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from fastapi import WebSocket

from server.scheduler import resource_score


@dataclass
class Node:
    node_id: str
    display_name: str
    websocket: WebSocket
    connected_at: float
    last_seen: float
    resources: dict[str, Any] = field(default_factory=dict)
    completed_tasks: int = 0
    assigned_tasks: int = 0
    status: str = "online"
    offline_reason: str | None = None
    socket_connected: bool = True

    def public(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "display_name": self.display_name,
            "status": self.status,
            "connected_at": datetime.fromtimestamp(self.connected_at, timezone.utc).isoformat(),
            "last_seen": datetime.fromtimestamp(self.last_seen, timezone.utc).isoformat(),
            "resources": self.resources,
            "completed_tasks": self.completed_tasks,
            "assigned_tasks": self.assigned_tasks,
            "scheduler_score": resource_score(self),
            "offline_reason": self.offline_reason,
        }


class NodeRegistry:
    def __init__(self) -> None:
        self.nodes: dict[str, Node] = {}

    def register(self, node_id: str, display_name: str, websocket: WebSocket, now: float) -> Node:
        old = self.nodes.get(node_id)
        completed = old.completed_tasks if old else 0
        node = Node(node_id, display_name, websocket, now, now, {}, completed, 0)
        self.nodes[node_id] = node
        return node

    def online(self, now: float, timeout: float) -> list[Node]:
        return [n for n in self.nodes.values() if n.socket_connected and now - n.last_seen <= timeout and n.status == "online"]

    def snapshots(self, now: float, timeout: float) -> list[dict[str, Any]]:
        result = []
        for node in self.nodes.values():
            if not node.socket_connected:
                node.status = "offline"
                node.offline_reason = node.offline_reason or "Edge browser WebSocket is disconnected"
            elif now - node.last_seen <= timeout:
                node.status = "online"
                node.offline_reason = None
            else:
                node.status = "offline"
                node.offline_reason = f"No heartbeat received for {int(now - node.last_seen)} seconds"
            result.append(node.public())
        return result

