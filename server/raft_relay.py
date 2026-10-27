"""WebSocket transport for three fixed Raft voters and their commit acknowledgements."""

import asyncio
import logging
from collections import defaultdict
from typing import Any, Awaitable, Callable

from fastapi import WebSocket, WebSocketDisconnect

from server.task_manager import utc_now

logger = logging.getLogger(__name__)
MEMBERS = ("laptop", "phone-a", "phone-b")


class RaftRelay:
    """Relays RPCs only; vote, term, log, and commit decisions stay in browser peers."""

    def __init__(self, database: Any,
                 on_commit: Callable[[dict[str, Any]], Awaitable[None]],
                 publish: Callable[[str, dict[str, Any]], Awaitable[bool]],
                 broadcast: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        self.database = database
        self.on_commit = on_commit
        self.publish = publish
        self.broadcast_dashboard = broadcast
        self.clients: dict[str, WebSocket] = {}
        self.states: dict[str, dict[str, Any]] = {}
        self.display_names: dict[str, str] = {"laptop": "Laptop"}
        self.pending_sensor_events: list[dict[str, Any]] = []
        self._sensor_lock = asyncio.Lock()
        self.pending_commits: dict[tuple[int, int], dict[str, Any]] = {}
        self.observers: set[WebSocket] = set()
        self._lock = asyncio.Lock()

    def online_members(self) -> list[str]:
        return sorted(member for member in self.clients if member in MEMBERS)

    def public(self) -> dict[str, Any]:
        return {"members": list(MEMBERS), "quorum": len(MEMBERS) // 2 + 1,
                "online_members": self.online_members(),
                "peers": [{**self.states.get(member, {"peer_id": member, "status": "offline"}),
                           "display_name": self.display_names.get(member, member)}
                          for member in MEMBERS]}

    async def _send(self, socket: WebSocket, message: dict[str, Any]) -> None:
        try:
            await socket.send_json(message)
        except Exception:
            pass

    async def _publish_raft(self, kind: str, details: dict[str, Any]) -> None:
        await self.publish("raecf.raft", {"kind": kind, **details})

    async def _publish_cluster(self) -> None:
        snapshot = self.public()
        for socket in list(self.clients.values()) + list(self.observers):
            await self._send(socket, {"type": "cluster_state", "cluster": snapshot})
        await self.broadcast_dashboard({"type": "raft_cluster", "cluster": snapshot})

    async def system_event(self, event: dict[str, Any]) -> None:
        if event.get("kind") == "sensor_reading":
            async with self._sensor_lock:
                leader = next((member for member, state in self.states.items()
                               if state.get("role") == "leader" and member in self.clients), None)
                if leader and not self.pending_sensor_events:
                    await self._send(self.clients[leader], {"type": "system_event", "event": event})
                else:
                    self.pending_sensor_events.append(event)
                    self.pending_sensor_events = self.pending_sensor_events[-500:]
                    if leader:
                        await self._flush_sensor_events_unlocked(leader)
            return
        if event.get("kind") == "resource_report":
            node = event.get("node") or {}
            client_id = str(node.get("node_id") or "")
            name = str(node.get("display_name") or "").strip()[:48]
            member_id = self.database.raft_assignment(client_id) if client_id and name else None
            if member_id in MEMBERS and name and self.display_names.get(member_id) != name:
                self.display_names[member_id] = name
                await self._publish_cluster()
        # Resource reports and non-sensor coordination events are visible to every voter.
        for member, socket in list(self.clients.items()):
            if member in MEMBERS:
                await self._send(socket, {"type": "system_event", "event": event})

    async def _flush_sensor_events(self, leader: str) -> None:
        async with self._sensor_lock:
            await self._flush_sensor_events_unlocked(leader)

    async def _flush_sensor_events_unlocked(self, leader: str) -> None:
        socket = self.clients.get(leader)
        if not socket or not self.pending_sensor_events:
            return
        queued, self.pending_sensor_events = self.pending_sensor_events, []
        for event in queued:
            await self._send(socket, {"type": "system_event", "event": event})

    async def _assign_member(self, role: str, client_id: str) -> str | None:
        if role == "laptop":
            return "laptop"
        if role != "edge":
            return None
        existing = self.database.raft_assignment(client_id)
        assignments = self.database.raft_assignments()
        if existing:
            return existing
        reserved = set(assignments.values())
        available = next((member for member in MEMBERS if member.startswith("phone-") and member not in reserved), None)
        if available is None:
            # A phone can receive a new browser ID after the laptop Wi-Fi IP changes.
            # Reclaim a persisted slot only when its previous voter is not connected.
            for member in ("phone-a", "phone-b"):
                if member not in self.clients:
                    available = member
                    break
        if available:
            self.database.assign_raft_member(client_id, available, utc_now())
        return available

    async def serve(self, websocket: WebSocket) -> None:
        await websocket.accept()
        member_id: str | None = None
        try:
            hello = await websocket.receive_json()
            if hello.get("type") != "join" or hello.get("role") not in {"laptop", "edge", "observer"}:
                await websocket.close(code=1008, reason="Expected a Raft join message")
                return
            client_id = str(hello.get("client_id") or "")[:120]
            role = hello["role"]
            if role in {"laptop", "edge"} and not client_id:
                await websocket.close(code=1008, reason="A stable client_id is required")
                return
            if role == "observer":
                member_id = None
            else:
                async with self._lock:
                    member_id = await self._assign_member(role, client_id)
            if role != "observer" and member_id is None:
                await websocket.send_json({"type": "join_rejected", "reason": "Both phone voter slots are currently connected. Close an old /edge page or reuse its browser storage."})
                await websocket.close(code=1008)
                return
            if member_id:
                old = self.clients.get(member_id)
                if old and old is not websocket:
                    try:
                        await old.close(code=4001, reason="Peer reconnected elsewhere")
                    except Exception:
                        pass
                self.clients[member_id] = websocket
                self.states.setdefault(member_id, {"peer_id": member_id, "status": "online"})
                display_name = str(hello.get("display_name") or "").strip()[:48]
                if display_name:
                    self.display_names[member_id] = display_name
            else:
                self.observers.add(websocket)
            await websocket.send_json({"type": "join_ack", "member_id": member_id or "observer",
                                       "voter": bool(member_id), "members": list(MEMBERS),
                                       "cluster": self.public()})
            await self._publish_cluster()
            await self._publish_raft("peer_joined", {"member_id": member_id or "observer", "role": role})
            while True:
                message = await websocket.receive_json()
                kind = message.get("type")
                if kind == "raft_message" and member_id:
                    packet = message.get("message")
                    if not isinstance(packet, dict) or packet.get("to") not in (None, "*", *MEMBERS):
                        continue
                    packet = {**packet, "from": member_id}
                    packet_kind = packet.get("kind", "unknown")
                    for recipient, peer_socket in list(self.clients.items()):
                        if recipient != member_id and (packet.get("to") in (None, "*", recipient)):
                            await self._send(peer_socket, {"type": "raft_message", "message": packet})
                    if packet_kind in {"request_vote", "vote_response", "append_entries", "append_response"}:
                        await self._publish_raft(packet_kind, {"from": member_id, "term": packet.get("term"),
                                                                 "entry_count": len(packet.get("entries", []))})
                elif kind == "raft_state" and member_id:
                    state = message.get("state")
                    if isinstance(state, dict):
                        self.states[member_id] = {**state, "peer_id": member_id, "status": "online",
                                                  "display_name": self.display_names.get(member_id, member_id)}
                        await self._publish_cluster()
                        if state.get("role") == "leader":
                            await self._flush_sensor_events(member_id)
                elif kind == "commit_ack" and member_id:
                    await self._commit_ack(member_id, message)
        except WebSocketDisconnect:
            pass
        except Exception as exc:
            logger.info("Raft relay client ended: %s", exc)
        finally:
            if member_id and self.clients.get(member_id) is websocket:
                self.clients.pop(member_id, None)
                previous = self.states.get(member_id, {"peer_id": member_id})
                self.states[member_id] = {**previous, "status": "offline"}
                await self._publish_raft("peer_left", {"member_id": member_id})
                await self._publish_cluster()
            self.observers.discard(websocket)

    async def _commit_ack(self, member_id: str, message: dict[str, Any]) -> None:
        try:
            term = int(message["term"])
            log_index = int(message["index"])
            entry = message["entry"]
            entry_id = str(entry["entry_id"])
            if entry.get("term") != term or not isinstance(entry.get("command"), dict):
                return
        except (KeyError, TypeError, ValueError):
            return
        key = (term, log_index)
        pending = self.pending_commits.setdefault(key, {"entry": entry, "acks": set(), "processing": False})
        if pending["entry"].get("entry_id") != entry_id:
            return
        pending["acks"].add(member_id)
        await self._publish_raft("commit_ack", {"member_id": member_id, "term": term,
                                                  "index": log_index, "ack_count": len(pending["acks"])})
        quorum = len(MEMBERS) // 2 + 1
        if len(pending["acks"]) < quorum or pending["processing"]:
            return
        if not self.database.save_raft_commit(term, log_index, entry_id, entry["command"], utc_now()):
            return
        pending["processing"] = True
        try:
            await self._publish_raft("entry_committed", {"term": term, "index": log_index,
                                                           "entry_id": entry_id, "command": entry["command"]})
            await self.publish("raecf.decisions", {"term": term, "index": log_index,
                                                    "entry_id": entry_id, "command": entry["command"]})
            await self.on_commit(entry)
            self.database.mark_raft_commit_executed(entry_id)
        except Exception:
            pending["processing"] = False
            logger.exception("Committed Raft command execution failed; awaiting another peer acknowledgement")
