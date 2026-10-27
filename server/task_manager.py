"""Task lifecycle, retry handling, and laptop fallback."""

import asyncio
import math
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from server.scheduler import Scheduler


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def execute_local(task_type: str, samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Execute the same safe, fixed task set used by browser nodes."""
    numeric_fields = ("temperature_c", "vibration_g", "current_a")
    if task_type == "statistics":
        summary: dict[str, Any] = {"count": len(samples)}
        for field in numeric_fields:
            values = [float(row[field]) for row in samples if isinstance(row.get(field), (int, float))]
            if values:
                summary[field] = {"mean": sum(values) / len(values), "min": min(values), "max": max(values)}
        return summary
    if task_type == "filter":
        valid = [row for row in samples if all(
            isinstance(row.get(field), (int, float)) and math.isfinite(float(row[field])) for field in numeric_fields
        )]
        return {"input_count": len(samples), "valid_count": len(valid), "samples": valid}
    if task_type == "anomaly":
        checks = (("temperature_c", 80.0), ("vibration_g", 2.0), ("current_a", 10.0))
        flagged = []
        for sample in samples:
            reasons = [f"{field} above {limit:g}" for field, limit in checks
                       if isinstance(sample.get(field), (int, float)) and sample[field] > limit]
            if reasons:
                flagged.append({"sample": sample, "reasons": reasons})
        return {"checked": len(samples), "anomaly_count": len(flagged), "anomalies": flagged}
    raise ValueError(f"Unsupported task type: {task_type}")


class TaskManager:
    def __init__(self, registry: Any, scheduler: Scheduler, database: Any,
                 node_timeout: float, task_timeout: float, max_retries: int,
                 policy: str, broadcast: Callable[[dict[str, Any]], Awaitable[None]],
                 publish_event: Callable[[str, dict[str, Any]], Awaitable[bool]] | None = None) -> None:
        self.registry = registry
        self.scheduler = scheduler
        self.database = database
        self.node_timeout = node_timeout
        self.task_timeout = task_timeout
        self.max_retries = max_retries
        self.policy = policy
        self.broadcast = broadcast
        self.publish_event = publish_event
        self.tasks: dict[str, dict[str, Any]] = {}

    async def submit(self, task_type: str, samples: list[dict[str, Any]], requirements: dict[str, float] | None = None,
                     prefer_node_id: str | None = None, force_local: bool = False,
                     task_id: str | None = None) -> dict[str, Any]:
        if task_id:
            existing = self.tasks.get(task_id)
            if existing:
                return self.public(existing)
            persisted = self.database.task_by_id(task_id)
            if persisted:
                return persisted
        now = utc_now()
        task = {"task_id": task_id or str(uuid.uuid4()), "created_at": now, "updated_at": now, "status": "pending",
                "task_type": task_type, "node_id": None, "attempts": 0,
                "payload": {"task_type": task_type, "samples": samples}, "requirements": requirements or {},
                "result": None, "error": None, "_deadline": 0.0, "_tried_nodes": [],
                "_start_monotonic": time.perf_counter()}
        self.tasks[task["task_id"]] = task
        if force_local:
            task["error"] = "Laptop fallback requested by operator"
            await self._fallback(task)
        else:
            await self._dispatch(task, prefer_node_id)
        return self.public(task)

    def public(self, task: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in task.items() if not k.startswith("_") and k != "requirements"}

    async def _dispatch(self, task: dict[str, Any], prefer_node_id: str | None = None) -> None:
        now = time.time()
        online = self.registry.online(now, self.node_timeout)
        candidates = [n for n in online if n.node_id not in task["_tried_nodes"]]
        node, reason = self.scheduler.choose(candidates, task["task_type"], task["requirements"],
                                              self.policy, prefer_node_id)
        if node is None:
            task["error"] = reason
            await self._fallback(task)
            return
        task["status"] = "assigned"
        task["node_id"] = node.node_id
        task["attempts"] += 1
        task["_tried_nodes"].append(node.node_id)
        task["_deadline"] = now + self.task_timeout
        node.assigned_tasks += 1
        task["updated_at"] = utc_now()
        self.database.save_task(self.public(task))
        try:
            await node.websocket.send_json({"type": "task", "task_id": task["task_id"], **task["payload"]})
        except Exception as exc:
            node.status = "offline"
            node.assigned_tasks = max(0, node.assigned_tasks - 1)
            task["error"] = f"Could not deliver task: {exc}"
            await self._dispatch(task)
            return
        await self._event("task_assigned", {"task_id": task["task_id"], "node_id": node.node_id,
                                              "decision": reason, "attempt": task["attempts"]})
        await self.broadcast({"type": "task_update", "task": self.public(task), "decision": reason})

    async def acknowledge(self, node_id: str, task_id: str) -> None:
        task = self.tasks.get(task_id)
        if task and task["node_id"] == node_id and task["status"] == "assigned":
            task["status"] = "acknowledged"
            task["updated_at"] = utc_now()
            self.database.save_task(self.public(task))
            await self.broadcast({"type": "task_update", "task": self.public(task)})

    async def result(self, node_id: str, task_id: str, result: Any) -> bool:
        task = self.tasks.get(task_id)
        if not task or task["node_id"] != node_id or task["status"] not in {"assigned", "acknowledged"}:
            return False
        task["status"] = "completed"
        if isinstance(result, dict):
            result = {**result, "end_to_end_ms": round((time.perf_counter() - task["_start_monotonic"]) * 1000, 3)}
        task["result"] = result
        task["updated_at"] = utc_now()
        node = self.registry.nodes.get(node_id)
        if node:
            node.completed_tasks += 1
            node.assigned_tasks = max(0, node.assigned_tasks - 1)
        self.database.save_task(self.public(task))
        await self._event("task_completed", {"task_id": task_id, "node_id": node_id})
        await self.broadcast({"type": "task_update", "task": self.public(task)})
        return True

    async def fail(self, node_id: str, task_id: str, error: str) -> None:
        task = self.tasks.get(task_id)
        if not task or task["node_id"] != node_id or task["status"] not in {"assigned", "acknowledged"}:
            return
        node = self.registry.nodes.get(node_id)
        if node:
            node.assigned_tasks = max(0, node.assigned_tasks - 1)
        task["error"] = error[:500]
        task["updated_at"] = utc_now()
        if task["attempts"] <= self.max_retries:
            await self._dispatch(task)
        else:
            await self._fallback(task)

    async def _fallback(self, task: dict[str, Any]) -> None:
        task["status"] = "fallback"
        task["node_id"] = "laptop"
        started = time.perf_counter()
        result = execute_local(task["task_type"], task["payload"]["samples"])
        result["execution_ms"] = round((time.perf_counter() - started) * 1000, 3)
        result["end_to_end_ms"] = round((time.perf_counter() - task["_start_monotonic"]) * 1000, 3)
        result["executor"] = "laptop"
        result["sample_sources"] = sorted({str(row.get("source") or "unknown") for row in task["payload"]["samples"]})
        task["result"] = result
        task["updated_at"] = utc_now()
        self.database.save_task(self.public(task))
        await self._event("task_fallback", {"task_id": task["task_id"], "reason": task["error"]})
        await self.broadcast({"type": "task_update", "task": self.public(task)})

    async def reap_timeouts(self) -> None:
        now = time.time()
        for task in list(self.tasks.values()):
            if task["status"] not in {"assigned", "acknowledged"} or now < task["_deadline"]:
                continue
            node = self.registry.nodes.get(task["node_id"])
            if node:
                node.assigned_tasks = max(0, node.assigned_tasks - 1)
            task["error"] = "Task timed out"
            task["updated_at"] = utc_now()
            if task["attempts"] <= self.max_retries:
                await self._dispatch(task)
            else:
                await self._fallback(task)

    async def _event(self, message: str, details: dict[str, Any]) -> None:
        self.database.event(utc_now(), message, details)
        if self.publish_event:
            await self.publish_event("raecf.tasks", {"event": message, **details})
