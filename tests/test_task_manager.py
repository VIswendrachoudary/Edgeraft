import asyncio
import time

from server.database import Database
from server.registry import NodeRegistry
from server.scheduler import Scheduler
from server.task_manager import TaskManager


class FakeSocket:
    def __init__(self):
        self.messages = []

    async def send_json(self, value):
        self.messages.append(value)


def make_manager(tmp_path, max_retries=1):
    registry = NodeRegistry()
    sent_events = []

    async def broadcast(event):
        sent_events.append(event)

    manager = TaskManager(registry, Scheduler(), Database(str(tmp_path / "tasks.db")),
                          node_timeout=20, task_timeout=30, max_retries=max_retries,
                          policy="resource_aware", broadcast=broadcast)
    return manager, registry, sent_events


def sample():
    return [{"temperature_c": 25, "vibration_g": .2, "current_a": .8, "source": "simulated"}]


def test_task_assign_result_and_duplicate_result_is_ignored(tmp_path):
    async def run():
        manager, registry, _ = make_manager(tmp_path)
        node_socket = FakeSocket()
        node = registry.register("phone-a", "Phone A", node_socket, time.time())
        node.resources = {"capabilities": ["statistics"], "cpu_cores": 4, "rtt_ms": 10, "active_tasks": 0}
        task = await manager.submit("statistics", sample())
        assert task["status"] == "assigned"
        task_id = task["task_id"]
        assert node_socket.messages[0]["task_id"] == task_id
        assert await manager.result("phone-a", task_id, {"count": 1}) is True
        assert await manager.result("phone-a", task_id, {"count": 1}) is False
        assert manager.tasks[task_id]["status"] == "completed"
    asyncio.run(run())


def test_no_nodes_runs_local_fallback(tmp_path):
    async def run():
        manager, _, _ = make_manager(tmp_path)
        task = await manager.submit("statistics", sample())
        assert task["status"] == "fallback"
        assert task["node_id"] == "laptop"
        assert task["result"]["count"] == 1
    asyncio.run(run())


def test_timed_out_task_retries_then_falls_back(tmp_path):
    async def run():
        manager, registry, _ = make_manager(tmp_path, max_retries=0)
        node_socket = FakeSocket()
        node = registry.register("phone-a", "Phone A", node_socket, time.time())
        node.resources = {"capabilities": ["statistics"], "cpu_cores": 4}
        task = await manager.submit("statistics", sample())
        manager.tasks[task["task_id"]]["_deadline"] = 0
        await manager.reap_timeouts()
        assert manager.tasks[task["task_id"]]["status"] == "fallback"
    asyncio.run(run())
