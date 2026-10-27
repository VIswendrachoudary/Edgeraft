"""RAECF laptop coordinator API."""

import asyncio
import logging
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

import config
from server.data_ingestion import normalize_reading
from server.database import Database
from server.kafka_bus import KafkaBus
from server.models import EdgeMessage, SchedulerRequest, SimulatedReading, TaskRequest
from server.raft_relay import RaftRelay
from server.registry import NodeRegistry
from server.scheduler import Scheduler
from server.serial_reader import SerialReader
from server.task_manager import TaskManager, utc_now

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parent.parent
DASHBOARD = ROOT / "dashboard"
registry = NodeRegistry()
scheduler = Scheduler()
database: Database | None = None
task_manager: TaskManager | None = None
dashboard_sockets: set[WebSocket] = set()
sensor_history: deque[dict[str, Any]] = deque(maxlen=config.MAX_SENSOR_SAMPLES)
serial_reader: SerialReader | None = None
serial_task: asyncio.Task[None] | None = None
kafka_bus: KafkaBus | None = None
kafka_task: asyncio.Task[None] | None = None
raft_relay: RaftRelay | None = None
recent_sequence: int | None = None


async def broadcast(message: dict[str, Any]) -> None:
    disconnected = []
    for socket in list(dashboard_sockets):
        try:
            await socket.send_json(message)
        except Exception:
            disconnected.append(socket)
    for socket in disconnected:
        dashboard_sockets.discard(socket)


async def _reading(payload: dict[str, Any], source: str) -> dict[str, Any]:
    global recent_sequence
    if database is None:
        raise RuntimeError("Database is not initialized")
    reading = normalize_reading(payload, source)
    sequence = reading.get("sequence")
    if isinstance(sequence, int) and recent_sequence is not None and sequence > recent_sequence + 1:
        database.event(utc_now(), "serial_sequence_gap", {"previous": recent_sequence, "received": sequence}, "warning")
    if isinstance(sequence, int):
        recent_sequence = sequence
    sensor_history.append(reading)
    database.save_reading(reading)
    database.event(reading["timestamp"], "sensor_reading", {"source": source, "sequence": sequence,
                   "anomaly": reading["anomaly"]}, "warning" if reading["anomaly"] else "info")
    if kafka_bus:
        await kafka_bus.publish("raecf.telemetry", {"kind": "sensor_reading", "reading": reading})
    if raft_relay:
        await raft_relay.system_event({"kind": "sensor_reading", "reading": reading})
    await broadcast({"type": "sensor_reading", "reading": reading})
    return reading


async def _kafka_record(record: dict[str, Any]) -> None:
    await broadcast({"type": "kafka_record", "record": record})


async def _kafka_status(status: dict[str, Any]) -> None:
    await broadcast({"type": "kafka_status", "status": status})


async def _execute_raft_command(entry: dict[str, Any]) -> None:
    if not task_manager:
        raise RuntimeError("Task manager is not ready")
    command = entry.get("command", {})
    if command.get("type") == "set_auto" and isinstance(command.get("enabled"), bool):
        await broadcast({"type": "raft_command", "entry": entry, "result": "auto policy committed",
                         "auto_enabled": command["enabled"]})
        if kafka_bus:
            await kafka_bus.publish("raecf.decisions", {"kind": "auto_policy", "enabled": command["enabled"],
                                                         "entry_id": entry["entry_id"], "term": entry["term"]})
        return
    if command.get("type") == "set_constraints" and isinstance(command.get("requirements"), dict):
        requirements = command["requirements"]
        invalid = any(isinstance(requirements.get(key, 0), bool)
                      or not isinstance(requirements.get(key, 0), (int, float))
                      or requirements.get(key, 0) < 0
                      for key in ("min_memory_mb", "min_cpu_cores", "min_battery_pct"))
        invalid = invalid or requirements.get("min_battery_pct", 0) > 100 or requirements.get("min_cpu_cores", 0) > 256
        if invalid:
            await broadcast({"type": "raft_command", "entry": entry, "result": "rejected: invalid resource constraints"})
            return
        await broadcast({"type": "raft_command", "entry": entry, "result": "resource constraints committed",
                         "requirements": requirements})
        if kafka_bus:
            await kafka_bus.publish("raecf.decisions", {"kind": "resource_constraints",
                                                         "requirements": requirements,
                                                         "entry_id": entry["entry_id"], "term": entry["term"]})
        return
    if command.get("type") != "run_task":
        await broadcast({"type": "raft_command", "entry": entry, "result": "ignored: unsupported command"})
        return
    task_type = command.get("task_type")
    samples = command.get("samples")
    if task_type not in {"statistics", "filter", "anomaly"} or not isinstance(samples, list) or not samples:
        await broadcast({"type": "raft_command", "entry": entry, "result": "rejected: invalid task command"})
        return
    task = await task_manager.submit(task_type, samples[:5000], requirements=command.get("requirements") or {},
                                     force_local=bool(command.get("force_local")),
                                     task_id=entry["entry_id"])
    await broadcast({"type": "raft_command", "entry": entry, "result": "task started", "task": task,
                     "reason": command.get("reason")})
    if kafka_bus:
        await kafka_bus.publish("raecf.decisions", {"kind": "raft_task_started", "entry_id": entry["entry_id"],
                                                     "term": entry["term"], "task_id": task["task_id"],
                                                     "reason": command.get("reason")})


@asynccontextmanager
async def lifespan(_: FastAPI):
    global database, task_manager, serial_reader, serial_task, kafka_bus, kafka_task, raft_relay
    database = Database(config.DATABASE_PATH)
    kafka_bus = KafkaBus(config.KAFKA_BOOTSTRAP_SERVERS, config.KAFKA_RETRY_SECONDS,
                         _kafka_record, _kafka_status)
    kafka_task = asyncio.create_task(kafka_bus.run())
    task_manager = TaskManager(registry, scheduler, database, config.NODE_TIMEOUT, config.TASK_TIMEOUT,
                               config.MAX_TASK_RETRIES, config.SCHEDULER_POLICY, broadcast,
                               kafka_bus.publish)
    raft_relay = RaftRelay(database, _execute_raft_command, kafka_bus.publish, broadcast)
    if config.SERIAL_ENABLED and config.ARDUINO_PORT:
        serial_reader = SerialReader(config.ARDUINO_PORT, config.ARDUINO_BAUD,
                                     lambda item: _reading(item, "arduino_synthetic"))
        serial_task = asyncio.create_task(serial_reader.run())
    reaper = asyncio.create_task(_reaper_loop())
    try:
        yield
    finally:
        reaper.cancel()
        if serial_task:
            serial_task.cancel()
        if kafka_bus:
            await kafka_bus.stop()
        if kafka_task:
            kafka_task.cancel()
        for task in (reaper, serial_task, kafka_task):
            if task:
                try:
                    await task
                except asyncio.CancelledError:
                    pass


app = FastAPI(title="RAECF Edge Coordinator", version="0.2.0", lifespan=lifespan)


async def _reaper_loop() -> None:
    while True:
        if task_manager:
            await task_manager.reap_timeouts()
        now = time.time()
        old_status = {node_id: node.status for node_id, node in registry.nodes.items()}
        for node_data in registry.snapshots(now, config.NODE_TIMEOUT):
            if old_status.get(node_data["node_id"]) != node_data["status"]:
                await broadcast({"type": "node_update", "node": node_data})
        await asyncio.sleep(1)


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(DASHBOARD / "index.html", headers={"Cache-Control": "no-store"})


@app.get("/edge", include_in_schema=False)
async def edge_page() -> FileResponse:
    return FileResponse(ROOT / "edge" / "index.html", headers={"Cache-Control": "no-store"})


@app.get("/{asset}", include_in_schema=False)
async def static_asset(asset: str) -> FileResponse:
    allowed = {"dashboard.css": DASHBOARD, "dashboard.js": DASHBOARD,
               "edge.css": ROOT / "edge", "edge.js": ROOT / "edge", "raft.js": ROOT / "edge"}
    if asset not in allowed:
        raise HTTPException(status_code=404, detail="Not found")
    media = "text/css" if asset.endswith(".css") else "text/javascript"
    return FileResponse(allowed[asset] / asset, media_type=media, headers={"Cache-Control": "no-store"})


@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "service": "raecf-coordinator", "stage": "prototype",
            "serial_configured": bool(config.SERIAL_ENABLED and config.ARDUINO_PORT),
            "serial_error": serial_reader.error if serial_reader else None,
            "kafka_status": kafka_bus.status if kafka_bus else "stopped"}


@app.get("/api/state")
async def state() -> dict[str, Any]:
    now = time.time()
    persisted_readings = list(reversed(database.recent("sensor_readings", config.MAX_SENSOR_SAMPLES))) if database else []
    return {"nodes": registry.snapshots(now, config.NODE_TIMEOUT), "readings": list(sensor_history) or persisted_readings,
            "tasks": database.recent("tasks", 30) if database else [],
            "events": database.recent("events", 50) if database else [],
            "scheduler_policy": task_manager.policy if task_manager else config.SCHEDULER_POLICY,
            "serial_error": serial_reader.error if serial_reader else None,
            "kafka": kafka_bus.public() if kafka_bus else {"status": "stopped"},
            "raft": raft_relay.public() if raft_relay else {"members": ["laptop", "phone-a", "phone-b"],
                                                             "quorum": 2, "online_members": [], "peers": []}}


@app.post("/api/tasks")
async def create_task(request: TaskRequest) -> dict[str, Any]:
    if not task_manager:
        raise HTTPException(503, "Task manager is starting")
    try:
        task = await task_manager.submit(request.task_type, request.samples, request.requirements,
                                         request.prefer_node_id, request.force_local)
    except Exception as exc:
        logger.exception("Task submission failed")
        raise HTTPException(500, str(exc)) from exc
    return task


@app.post("/api/scheduler")
async def set_scheduler(request: SchedulerRequest) -> dict[str, str]:
    if not task_manager:
        raise HTTPException(503, "Task manager is starting")
    task_manager.policy = request.policy
    await broadcast({"type": "scheduler_policy", "policy": request.policy})
    return {"policy": request.policy}


@app.post("/api/readings/simulated")
async def add_simulated_reading(request: SimulatedReading) -> dict[str, Any]:
    try:
        return await _reading(request.model_dump(), "simulated")
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.websocket("/ws/connectivity")
async def connectivity_socket(websocket: WebSocket) -> None:
    await websocket.accept()
    await websocket.send_json({"type": "ready", "message": "WebSocket connected"})
    try:
        while True:
            message = await websocket.receive_json()
            if message.get("type") == "ping":
                await websocket.send_json({"type": "pong", "client_time": message.get("client_time"),
                                           "server_time": datetime.now(timezone.utc).isoformat()})
    except WebSocketDisconnect:
        pass


@app.websocket("/ws/dashboard")
async def dashboard_socket(websocket: WebSocket) -> None:
    await websocket.accept()
    dashboard_sockets.add(websocket)
    await websocket.send_json({"type": "state", "state": await state()})
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        dashboard_sockets.discard(websocket)


@app.websocket("/ws/raft")
async def raft_socket(websocket: WebSocket) -> None:
    if not raft_relay:
        await websocket.close(code=1013, reason="Raft relay is starting")
        return
    await raft_relay.serve(websocket)


@app.websocket("/ws/edge")
async def edge_socket(websocket: WebSocket) -> None:
    await websocket.accept()
    node = None
    try:
        hello = EdgeMessage.model_validate(await websocket.receive_json())
        if hello.type != "register" or not hello.node_id:
            await websocket.close(code=1008, reason="First message must register a node_id")
            return
        node = registry.register(hello.node_id, hello.display_name or hello.node_id, websocket, time.time())
        await websocket.send_json({"type": "registered", "node_id": node.node_id,
                                  "heartbeat_interval": config.HEARTBEAT_INTERVAL,
                                  "resource_report_interval": config.RESOURCE_REPORT_INTERVAL})
        await broadcast({"type": "node_update", "node": node.public()})
        if database:
            database.event(utc_now(), "node_connected", {"node_id": node.node_id})
        while True:
            message = EdgeMessage.model_validate(await websocket.receive_json())
            node.last_seen = time.time()
            node.status = "online"
            node.offline_reason = None
            if message.type == "heartbeat":
                await websocket.send_json({"type": "heartbeat_ack", "server_time": utc_now()})
            elif message.type == "resource_report" and message.resources:
                node.resources = message.resources.model_dump()
                if kafka_bus:
                    await kafka_bus.publish("raecf.telemetry", {"kind": "resource_report", "node": node.public()})
                if raft_relay:
                    await raft_relay.system_event({"kind": "resource_report", "node": node.public()})
                await broadcast({"type": "node_update", "node": node.public()})
            elif message.type == "task_ack" and message.task_id and task_manager:
                await task_manager.acknowledge(node.node_id, message.task_id)
            elif message.type == "task_result" and message.task_id and task_manager:
                accepted = await task_manager.result(node.node_id, message.task_id, message.result)
                await websocket.send_json({"type": "result_ack", "task_id": message.task_id, "accepted": accepted})
            elif message.type == "task_error" and message.task_id and task_manager:
                await task_manager.fail(node.node_id, message.task_id, message.error or "Edge task failed")
        
    except WebSocketDisconnect as exc:
        if node:
            node.offline_reason = f"Edge browser WebSocket closed (code {exc.code})"
    except Exception as exc:
        logger.warning("Edge client protocol error: %s", exc)
        try:
            await websocket.close(code=1003, reason="Invalid edge protocol message")
        except Exception:
            pass
    finally:
        if node:
            node.socket_connected = False
            node.status = "offline"
            if node.offline_reason is None:
                node.offline_reason = "Edge browser left or lost its WebSocket"
            if database:
                database.event(utc_now(), "node_disconnected", {"node_id": node.node_id})
            await broadcast({"type": "node_update", "node": node.public()})
