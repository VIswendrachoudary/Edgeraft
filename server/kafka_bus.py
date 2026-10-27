"""Kafka-backed event stream with reconnecting local fallback."""

import asyncio
import json
import logging
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)
TOPICS = ("raecf.telemetry", "raecf.decisions", "raecf.tasks", "raecf.raft", "raecf.events")


class KafkaBus:
    def __init__(self, bootstrap_servers: str, retry_seconds: float,
                 on_record: Callable[[dict[str, Any]], Awaitable[None]],
                 on_status: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.retry_seconds = retry_seconds
        self.on_record = on_record
        self.on_status = on_status
        self.producer: Any = None
        self.status = "connecting"
        self.last_error: str | None = None
        self.last_offset: int | None = None
        self.topic_counts = {topic: 0 for topic in TOPICS}
        self.pending: deque[tuple[str, bytes]] = deque(maxlen=1000)
        self.dropped_pending = 0
        self._stop = asyncio.Event()
        self._lock = asyncio.Lock()

    def public(self) -> dict[str, Any]:
        return {"status": self.status, "bootstrap_servers": self.bootstrap_servers,
                "last_error": self.last_error, "last_offset": self.last_offset,
                "topic_counts": self.topic_counts.copy(), "queued_local": len(self.pending),
                "dropped_local": self.dropped_pending}

    async def publish(self, topic: str, payload: dict[str, Any]) -> bool:
        if topic not in TOPICS:
            raise ValueError(f"Unknown Kafka topic: {topic}")
        envelope = {"event_id": str(uuid.uuid4()), "created_at": datetime.now(timezone.utc).isoformat(),
                    "topic": topic, "payload": payload}
        raw = json.dumps(envelope, separators=(",", ":"), default=str).encode("utf-8")
        async with self._lock:
            if self.producer is None:
                self._queue(topic, raw)
                return False
            try:
                await asyncio.wait_for(self.producer.send_and_wait(topic, raw), timeout=3)
                return True
            except Exception as exc:
                self.last_error = str(exc)
                self._queue(topic, raw)
                logger.warning("Kafka publish failed; buffering locally: %s", exc)
                return False

    def _queue(self, topic: str, raw: bytes) -> None:
        if len(self.pending) == self.pending.maxlen:
            self.dropped_pending += 1
        self.pending.append((topic, raw))

    async def _set_status(self, value: str, error: str | None = None) -> None:
        changed = self.status != value or self.last_error != error
        self.status, self.last_error = value, error
        if changed:
            await self.on_status(self.public())

    async def _flush(self) -> None:
        async with self._lock:
            while self.pending and self.producer is not None:
                topic, raw = self.pending[0]
                try:
                    await asyncio.wait_for(self.producer.send_and_wait(topic, raw), timeout=3)
                except Exception as exc:
                    self.last_error = str(exc)
                    raise
                self.pending.popleft()

    async def run(self) -> None:
        while not self._stop.is_set():
            producer = consumer = None
            try:
                from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
                producer = AIOKafkaProducer(bootstrap_servers=self.bootstrap_servers, request_timeout_ms=2500)
                await asyncio.wait_for(producer.start(), timeout=5)
                self.producer = producer
                consumer = AIOKafkaConsumer(*TOPICS, bootstrap_servers=self.bootstrap_servers,
                                            group_id=f"raecf-observer-{uuid.uuid4().hex[:8]}",
                                            auto_offset_reset="latest", enable_auto_commit=True,
                                            request_timeout_ms=2500)
                await asyncio.wait_for(consumer.start(), timeout=5)
                await self._flush()
                await self._set_status("online", None)
                async for record in consumer:
                    try:
                        envelope = json.loads(record.value.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        envelope = {"payload": {"decode_error": True}}
                    self.topic_counts[record.topic] = self.topic_counts.get(record.topic, 0) + 1
                    self.last_offset = record.offset
                    await self.on_record({"topic": record.topic, "partition": record.partition,
                                          "offset": record.offset, "timestamp": record.timestamp,
                                          "payload": envelope.get("payload", envelope)})
                    if self._stop.is_set():
                        break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.info("Kafka is unavailable; continuing with local event buffer: %s", exc)
                await self._set_status("offline", str(exc))
            finally:
                self.producer = None
                for client in (consumer, producer):
                    if client is not None:
                        try:
                            await client.stop()
                        except Exception:
                            pass
            if not self._stop.is_set():
                await asyncio.sleep(self.retry_seconds)

    async def stop(self) -> None:
        self._stop.set()
