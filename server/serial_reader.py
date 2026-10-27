"""Optional Arduino newline-delimited JSON reader."""

import asyncio
import json
import logging
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)


class SerialReader:
    def __init__(self, port: str, baud: int, on_reading: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        self.port = port
        self.baud = baud
        self.on_reading = on_reading
        self.last_sequence: int | None = None
        self.error: str | None = None

    async def run(self) -> None:
        while True:
            device = None
            try:
                import serial  # imported only when serial ingestion is configured
                device = await asyncio.to_thread(serial.Serial, self.port, self.baud, timeout=1)
                logger.info("Opened Arduino serial port %s at %s baud", self.port, self.baud)
                while True:
                    raw = await asyncio.to_thread(device.readline)
                    if not raw:
                        continue
                    try:
                        payload = json.loads(raw.decode("utf-8").strip())
                        if payload.get("type") == "status":
                            logger.info("Arduino: %s", payload.get("message", "ready"))
                            continue
                        sequence = payload.get("sequence")
                        if isinstance(sequence, int) and self.last_sequence is not None and sequence > self.last_sequence + 1:
                            logger.warning("Arduino sequence gap: %s to %s", self.last_sequence, sequence)
                        if isinstance(sequence, int):
                            self.last_sequence = sequence
                        await self.on_reading(payload)
                        self.error = None
                    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
                        self.error = str(exc)
                        logger.warning("Invalid Arduino line: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.error = str(exc)
                logger.warning("Serial read/parse error on %s: %s", self.port, exc)
                await asyncio.sleep(2)
            finally:
                if device is not None:
                    await asyncio.to_thread(device.close)
