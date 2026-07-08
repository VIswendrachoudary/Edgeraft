"""
core/log_entry.py
─────────────────
Represents a single entry in the EdgeRaft replicated log.

Each entry carries the Raft term it was created in, its position
(index) in the log, and an arbitrary command — in EdgeRaft this is
typically an IoT device state update (e.g. a sensor reading or a
device-configuration change).
"""
from dataclasses import dataclass
from typing import Any


@dataclass
class LogEntry:
    term: int    # Raft term when the entry was appended by the leader
    index: int   # 0-based position in the log
    command: Any # Application command; usually a dict for IoT payloads

    # ── Serialisation ──────────────────────────────────────────────────────
    def to_dict(self) -> dict:
        return {"term": self.term, "index": self.index, "command": self.command}

    @staticmethod
    def from_dict(d: dict) -> "LogEntry":
        return LogEntry(term=d["term"], index=d["index"], command=d["command"])

    def __repr__(self) -> str:
        return f"LogEntry(term={self.term}, idx={self.index}, cmd={self.command})"
