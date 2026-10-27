"""Small SQLite event, sensor, and task history store."""

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=10)
        connection.row_factory = sqlite3.Row
        return connection

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        db = self.connect()
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def initialize(self) -> None:
        with self.connection() as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL,
                    level TEXT NOT NULL, message TEXT NOT NULL, details TEXT
                );
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                    status TEXT NOT NULL, task_type TEXT NOT NULL, node_id TEXT,
                    attempts INTEGER NOT NULL, payload TEXT NOT NULL, result TEXT, error TEXT
                );
                CREATE TABLE IF NOT EXISTS sensor_readings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, sequence INTEGER, timestamp TEXT NOT NULL,
                    temperature_c REAL NOT NULL, vibration_g REAL NOT NULL, current_a REAL NOT NULL,
                    source TEXT NOT NULL, anomaly TEXT
                );
                CREATE TABLE IF NOT EXISTS raft_assignments (
                    client_id TEXT PRIMARY KEY, member_id TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS raft_commits (
                    term INTEGER NOT NULL, log_index INTEGER NOT NULL, entry_id TEXT NOT NULL UNIQUE,
                    command TEXT NOT NULL, committed_at TEXT NOT NULL, executed INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(term, log_index)
                );
            """)
            raft_columns = {row["name"] for row in db.execute("PRAGMA table_info(raft_commits)").fetchall()}
            if "executed" not in raft_columns:
                db.execute("ALTER TABLE raft_commits ADD COLUMN executed INTEGER NOT NULL DEFAULT 0")

    def event(self, timestamp: str, message: str, details: Any = None, level: str = "info") -> None:
        with self.connection() as db:
            db.execute("INSERT INTO events(timestamp,level,message,details) VALUES(?,?,?,?)",
                       (timestamp, level, message, json.dumps(details) if details is not None else None))

    def save_task(self, task: dict[str, Any]) -> None:
        with self.connection() as db:
            db.execute("""INSERT OR REPLACE INTO tasks
                (task_id,created_at,updated_at,status,task_type,node_id,attempts,payload,result,error)
                VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (task["task_id"], task["created_at"], task["updated_at"], task["status"],
                 task["task_type"], task.get("node_id"), task["attempts"], json.dumps(task["payload"]),
                 json.dumps(task["result"]) if task.get("result") is not None else None, task.get("error")))

    def save_reading(self, reading: dict[str, Any]) -> None:
        with self.connection() as db:
            db.execute("""INSERT INTO sensor_readings(sequence,timestamp,temperature_c,vibration_g,current_a,source,anomaly)
                VALUES(?,?,?,?,?,?,?)""", (reading.get("sequence"), reading["timestamp"], reading["temperature_c"],
                reading["vibration_g"], reading["current_a"], reading["source"], reading.get("anomaly")))

    def raft_assignment(self, client_id: str) -> str | None:
        with self.connection() as db:
            row = db.execute("SELECT member_id FROM raft_assignments WHERE client_id=?", (client_id,)).fetchone()
        return row["member_id"] if row else None

    def raft_assignments(self) -> dict[str, str]:
        with self.connection() as db:
            rows = db.execute("SELECT client_id,member_id FROM raft_assignments").fetchall()
        return {row["client_id"]: row["member_id"] for row in rows}

    def assign_raft_member(self, client_id: str, member_id: str, timestamp: str) -> None:
        with self.connection() as db:
            db.execute("DELETE FROM raft_assignments WHERE member_id=? AND client_id<>?", (member_id, client_id))
            db.execute("INSERT OR IGNORE INTO raft_assignments(client_id,member_id,created_at) VALUES(?,?,?)",
                       (client_id, member_id, timestamp))

    def save_raft_commit(self, term: int, log_index: int, entry_id: str,
                         command: dict[str, Any], timestamp: str) -> bool:
        with self.connection() as db:
            cursor = db.execute("INSERT OR IGNORE INTO raft_commits(term,log_index,entry_id,command,committed_at) VALUES(?,?,?,?,?)",
                                (term, log_index, entry_id, json.dumps(command), timestamp))
            row = db.execute("SELECT executed FROM raft_commits WHERE entry_id=?", (entry_id,)).fetchone()
        return bool(row and not row["executed"])

    def mark_raft_commit_executed(self, entry_id: str) -> None:
        with self.connection() as db:
            db.execute("UPDATE raft_commits SET executed=1 WHERE entry_id=?", (entry_id,))

    def task_by_id(self, task_id: str) -> dict[str, Any] | None:
        with self.connection() as db:
            row = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if row is None:
            return None
        item = dict(row)
        item["payload"] = json.loads(item["payload"])
        item["result"] = json.loads(item["result"]) if item["result"] else None
        return item

    def recent(self, table: str, limit: int = 100) -> list[dict[str, Any]]:
        allowed = {"events": "id", "tasks": "created_at", "sensor_readings": "id"}
        if table not in allowed:
            raise ValueError("Unsupported table")
        with self.connection() as db:
            rows = db.execute(f"SELECT * FROM {table} ORDER BY {allowed[table]} DESC LIMIT ?", (limit,)).fetchall()
        values = [dict(row) for row in rows]
        if table == "tasks":
            for item in values:
                item["payload"] = json.loads(item["payload"])
                item["result"] = json.loads(item["result"]) if item["result"] else None
        elif table == "events":
            for item in values:
                item["details"] = json.loads(item["details"]) if item["details"] else None
        return values
