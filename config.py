"""Environment-backed configuration for the RAECF prototype."""

import os


def _bool(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8000"))
ARDUINO_PORT = os.getenv("ARDUINO_PORT", "").strip()
ARDUINO_BAUD = int(os.getenv("ARDUINO_BAUD", "115200"))
SERIAL_ENABLED = _bool("SERIAL_ENABLED", False)
RESOURCE_REPORT_INTERVAL = float(os.getenv("RESOURCE_REPORT_INTERVAL", "5"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "5"))
NODE_TIMEOUT = float(os.getenv("NODE_TIMEOUT", "30"))
TASK_TIMEOUT = float(os.getenv("TASK_TIMEOUT", "30"))
MAX_TASK_RETRIES = int(os.getenv("MAX_TASK_RETRIES", "2"))
SCHEDULER_POLICY = os.getenv("SCHEDULER_POLICY", "resource_aware")
DATABASE_PATH = os.getenv("DATABASE_PATH", "data/raecf.db")
MAX_SENSOR_SAMPLES = int(os.getenv("MAX_SENSOR_SAMPLES", "500"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_RETRY_SECONDS = float(os.getenv("KAFKA_RETRY_SECONDS", "5"))
RAFT_ELECTION_MIN_MS = int(os.getenv("RAFT_ELECTION_MIN_MS", "1800"))
RAFT_ELECTION_MAX_MS = int(os.getenv("RAFT_ELECTION_MAX_MS", "3200"))
RAFT_HEARTBEAT_MS = int(os.getenv("RAFT_HEARTBEAT_MS", "700"))
