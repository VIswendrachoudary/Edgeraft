from fastapi.testclient import TestClient

from server import app as app_module


def test_health_dashboard_and_connectivity(tmp_path, monkeypatch):
    monkeypatch.setattr(app_module.config, "DATABASE_PATH", str(tmp_path / "api.db"))
    with TestClient(app_module.app) as client:
        assert client.get("/").status_code == 200
        assert client.get("/api/health").json()["status"] == "ok"
        with client.websocket_connect("/ws/connectivity") as websocket:
            assert websocket.receive_json()["type"] == "ready"
            websocket.send_json({"type": "ping", "client_time": 12})
            assert websocket.receive_json()["client_time"] == 12


def test_simulated_reading_and_local_task_fallback(tmp_path, monkeypatch):
    monkeypatch.setattr(app_module.config, "DATABASE_PATH", str(tmp_path / "api.db"))
    with TestClient(app_module.app) as client:
        response = client.post("/api/readings/simulated", json={
            "sequence": 1, "timestamp": "demo", "temperature_c": 30,
            "vibration_g": .3, "current_a": 1.2, "source": "simulated"})
        assert response.status_code == 200
        task = client.post("/api/tasks", json={"task_type": "statistics", "force_local": True,
            "samples": [{"temperature_c": 30, "vibration_g": .3, "current_a": 1.2, "source": "simulated"}]})
        assert task.status_code == 200
        assert task.json()["status"] == "fallback"
        assert task.json()["result"]["count"] == 1
