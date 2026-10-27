from server.registry import NodeRegistry


class DummyWebSocket:
    pass


def test_explicit_websocket_disconnect_stays_offline():
    registry = NodeRegistry()
    node = registry.register("phone-a", "Phone A", DummyWebSocket(), now=100)
    node.socket_connected = False
    node.offline_reason = "Edge browser WebSocket closed (code 1000)"
    snapshot = registry.snapshots(now=101, timeout=30)[0]
    assert snapshot["status"] == "offline"
    assert snapshot["offline_reason"] == "Edge browser WebSocket closed (code 1000)"


def test_stale_heartbeat_explains_offline_status():
    registry = NodeRegistry()
    registry.register("phone-b", "Phone B", DummyWebSocket(), now=100)
    snapshot = registry.snapshots(now=131, timeout=30)[0]
    assert snapshot["status"] == "offline"
    assert "No heartbeat" in snapshot["offline_reason"]
