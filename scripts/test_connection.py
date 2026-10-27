"""Check a running RAECF server over HTTP and WebSocket."""

import argparse
import json
import urllib.request
from urllib.parse import urlparse

from websockets.sync.client import connect

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("base_url", help="For example http://192.168.1.12:8000")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    with urllib.request.urlopen(f"{base}/api/health", timeout=5) as response:
        print("HTTP:", response.status, response.read().decode())
    parts = urlparse(base)
    ws_scheme = "wss" if parts.scheme == "https" else "ws"
    ws_url = f"{ws_scheme}://{parts.netloc}/ws/connectivity"
    with connect(ws_url, open_timeout=5) as socket:
        print("WebSocket ready:", socket.recv())
        socket.send(json.dumps({"type": "ping", "client_time": 1}))
        print("WebSocket pong:", socket.recv())


if __name__ == "__main__":
    main()
