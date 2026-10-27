"""Print serial ports that may contain an Arduino."""

try:
    from serial.tools import list_ports
except ImportError as exc:
    raise SystemExit("Install dependencies first: python -m pip install -r requirements.txt") from exc

ports = list(list_ports.comports())
if not ports:
    print("No serial ports detected.")
for port in ports:
    print(f"{port.device}: {port.description}")
