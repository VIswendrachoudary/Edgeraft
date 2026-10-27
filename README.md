# RAECF: resource-aware edge demo with Raft and Kafka

RAECF is a local laptop-and-phone prototype. It combines browser workers, a fixed three-voter Raft cluster, an automatic rule-based task policy, Kafka event streaming, SQLite history, and a live dashboard. The current project has no Arduino connected; demo sensor samples are clearly labeled simulated.

## What happens automatically

- Connected voters share Raft vote, log replication, and commit messages through the FastAPI WebSocket relay. Each browser voter stores its term, vote, and log in local storage.
- The fixed voters are `laptop`, `phone-a`, and `phone-b`; a majority is two. The first two distinct `/edge` browser IDs are assigned phone slots and keep those assignments in SQLite.
- The current leader proposes an anomaly scan when a sensor reading is flagged, or a statistics task every tenth sample. A task starts only after a majority commits the command.
- The task scheduler chooses an eligible connected phone using advertised CPU cores, available RAM, task capabilities, RTT, battery, and queue information. A task with no eligible worker uses the local fallback and is labeled accordingly.
- Kafka carries telemetry, decisions, task lifecycle, Raft audit events, and general events. If Kafka is unavailable, the coordinator buffers a bounded queue in memory and retries. SQLite keeps local task, sensor, Raft assignment, and commit history.
- The laptop dashboard shows voters, leader/term, quorum, committed decisions, topic activity, devices, telemetry, and task results.

The automatic behavior is a visible deterministic policy, not an AI model. The Raft protocol coordinates committed commands; Kafka is an event stream, not a consensus mechanism.

## Start on Windows

Open PowerShell in this folder:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

`.env.example` documents supported settings. The server reads environment variables directly; copying it to `.env` does not load it automatically.

Start the single-node Kafka demo broker in another PowerShell window (Docker Desktop must be running):

```powershell
docker compose up -d
```

Then run the coordinator:

```powershell
python run_server.py
```

Kafka is optional for the web app to run. If no broker is running, the dashboard reports Kafka offline and the coordinator continues using its bounded local event buffer. The Compose configuration is a single broker for a demo, not a highly available Kafka cluster.

## Connect laptop and phones

1. On the laptop, open **http://127.0.0.1:8000**. This local URL makes the laptop browser the `laptop` Raft voter and opens the visual dashboard.
2. Find the laptop Wi-Fi IPv4 address with `ipconfig`.
3. On each phone connected to the same Wi-Fi or hotspot, open **http://LAPTOP-IP:8000/edge** and leave the page in the foreground. For example, replace `LAPTOP-IP` with the laptop's address, such as `10.216.64.80`.
4. The first two distinct phone browser IDs become `phone-a` and `phone-b`. The dashboard's Raft panel should report at least `2/2 voters online` before it can commit a command.
5. To view the dashboard from a phone, open **http://LAPTOP-IP:8000/**. That page is an observer; keep `/edge` open separately for the phone's voter/worker connection.

The phones and laptop must be able to reach the laptop on TCP 8000. If ping works but the page or WebSocket does not connect, check the Windows firewall and confirm the server prints that it is listening on `0.0.0.0:8000`. Android can suspend background tabs, so keep the `/edge` tabs visible and the screen awake during the demo.

## Reviewer demo: RAM and task constraints

The phone's **Demo resource profile** lets you set advertised RAM from 256 to 8192 MB, optionally simulate battery percentage when the browser does not expose it, and choose which operation types the phone accepts. These settings persist in that phone's browser and are reported while its worker connection is open. Simulated values are labeled in the dashboard; mobile browsers do not expose actual free RAM and may hide battery information.

On the laptop dashboard, set **Minimum RAM (MB)**, **Minimum CPU cores**, and **Minimum battery (%)**, then select **Apply cluster constraints**. The committed thresholds apply to both automatic and manual tasks. A phone below any threshold is excluded; unknown battery cannot satisfy a positive battery minimum. Try setting phone A to 512 MB and 20% battery, phone B to 4096 MB and 80% battery, then apply limits of 2048 MB and 50%. The live eligibility panel lists each phone's report and exclusion reason; task activity shows why a worker was selected or why work fell back locally. Set a minimum to 0 to disable that limit.

Raft leader election is independent of resource scheduling: the leader is whichever voter wins a majority under the Raft election timers. The dashboard shows voter roles and candidate vote counts. The scheduler separately chooses the worker for each committed task using the resource limits and selected scheduling policy; a phone can be Raft leader and still qualify as a worker if it meets the task constraints.

Select **Generate demo data** to add clearly labeled readings. Flagged anomalies automatically trigger a committed anomaly task when a leader and quorum are available. Otherwise, the system proposes a statistics task on every tenth sequence number. Use the **Auto run** toggle to pause or resume this rule on the dashboard or phone.

## Arduino Uno

The current project setup has no Uno connected. The optional sketch at `arduino/raecf_sensor.ino` emits synthetic readings over USB serial; it does not represent physical sensors. To use it, install `pyserial`, upload the sketch, close Arduino Serial Monitor, then set `ARDUINO_PORT` (for example `COM3`) and `SERIAL_ENABLED=true` before starting the server. The dashboard labels that feed **Arduino synthetic**. Add real sensors and update firmware/parser before interpreting those values as measurements.

## Raft and Kafka boundaries

This is an educational, fixed-membership prototype. Browser peers implement leader election, voting, append replication, majority commit, and local persistence. The laptop process is still the WebSocket relay and task executor/API host. If that process or its network disappears, phones cannot exchange Raft messages through this relay, so Raft cannot make progress. Browser tabs must remain alive; local storage is not a durable disk log against device/browser data loss. The phone voter identity and membership are not dynamically reconfigured.

Kafka runs as one local KRaft broker in Docker Compose. It demonstrates topics and event flow but provides no broker redundancy. If Kafka is offline, Kafka buffering is in process memory and can be lost if the laptop process stops. Raft decision history and task/sensor history are also recorded locally in SQLite.

The local prototype uses ordinary HTTP and WebSockets without authentication. Use only on a trusted local network; a production service needs authenticated identities, encrypted transport, secure membership changes, replicated durable state, and a highly available relay/execution service.

## Useful commands

```powershell
python scripts/generate_test_data.py --url http://127.0.0.1:8000 --count 20
python scripts/test_connection.py http://LAPTOP-IP:8000
python -m pytest -q
node --test tests/raft_peer.test.cjs
```

Automated checks do not prove behavior on physical Android devices, Kafka, or Arduino hardware. The phone task execution and sensor stream should be demonstrated on the actual network before making hardware claims.
