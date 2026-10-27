# IDF Form B Project Report

## Project title

**RAECF: Resource-Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices**

**Project type:** Academic prototype / working software demonstrator  
**Primary implementation:** Python, FastAPI, browser JavaScript, Raft-style coordination, Kafka event streaming, SQLite  
**Demonstration devices:** Laptop coordinator, up to two Android phone browser workers, optional Arduino Uno over USB serial

> **Status note for the form:** This report describes the code currently in `D:\proj`. The current system is an implemented prototype with browser workers and simulated demo inputs. It is not yet a verified real-sensor deployment. The optional Arduino sketch currently generates synthetic measurements; no physical sensor measurements or connected Uno should be claimed unless they have been added and demonstrated.

## 1. Abstract

RAECF is a local-network edge-computing prototype that demonstrates how a coordinator can distribute small data-processing tasks among heterogeneous devices according to their reported resources. A laptop hosts the FastAPI service, maintains connected worker and task state, accepts sensor-style readings, and serves a live dashboard. Android phones connect through a browser worker page, report CPU, network round-trip time, task capability, and a clearly marked demo RAM profile, and execute a limited set of predefined tasks. A browser-based Raft peer implementation coordinates a fixed three-voter cluster consisting of the laptop and two phone slots. It uses majority voting to commit task commands and resource-policy changes. Eligible candidates are ranked by a resource-aware score to prioritize leadership, while a two-of-three quorum is still required. Kafka provides a topic-based stream for telemetry, decisions, task lifecycle, Raft audit, and general events; SQLite stores local history. A deterministic policy automatically proposes anomaly analysis when a threshold is crossed and periodic statistics every tenth reading. The dashboard visualizes connectivity, resources, scores, Raft roles, committed decisions, Kafka activity, telemetry, and task history.

The prototype is intended to make edge scheduling and coordination visible for an academic demonstration. It does not use a machine-learning model, and Raft and Kafka serve different purposes: Raft commits cluster decisions, while Kafka records and distributes event streams.

## 2. Problem statement

In a small edge network, devices differ in processing capacity, memory, battery state, workload, and network latency. Sending every task to one fixed device can overload it, waste nearby compute capacity, or send work to a phone that cannot satisfy the task’s minimum requirements. A reviewer also needs to see why a device was selected and how data and decisions move through the network.

RAECF addresses this by collecting worker reports, filtering devices against minimum resource thresholds, ranking eligible workers for resource-aware task dispatch, and presenting the selection and cluster behavior through a local dashboard. Raft majority commit is used so automatic work is started only after the cluster commits the command.

## 3. Aim and objectives

**Aim:** Build and demonstrate a local resource-aware edge framework that coordinates phone workers, schedules safe data tasks, and makes its decisions observable.

**Objectives:**

1. Host a local API, web dashboard, and communication relay on a laptop.
2. Register phone browsers as edge workers and report changing device/network resources.
3. Support statistics, data filtering, and threshold-anomaly tasks on phone browsers, with a laptop fallback.
4. Exclude workers that fail the committed CPU, RAM, battery, capability, or online checks.
5. Use a higher-is-better resource score to rank eligible task workers and eligible Raft candidates.
6. Commit automatic actions and resource constraints using a fixed three-voter Raft-style protocol and a majority of two.
7. Stream telemetry, decisions, task events, and Raft events through Kafka topics when the broker is available.
8. Persist local readings, tasks, voter assignments, and committed decisions in SQLite.
9. Show the system’s state and explain task/leader decisions in a laptop dashboard.

## 4. Intended deployment and current prototype

| Component | Intended role | What the current checkout does |
|---|---|---|
| Laptop | Coordinator, API, dashboard, data ingestion, local fallback | Implemented in Python/FastAPI; must remain running for browser traffic and Raft message relay. |
| Phone A and Phone B | Edge workers and Raft voters | Browser `/edge` pages register, report resources, vote, and execute supported tasks while foregrounded. Fixed voter slots are `phone-a` and `phone-b`; the display names entered on the phone are shown in the dashboard. |
| Arduino Uno | Sensor source over USB serial | Optional parser and sketch exist. The sketch emits synthetic JSON values, not physical sensor readings. Serial mode is disabled by default. |
| Wi-Fi/hotspot | Local laptop-to-phone connectivity | Phones must reach the laptop at TCP port 8000. A successful ping alone does not prove HTTP or WebSocket connectivity. |
| Kafka | Event streaming | Docker Compose defines one local Kafka KRaft broker. It is a demo broker with no redundancy. Kafka is optional for the web application. |
| SQLite | Local history | Stores sensor readings, tasks, generic events, voter slot assignments, and committed Raft entries. |

The original design notes describe actual phone hardware and an Arduino sensor source as the target. In the checked-in implementation, phone RAM is an adjustable **simulated scheduler input** because browser APIs do not expose actual free RAM. Battery can be read from a supported browser API or set as a simulated demo percentage. CPU logical-core count and HTTP round-trip time are collected by the phone browser when available.

## 5. System architecture

```text
           Phone A browser (/edge)            Phone B browser (/edge)
           worker + Raft voter                worker + Raft voter
                    \                            /
                     \ HTTP + WebSockets        /
                      v                        v
                 Laptop coordinator (FastAPI, port 8000)
                 - worker registry and task manager
                 - Raft WebSocket relay
                 - deterministic resource scheduler
                 - dashboard/API and optional serial reader
                    |              |                 |
                    |              |                 +--> SQLite local history
                    |              +--------------------> Kafka topics (optional)
                    +--> Arduino USB serial (optional; current sketch is synthetic)
```

The dashboard is an observer unless opened at `localhost`/`127.0.0.1`, where its browser participates as the laptop Raft voter. Phone users keep `/edge` open for worker and voter participation. The FastAPI process is the transport relay for Raft messages; protocol state such as term, vote, log, and commit index is maintained in each browser peer’s local storage.

## 6. What happens from startup to task result

1. **Start services.** The laptop runs the FastAPI application on `0.0.0.0:8000`. Kafka may be started separately using Docker Compose. The web app can run when Kafka is unavailable.
2. **Open the dashboard.** The laptop opens `http://127.0.0.1:8000/`. Its dashboard browser joins the fixed cluster as the `laptop` voter.
3. **Register phones.** Each phone opens `http://<laptop-wifi-ip>:8000/edge` and establishes two WebSockets: one for worker registration/tasks and one for Raft. The browser stores its node ID, display name, demo profile, and Raft state locally.
4. **Report resources.** A phone reports CPU logical cores, advertised RAM, battery/charging if available or simulated, an HTTP round-trip estimate, active/assigned tasks, and accepted task capabilities. Heartbeats and resource reports are sent periodically.
5. **Elect a leader.** Online, eligible, sufficiently up-to-date voters are ordered by resource score. The highest ranked candidate gets election priority, but it must still obtain votes from at least two of the three fixed voters. A phone below committed minima remains a voting witness: it may participate in voting but is ineligible to lead or execute tasks.
6. **Receive data.** Readings can come from the dashboard’s demo-data generator, the simulated-reading API, or configured serial input. The server validates and normalizes them, assigns server timestamps and anomaly flags, records them in SQLite, emits telemetry to Kafka if available, updates the dashboard, and forwards readings to the current leader browser.
7. **Choose automatic work.** If Auto run is enabled, the elected leader proposes an anomaly task immediately for flagged data; otherwise it proposes statistics when the reading sequence is divisible by ten. The command includes recent samples and committed minimum requirements.
8. **Replicate and commit.** The leader replicates the command through the relay. Once the entry is accepted by a majority, browser peers advance their commit state and send commit acknowledgements. The laptop records the commit and starts the task.
9. **Schedule and execute.** The scheduler filters online phones by capabilities and thresholds. Resource-aware mode chooses the highest-scoring eligible worker; round-robin mode cycles through eligible workers. If none qualifies, task management runs the task on the laptop and marks it as fallback.
10. **Show and persist results.** Phone workers acknowledge, compute the predefined operation, and return a result. The laptop records completion, timing, retries/fallback, and task history in SQLite; the dashboard updates live and Kafka receives corresponding events if online.

## 7. Resource-aware score and eligibility

The scheduler uses a higher-is-better score for choosing a worker. For a node with CPU cores `C`, active-task count `A`, assigned-task count `Q`, round-trip time `R` milliseconds, battery percentage `B`, and advertised RAM `M` megabytes, the implementation computes:

```text
latency_factor = 1 / (1 + R / 100)       (0 if RTT is unknown)
battery_factor = 1 if battery is unknown or charging, else 0.5 + B / 200
memory_factor  = clamp(M / 1024, 0.25, 8) (1 if RAM is unknown)
score = [C / (1 + max(A, Q) + Q)] * latency_factor * battery_factor * memory_factor
```

The scheduler first checks eligibility. A node must be online, report CPU cores, accept the task type, have a nonzero reported battery if battery is reported, and meet the committed minimum RAM/CPU/battery limits. If a positive battery minimum is set, unknown battery is not considered sufficient. The phone-side Raft eligibility check applies committed leader minima and rejects a phone reporting 0% battery. The laptop coordinator remains eligible as a candidate fallback.

This is a deterministic heuristic, not a trained model. Its weights/scales are visible in `server/scheduler.py` and mirrored in `edge/raft.js`. Scores are currently based partly on demo RAM and browser-reported metrics, so they should be described as prototype scheduling scores rather than a complete measurement of real device capability.

**Important distinction:** Raft leader priority and task-worker selection use the same general resource concept, but they are not the same decision. The leader is an eligible voter that wins a majority; a task worker is an eligible online phone chosen for a particular committed task. The coordinator can run as fallback. The candidate with the highest score does not become leader unless the Raft voting rules reach quorum.

## 8. Raft coordination and Kafka event flow

### Raft role

The Raft implementation in `edge/raft.js` provides term tracking, candidate/follower/leader roles, vote requests and responses, AppendEntries replication, log freshness checks, heartbeat/election timers, majority-based commit, and local browser persistence. The fixed membership is `laptop`, `phone-a`, and `phone-b`; quorum is `floor(3/2)+1 = 2`. Resource reports and the current requirement thresholds influence candidate eligibility and candidate ordering. Resource-ineligible phones remain voters but do not lead or execute worker tasks.

The laptop’s `server/raft_relay.py` forwards protocol messages between connected voter browsers and aggregates acknowledgements. It does not itself cast votes. The committed command is executed by the laptop service only after a majority acknowledgement. Thus Raft is used for decision/command coordination, not for streaming every Kafka event.

### Kafka role

The laptop process is the Kafka producer and consumer. Phone pages do not connect directly to Kafka. The configured topics are:

| Topic | Typical content |
|---|---|
| `raecf.telemetry` | Sensor readings and worker resource reports |
| `raecf.decisions` | Committed policy changes and task decisions |
| `raecf.tasks` | Task assigned, completed, and fallback lifecycle events |
| `raecf.raft` | Peer joins/leaves, vote/replication audit, commit acknowledgements |
| `raecf.events` | General events supported by the event publisher |

If Kafka is offline, `server/kafka_bus.py` queues up to 1,000 serialized events in process memory and retries the broker connection. That queue is bounded and is lost if the server process stops. Docker Compose starts a single local KRaft broker; this demonstrates topic flow and does not provide high availability.

## 9. Automatic policy and task algorithms

### Automatic trigger

The `AutoOrchestrator` in `edge/raft.js` keeps a rolling window of up to 100 readings. When enabled and the peer is the leader with quorum:

- any flagged anomaly reading proposes an `anomaly` task over recent samples;
- otherwise, a sequence divisible by 10 proposes a `statistics` task;
- only one proposal is made per sequence number by that orchestrator instance;
- the resulting task starts only after majority commit.

The thresholds are fixed in the current ingestion/task code: temperature above 80 °C, vibration above 2 g, or current above 10 A. These are demo thresholds and should be calibrated against real sensors and the application domain before operational use.

### Supported operations

- **Statistics:** count samples and calculate mean, minimum, and maximum for available numeric temperature, vibration, and current values.
- **Filter:** return samples where all three measurements are present, finite numeric values.
- **Anomaly:** find samples above the fixed temperature, vibration, or current thresholds and list the triggering fields.

The operation set is intentionally fixed and does not execute arbitrary code received from a phone or network client.

## 10. Code and file guide

| File | Responsibility |
|---|---|
| `run_server.py` | Application entry point; starts Uvicorn using configuration. |
| `config.py` | Environment-backed host, port, timeout, database, scheduler, serial, Kafka, and Raft timer settings. |
| `server/app.py` | FastAPI lifecycle, page/static serving, HTTP APIs, WebSockets, reading ingestion, node registration, event broadcast, and orchestration of modules. |
| `server/models.py` | Pydantic validation schemas for worker messages, resource reports, task requests, policy requests, and simulated readings. |
| `server/registry.py` | In-memory record of connected workers, last-seen status, resource reports, completed/assigned task counts, and public score. |
| `server/scheduler.py` | Resource score, eligibility filtering, resource-aware selection, and round-robin selection. |
| `server/task_manager.py` | Task dispatch, acknowledgements, completion, retry/timeout handling, task result storage, and laptop fallback; also implements the three fixed task operations. |
| `server/data_ingestion.py` | Validates and normalizes readings, applies fixed anomaly thresholds, and adds server timestamps/source. |
| `server/raft_relay.py` | WebSocket transport relay for the three browser voters, stable voter-slot assignment, state broadcast, sensor forwarding to leader, and majority commit acknowledgements. |
| `server/kafka_bus.py` | Kafka topic publishing/consumption, reconnect loop, event envelope, online/offline state, and bounded in-memory pending queue. |
| `server/database.py` | SQLite schema and persistence for readings, events, tasks, Raft assignments, and Raft commits. |
| `server/serial_reader.py` | Optional newline-delimited JSON serial reader with reconnect and parse-error handling. |
| `dashboard/index.html` | Laptop dashboard layout: network topology, readings, resource/constraint controls, activity, Raft, Kafka, and persisted task history. The manual task submission panel was removed. |
| `dashboard/dashboard.js` | Dashboard rendering, WebSocket updates, score display, demo reading generation, committed constraint/Auto run requests, and live Raft/Kafka visualization. |
| `dashboard/dashboard.css` | Dashboard visual styling and responsive layout. |
| `edge/index.html` | Phone worker view and controls for display name, demo RAM, battery demo, accepted operations, task queue, Raft status, and results. |
| `edge/edge.js` | Phone registration/heartbeats/resource reports, profile persistence, task computation, task replies, and automatic-policy handling. |
| `edge/raft.js` | Browser Raft peer and automatic-reading policy implementation. |
| `edge/edge.css` | Phone worker layout and styling. |
| `arduino/raecf_sensor.ino` | Optional Arduino sketch; produces synthetic readings over USB serial and can force an anomaly with serial input `a`. It does not read physical sensors. |
| `docker-compose.yml` | Single-broker Kafka KRaft demonstration service. |
| `.env.example` | Example configuration variable names/defaults. `config.py` reads environment variables directly; the example file is not automatically loaded as dotenv. |
| `scripts/generate_test_data.py` | CLI helper to request generated sample data from the running server. |
| `scripts/test_connection.py` | CLI helper for checking HTTP/WebSocket connection reachability. |
| `scripts/list_serial_ports.py` | Helper to list serial ports when preparing optional Arduino connection. |
| `tests/` | Existing automated tests for API, ingestion, protocol, registry, scheduler, and task manager. Their existence is not proof of physical phone, Arduino, or broker validation. |
| `data/raecf.db` | Default local SQLite database path; runtime-generated and not source code. |

## 11. Interfaces and data formats

### Pages

- `GET /` — dashboard page.
- `GET /edge` — phone worker page.
- Static assets are served from named dashboard/edge JavaScript and CSS files.

### HTTP API

- `GET /api/health` — service/serial/Kafka status.
- `GET /api/state` — current resources, sensor samples, task history, Kafka state, and Raft cluster snapshot.
- `POST /api/readings/simulated` — validate and ingest one reading with source marked simulated.
- `POST /api/tasks` — submit a statistics/filter/anomaly task through the task manager API.
- `POST /api/scheduler` — set `resource_aware` or `round_robin` policy for new tasks.

The dashboard’s current interface has no manual task-submission card. The task API and backend task manager remain in the source for the prototype/API and automatic committed task path.

### WebSockets

- `/ws/edge` — phone worker registration, heartbeat, resource report, task acknowledgement/result/error.
- `/ws/raft` — voter/observer join, relayed Raft RPC, voter state, and commit acknowledgement.
- `/ws/dashboard` — live dashboard state and updates.
- `/ws/connectivity` — simple ping/pong diagnostic endpoint.

### Example reading

```json
{
  "sequence": 12,
  "timestamp": "2026-10-26T12:00:00Z",
  "temperature_c": 29.4,
  "vibration_g": 0.48,
  "current_a": 1.75,
  "source": "simulated"
}
```

The server validates sequence and finite numeric values, stamps a server timestamp, records source, and sets an anomaly description when a configured fixed threshold is exceeded.

## 12. Dashboard and reviewer demonstration

The laptop dashboard visually presents:

- number of online/offline workers and their connection status;
- Arduino input status and sensor telemetry chart;
- each worker’s display name, RAM, battery, CPU, RTT, task queue, accepted operations, eligibility, and score;
- editable minimum RAM, CPU, and battery cluster limits, committed through Raft;
- automatic policy on/off state;
- Raft leader, term, quorum, peer states, and committed decision history;
- Kafka status, topics, consumed record counts, offset, and locally buffered count;
- event log and persisted task history.

The phone page allows a reviewer to set a simulated RAM profile, optionally simulate battery percentage (including 0%), and choose accepted task types. Applying the profile reports the changed values while connected. A phone with 0 battery or a profile below committed minimums should become ineligible to lead or execute work; if it remains connected it can still vote as a witness. A different eligible voter may then lead after a successful new election and majority.

## 13. Setup and operation

From PowerShell in the project directory:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Optional Kafka demo broker (Docker Desktop must be running):

```powershell
docker compose up -d
```

Start the coordinator:

```powershell
python run_server.py
```

Open `http://127.0.0.1:8000` on the laptop. Find the laptop Wi-Fi IPv4 address with `ipconfig`. Connect both phones to the same Wi-Fi/hotspot and open `http://<LAPTOP-IP>:8000/edge` on each; leave those pages in the foreground. Keep the dashboard open on the laptop. The laptop and phones must be able to reach TCP 8000 and establish WebSockets. Configure Windows Firewall for the chosen network if needed. A successful ICMP ping does not prove the HTTP service or WebSocket path works.

If using the optional Uno sketch, upload `arduino/raecf_sensor.ino`, close the Arduino Serial Monitor, install `pyserial`, and set `SERIAL_ENABLED=true` and `ARDUINO_PORT=COMx` in the server process environment. Serial mode defaults off. The output remains labeled synthetic until the sketch and hardware are changed to read actual sensors.

## 14. Evaluation plan and measurable outputs

The project can be evaluated by demonstrating and recording:

1. **Connectivity:** phone worker registration and heartbeat staying online; measure connection failures separately from ping.
2. **Resource reaction:** change phone demo RAM/battery/capabilities; confirm updated reports and eligibility/exclusion reason on the dashboard.
3. **Score ranking:** compare displayed scores for eligible workers and confirm resource-aware dispatch selects the highest-scoring eligible worker for new tasks.
4. **Leader eligibility/election:** lower a phone below committed minimum or set battery to 0%; verify it is not eligible to lead, remains a witness if connected, and observe a replacement election if another candidate is eligible and quorum is available.
5. **Majority safety:** verify a committed command requires acknowledgements from two of the three voters; with fewer than two online, automatic proposals should not commit/start.
6. **Automatic analysis:** generate readings, observe immediate anomaly proposals for threshold violations and periodic statistics proposals on every tenth sample; follow each command through commit and execution/fallback.
7. **Task output:** compare statistics/filter/anomaly results, duration, retry count, executor, and laptop fallback in the dashboard/history.
8. **Kafka:** start and stop the demo broker; compare online/offline status, topic records, and queued event count.
9. **Persistence:** restart the server and inspect the local SQLite task/sensor/commit history; browser-local Raft state depends on retaining browser storage.
10. **Optional Arduino:** only after a physical Uno connection, record COM port, serial status, and labeled serial readings; distinguish synthetic sketch output from physical sensor readings.

Useful project commands already present:

```powershell
python scripts/generate_test_data.py --url http://127.0.0.1:8000 --count 20
python scripts/test_connection.py http://LAPTOP-IP:8000
python -m pytest -q
node --test tests/raft_peer.test.cjs
```

The checked-in `tests/` directory contains Python tests. The README also shows a Node Raft test command, but the current file listing should be checked for `tests/raft_peer.test.cjs` before presenting that specific command as runnable. Automated tests do not prove behavior on actual Android devices, a physical Arduino, or a live Kafka broker.

### Observed-result table for IDF Form B

The table below uses only evidence visible in the screenshots and messages already supplied in this project conversation. It is not a fresh execution of all nine scenarios. Rows marked **Not yet tested** need to be run and recorded before submission. Results for rows 1–4 are mixed or include earlier behavior that was subsequently changed; repeat those scenarios against the final running version before reporting them as passed.

| S.No | Scenario | Expected behaviour | Observed result from evidence currently available |
|---:|---|---|---|
| 1 | Phones register and send heartbeats over local Wi-Fi | Both workers appear online with resource reports on the dashboard | One supplied cluster screenshot showed **3/3 voters online**, and phone resource cards appeared in supplied dashboard images. Another capture showed no worker nodes online, so stable heartbeat behaviour is **not confirmed**; repeat with both `/edge` pages open. |
| 2 | Change a phone’s demo RAM, battery, or accepted tasks | Report updates; eligibility and score change; reason shown | Supplied screenshots/messages show demo resource values changing, including RAM and battery, and worker score/eligibility cards. Repeat on the final version to capture the full post-change effect. |
| 3 | Resource-aware dispatch | New task goes to the highest-scoring eligible worker | A supplied scheduler message reported **Phone aod4 selected, score 49.231**. Keep a screenshot of the corresponding task result to confirm execution on that worker. |
| 4 | Set a phone to 0% battery or below committed minima | It cannot lead or run tasks, still votes as witness; another eligible voter can become leader | The user reported that a phone still appeared as leader after setting battery to 0%. This is a recorded failure from that run, not a pass. Repeat after the current eligibility changes and capture the witness state and new election. |
| 5 | Fewer than two voters online | Automatic proposals do not commit or start | **Not yet tested / no supplied evidence.** Disconnect voters until fewer than two are online and record that the entry does not commit or start. |
| 6 | Feed readings from the demo generator | Anomaly proposal on threshold crossing; statistics every tenth reading; commit, then execute | A supplied dashboard screenshot showed 12 sensor samples and committed periodic/anomaly decisions, with one completed task. Capture the final-version event and task history together to document the complete sequence. |
| 7 | No phone eligible | Task runs on laptop and is labelled fallback | A supplied dashboard screenshot/event log showed laptop fallback because no online node met task requirements, and task history listed laptop execution. Repeat once on the final version and retain the screenshot. |
| 8 | Stop and start the Kafka broker | Status changes offline/online; events queue then publish | **Not yet tested / no supplied evidence.** Stop and restart the broker while the server remains running, then record status and queue/consumption changes. |
| 9 | Restart the server | SQLite task, reading, and commit history is retained | **Not yet tested / no supplied evidence.** Restart the server without deleting `data/raecf.db` and verify the retained history. |

For the printed Form B, replace “Not yet tested” with the result from an actual run and attach the corresponding screenshots/logs. Do not submit expected behaviour as an observed result.

## 15. Current limitations and risks

- **Single coordinator dependency:** the laptop hosts the API, WebSocket relay, scheduler, and fallback. If it or its network path fails, phone peers cannot exchange Raft messages through this relay; the system is not a fully decentralized production cluster.
- **Fixed membership:** exactly three voter IDs are configured. Phone slots are assigned/persisted by the server; this is not dynamic Raft membership reconfiguration.
- **Browser lifecycle:** Android may suspend background tabs, close sockets, or limit CPU. Keep `/edge` in the foreground during the demo.
- **Resource measurement:** browser RAM is simulated, browser CPU is logical-core count rather than a benchmark, and battery API support varies by browser. RTT is a simple HTTP round trip, not a full network-quality model.
- **Leader scoring is custom policy:** Raft normally elects through protocol rules, while this prototype adds score-based candidate preference. It is an educational mechanism, not a formally validated production Raft extension. All peers need timely and consistent reports for stable ranking.
- **Kafka resilience:** one local broker and an in-memory bounded buffer do not provide durable or highly available event streaming.
- **SQLite scope:** local laptop persistence only; no replication or backup policy is implemented.
- **Security:** HTTP/WebSockets have no authentication or encryption. Use only on a trusted isolated LAN. It is not safe for public internet exposure.
- **Sensor fidelity:** default demo data and the optional current Arduino sketch are synthetic; thresholds are example values.
- **No learned AI:** automatic decisions are fixed deterministic rules and a formula. There is no adaptive machine-learning model or autonomous reasoning engine.
- **Physical validation:** actual phone/hotspot/firewall, USB serial, and broker behavior require a live demonstration on the target hardware.

## 16. Future work

1. Add physical sensors and update Arduino firmware and server parsing with calibrated units, sensor identity, and fault handling.
2. Replace simulated memory with an explicitly designed, trustworthy resource measurement source where the platform permits; otherwise label the profile as operator-provided.
3. Add authenticated device identities, TLS, secure enrollment, and network access controls.
4. Design safe dynamic membership and recovery instead of fixed phone voter slots.
5. Run protocol fault-injection and multi-client tests for partitions, tab suspension, delayed reports, duplicate commits, and leader-score changes.
6. Add a replicated backend or durable coordinator failover if true service availability is a requirement.
7. Use a multi-broker Kafka deployment for production-like redundancy and durable retention.
8. Evaluate score weights against measured execution time, energy use, task success, queue pressure, and network conditions.
9. Add task-specific resource estimates, cancellation, privacy boundaries, and configurable safe thresholds.
10. Preserve reproducible demo scenarios and exportable results for academic evaluation.

## 17. IDF Form B summary fields (copy-ready)

- **Project title:** RAECF: Resource-Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices.
- **Problem:** Edge devices have different and changing resources, while fixed task placement gives poor utilization and does not explain selection decisions.
- **Proposed solution:** A local coordinator collects resource reports, filters and ranks workers, coordinates committed decisions with a fixed Raft voter cluster, streams events through Kafka, and visualizes system state in a dashboard.
- **Innovation:** Combines browser-based phone workers, score-driven resource scheduling, majority-committed autonomous task triggers, Kafka event visibility, and a reviewer-adjustable resource demonstration in one local prototype.
- **Target users:** Students, researchers, and demonstrators evaluating resource-aware edge task placement on a laptop and nearby mobile devices.
- **Technology:** Python 3.11+, FastAPI, Uvicorn, WebSockets, JavaScript, browser local storage, Kafka (aiokafka and Docker Compose), SQLite, optional pySerial/Arduino Uno.
- **Expected output:** Live worker/resource dashboard, Raft leader and committed decision view, Kafka topic monitor, sensor/anomaly display, and task result/history.
- **Current maturity:** Working local prototype; phone RAM and some readings are simulated; optional Arduino code emits synthetic sensor-like data; no production security or high availability.
- **Societal/industry relevance:** Demonstrates how nearby heterogeneous devices can share computation for monitoring and edge analytics, with potential adaptation to local industrial monitoring after real sensors, security, and reliability work.
- **Commercialization path:** Pilot with a secured coordinator and calibrated sensors in a controlled local network; validate performance and reliability before deployment beyond a demonstration.

## 18. Conclusion

RAECF demonstrates the core flow of a resource-aware edge system: collect readings and device reports, determine eligibility, rank workers, commit automated decisions through a majority-based voter group, execute safe data tasks on a phone or laptop fallback, stream events, and visualize the result. The codebase is suitable as an academic prototype and a basis for further engineering. Form B claims should describe the current demo honestly: browser-based workers, a custom deterministic score and policy, one Kafka broker, local SQLite, and simulated resource/sensor inputs unless physical hardware measurements are separately connected and demonstrated.
