# RAECF Project Report

## Resource-Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices

**Project report**

| Field | Details |
|---|---|
| Student name | [Enter name] |
| Register / roll number | [Enter number] |
| Department | [Enter department] |
| Institution | [Enter institution] |
| Project guide | [Enter guide name] |
| Academic year | [Enter academic year] |
| Project status | Local prototype; physical-device validation is pending |

> **Accuracy note:** This report describes the implementation currently present in the repository. It does not claim that the optional Arduino is connected, that physical sensors are installed, or that the system has been load-tested on real phones. Phone RAM is an operator-adjustable demo value. The Arduino sketch currently generates synthetic sensor-like readings.

## Abstract

The Resource-Aware Edge Communication Framework (RAECF) is a local-network prototype for coordinating small data-processing tasks among a laptop and mobile browser workers. The laptop hosts a Python FastAPI service, API endpoints, a live dashboard, a WebSocket transport relay, a task manager, and optional serial/Kafka integrations. Up to two Android phone browsers register as workers and as members of a fixed three-voter coordination cluster. They periodically report resource and availability information, receive predefined tasks, execute those tasks in the browser, and return results.

RAECF filters potential workers against task capabilities and minimum CPU, RAM, and battery thresholds. In resource-aware mode, it ranks eligible workers using CPU cores, advertised memory, battery/charging state, round-trip time, and task queue state. A second scheduling mode uses round-robin selection. A browser-side Raft implementation tracks terms, elections, replicated entries, and commit index. The fixed membership consists of the laptop, phone A, and phone B; a two-of-three majority is required to commit a command. Eligible voters are ranked by resource score for election priority, while a voter below the configured resource minima can remain online as a witness that votes without leading or executing tasks.

When automatic operation is enabled, the elected leader proposes an anomaly scan when a reading crosses a configured threshold, or a statistics task for every tenth sample without an anomaly. The command is run only after a majority commit. Task output, resource reports, sensor readings, cluster changes, and Kafka status are displayed by the dashboard. Kafka provides topic-based event streaming and SQLite provides local history. These technologies have separate roles: Raft coordinates committed decisions; Kafka carries event records.

The current prototype demonstrates a complete software flow, but its resource model and sensor source have important boundaries. Mobile browser RAM is not exposed as actual free memory and is therefore simulated. Battery availability depends on browser support. The optional Uno sketch emits synthetic JSON values. Kafka is configured as a single local demo broker. The laptop remains a central service dependency, and the system does not yet provide authentication, encryption, dynamically reconfigured Raft membership, or replicated server state.

## Table of contents

1. Introduction
2. Problem definition and objectives
3. Scope and requirements
4. Background and design concepts
5. System architecture
6. Algorithms and decision rules
7. Implementation details
8. Data and communication interfaces
9. Installation and operation
10. Demonstration and evaluation plan
11. Results and current status
12. Limitations and risk analysis
13. Future work
14. Conclusion
15. Source-code reference
16. Glossary

## 1. Introduction

### 1.1 Context

Edge computing places computation close to where data is produced. A nearby phone, embedded board, or laptop may process data locally instead of sending all work to a distant cloud. A practical edge network contains heterogeneous nodes: devices differ in CPU capacity, memory, battery condition, connectivity, and current workload. A coordinator therefore needs current information about nodes before assigning work, and the system needs a visible way to explain its decisions.

RAECF explores these ideas using hardware commonly available for a demonstration: a laptop, two Android phones, a local Wi-Fi network, and an optional Arduino Uno. Phones run an edge client in the browser. The laptop hosts the coordinator and dashboard. An optional USB serial path can feed readings from an Uno to the laptop.

### 1.2 Project overview

The system accepts sensor-style readings, maintains a live view of available workers, and processes a small predefined task set: statistics, filtering, and threshold anomaly detection. Workers report capabilities and resource inputs. The coordinator filters and ranks workers, dispatches new work, tracks acknowledgements/results, retries failed work, and falls back to local laptop execution when no phone is suitable.

Coordination decisions are replicated among browser-based voters using a fixed-membership Raft-style implementation. Event records are optionally published to Kafka topics, while local data is retained in SQLite. The dashboard makes these processes inspectable for a reviewer.

### 1.3 Intended users and application

The current intended users are students, researchers, and project reviewers studying edge computing, resource-aware task placement, distributed coordination, and local telemetry processing. The prototype can be adapted to local monitoring demonstrations, but real operational use requires physical sensor integration, security, measurement validation, and reliability work.

## 2. Problem definition and objectives

### 2.1 Problem definition

If tasks are assigned to a fixed device without considering current resources, the chosen worker may lack the required memory, battery, capability, or connectivity. A static assignment also hides why a particular node was selected. In a multi-device demonstration, it is useful to show resource reports, eligibility, leader selection, task placement, and data flow together.

### 2.2 Aim

To develop a local, inspectable prototype that uses node resource reports to choose suitable edge workers and coordinates automatic task decisions through a majority-based voter group.

### 2.3 Objectives

1. Provide a laptop-hosted service and a responsive dashboard.
2. Register phone browsers as workers with stable local browser identities.
3. Collect CPU core count, task capabilities, task activity, HTTP RTT, and available or demo resource values.
4. Apply minimum RAM, CPU, and battery requirements before selecting workers or phone leaders.
5. Rank eligible workers by a deterministic resource-aware score and offer round-robin scheduling for comparison.
6. Implement leader election, log replication, and majority commit for a fixed set of three voters.
7. Automatically propose anomaly analysis and periodic statistics tasks when enabled.
8. Execute a limited safe task set on a browser worker and use the laptop as a fallback.
9. Expose readings, resource state, tasks, Kafka activity, and Raft decisions visually.
10. Keep local history for task, reading, event, voter-assignment, and commit records.

### 2.4 Success criteria

The prototype is considered demonstrable when the laptop dashboard loads, phone workers connect and report state, resource changes affect eligibility and score, an eligible voter can obtain a majority, automatic proposals can be committed, a supported task returns a result or labeled fallback, and these transitions are visible in the dashboard. Physical network and device behavior still must be demonstrated on the target laptop/phones; source code alone does not establish successful live operation.

## 3. Scope and requirements

### 3.1 In scope

- Local HTTP and WebSocket operation on the laptop.
- A dashboard and phone worker page served by the same application.
- Two phone voter slots and one laptop voter, with fixed three-member configuration.
- Worker resource reporting and operator-set demo RAM/battery values.
- Minimum CPU, RAM, battery, and task-capability checks.
- Resource-aware and round-robin worker selection.
- Fixed statistics, filtering, and anomaly-detection tasks.
- Automatic task proposals driven by sensor sequences and anomaly flags.
- Raft-style election, log replication, majority commit, and voter-state display.
- Optional Kafka event stream and SQLite persistence.
- Optional newline-delimited JSON from a serial port.

### 3.2 Out of scope in the current version

- Actual free-RAM measurement from Android browser APIs.
- A production-grade cluster with independent server failover.
- Dynamic membership changes for the Raft cluster.
- A multi-broker/high-availability Kafka cluster.
- Public-internet access, user authentication, authorization, or encrypted transport.
- Machine-learning-based scheduling or anomaly detection.
- Verified physical-sensor acquisition from the current Arduino sketch.
- Arbitrary user code execution on phones.

### 3.3 Functional requirements

| ID | Requirement | Implementation location |
|---|---|---|
| FR-01 | Serve dashboard and edge-client pages | `server/app.py`, `dashboard/`, `edge/` |
| FR-02 | Register worker and maintain liveness | `/ws/edge`, `server/registry.py`, `edge/edge.js` |
| FR-03 | Accept periodic resource reports | `server/models.py`, `/ws/edge`, `edge/edge.js` |
| FR-04 | Filter worker candidates by requirements and capability | `server/scheduler.py` |
| FR-05 | Rank eligible workers using resource score | `server/scheduler.py`, `dashboard/dashboard.js` |
| FR-06 | Process supported tasks, track failure and fallback | `server/task_manager.py`, `edge/edge.js` |
| FR-07 | Elect and maintain a leader in the fixed voter group | `edge/raft.js`, `server/raft_relay.py` |
| FR-08 | Commit task and policy commands using a majority | `edge/raft.js`, `server/raft_relay.py`, `server/app.py` |
| FR-09 | Automatically propose analysis from reading events | `edge/raft.js` (`AutoOrchestrator`) |
| FR-10 | Publish and display event stream when Kafka is available | `server/kafka_bus.py`, dashboard Kafka panel |
| FR-11 | Persist local sensor, event, task, assignment, and commit records | `server/database.py` |
| FR-12 | Optionally read newline-delimited serial JSON | `server/serial_reader.py`, `arduino/raecf_sensor.ino` |

### 3.4 Non-functional requirements

- **Local operation:** the basic application should work on a trusted local network without public cloud access.
- **Observability:** selection, eligibility, node, task, and coordination state should be visible.
- **Bounded work:** accepted payloads and in-memory histories/queues use limits in the implementation.
- **Input validation:** network messages and readings use Pydantic or explicit data checks.
- **Graceful Kafka absence:** the web coordinator can continue if Kafka is unavailable.
- **Safety:** only a predefined task set is accepted; arbitrary code is not run from a task message.
- **Security limitation:** no production security boundary is provided in the current version.

## 4. Background and design concepts

### 4.1 Edge computing

RAECF models phones as nearby workers. A phone receives a sample batch and runs a bounded operation in its browser, returning a structured result. This makes the placement decision observable and avoids sending arbitrary executable code to a worker.

### 4.2 Resource-aware scheduling

Scheduling proceeds in two stages. First, the system determines which workers are eligible for the task, using connectivity, capabilities, resource reports, and minimum thresholds. Second, it chooses one eligible node using either a score or round-robin policy. A score is meaningful only after eligibility checks; a high score does not override a configured minimum.

### 4.3 Raft-style consensus

The browser peers maintain terms, votes, a log, and commit indexes. A candidate requests votes, and a leader replicates log entries to followers. A command is considered committed when replicated to a majority. With the fixed membership of three, a majority is two. Resource ranking is an additional prototype policy for determining which eligible candidate should have priority; it does not remove the majority requirement.

The laptop service relays WebSocket messages, stores accepted commit records, and executes committed commands. It is a central transport and execution dependency even though voter protocol state is held in browser peers.

### 4.4 Kafka event streaming

Kafka carries records organized by topic. In this project it is used for telemetry and audit visibility, not for leader election or quorum. The laptop is the Kafka client. Phones communicate with the laptop over WebSockets and do not connect directly to Kafka.

### 4.5 Deterministic automation

Automatic operation is rule-based: fixed thresholds identify anomalies, and sequence numbers schedule periodic statistics. The project does not include a trained model or machine-learning component. Describing it as deterministic automation is accurate; describing it as AI that learns by itself would not be accurate for this version.

## 5. System architecture

### 5.1 Topology

```text
 Phone A browser (/edge) ---- WebSocket ----+
       worker + voter                       |
                                            v
 Phone B browser (/edge) ---- WebSocket --> Laptop / FastAPI coordinator
       worker + voter                  /      |          \
                                      /       |           \
 Laptop dashboard (Raft voter) ------         |            +--> SQLite
                                               +--> Kafka (optional)
                                               |
                                               +<-- USB serial (optional)
                                                       Arduino Uno
                                                       current sketch: synthetic readings
```

All devices must be able to reach the laptop on port 8000 for the local demo. The laptop opens `/` on localhost to participate as the laptop voter. A dashboard loaded from a non-local address is an observer, while `/edge` is the phone worker/voter page. The phone page should remain foregrounded because mobile browsers can suspend background tabs.

### 5.2 Component responsibilities

| Component | Main responsibilities |
|---|---|
| Phone edge client | Stable node ID and display name, worker WebSocket, heartbeats, resource reports, demo profile controls, task execution, result/error messages, Raft peer and automatic policy. |
| Laptop dashboard | Device/topology state, sensor chart, scheduler inputs, worker score/eligibility, Raft status/commits, Kafka monitor, event log, task history. |
| FastAPI coordinator | Page/API serving, node registry, message validation, task dispatch, fallback, reading normalization, state broadcasts, orchestration. |
| Raft relay | Fixed voter assignment, WebSocket RPC delivery, peer state collection, majority-ack aggregation, sensor-event forwarding to current leader. |
| Scheduler | Worker eligibility and selection for a new task. |
| Task manager | Dispatch, retries, timeout handling, completion, SQLite history, and local fallback. |
| Kafka bus | Topic producer/consumer, reconnect, event queue if broker is down, topic state for dashboard. |
| SQLite database | Local persistent event, sensor, task, Raft assignment, and commit history. |
| Optional serial reader | Reconnects to configured port, reads line-delimited JSON, validates through ingestion, and logs malformed input. |

### 5.3 Main data path

```text
Reading source
    -> validate and normalize in server/data_ingestion.py
    -> append in-memory view and save to SQLite
    -> publish raecf.telemetry if Kafka is connected
    -> broadcast to dashboard
    -> send to leader browser through Raft relay
    -> automatic policy may propose a command
    -> Raft replicates command and gathers majority
    -> laptop executes committed task command
    -> scheduler filters and ranks online phone workers
    -> worker returns result, or laptop fallback executes
    -> persist task and publish lifecycle events
    -> update dashboard and Kafka panel
```

## 6. Algorithms and decision rules

### 6.1 Resource score

For CPU cores `C`, active work `A`, assigned work `Q`, round-trip time `R` in milliseconds, battery `B` in percent, and advertised RAM `M` in MB, the resource-aware score is:

```text
latency_factor = 1 / (1 + R / 100)                 if RTT is known; otherwise 0
battery_factor = 1                                  if battery is unknown or charging
                 0.5 + B / 200                     otherwise
memory_factor  = clamp(M / 1024, 0.25, 8)           if RAM is known; otherwise 1
score = C / (1 + max(A, Q) + Q)
        * latency_factor * battery_factor * memory_factor
```

The formula is implemented in `server/scheduler.py` and mirrored in `edge/raft.js` for candidate ranking. The scheduler displays this score for each reporting node. Unknown RTT gives a zero score in this implementation; unknown RAM gets a neutral memory multiplier unless a positive RAM minimum makes the node ineligible. A charging/unknown battery gets the neutral battery multiplier. These choices make the heuristic deterministic, but they should be considered when interpreting scores.

### 6.2 Worker eligibility

For each proposed task:

1. Ignore offline or stale workers.
2. Require the worker to advertise the requested capability.
3. Require CPU core information.
4. Reject a worker reporting exactly 0% battery.
5. Reject missing RAM when minimum RAM is greater than zero.
6. Reject unknown battery when minimum battery is greater than zero.
7. Reject any known CPU, RAM, or battery value below the committed minimum.
8. From remaining workers, select by resource score or round-robin policy.
9. If none remain, execute on the laptop fallback and label the reason.

### 6.3 Candidate eligibility and priority

The laptop is always an eligible candidate. A phone candidate must report CPU cores and satisfy the committed leader minima; phone battery at 0% makes it ineligible. Other phones may remain in the voter set as witnesses. Candidate priority is determined among eligible voters whose logs are sufficiently up-to-date. Resource score ranks those candidates, but a candidate still needs two votes out of three. An eligible leader that stops being the preferred candidate steps down in the current implementation, allowing a new election.

This is a custom educational policy layered around a browser Raft implementation. It is not a claim that ordinary Raft elects leaders by device score, nor that the extension has been formally verified for all partitions and stale-report scenarios.

### 6.4 Automatic policy

When enabled, quorum is present, and the peer is leader:

```text
on each reading:
    add reading to rolling sample buffer (max 100)
    if anomaly is flagged:
        propose anomaly analysis immediately
    else if sequence % 10 == 0:
        propose statistics analysis
    otherwise:
        do not propose a task
```

The task carries a recent sample subset and the leader's committed requirements. A task starts after the command receives majority commit acknowledgement. The checks use thresholds of temperature greater than 80 °C, vibration greater than 2 g, or current greater than 10 A. They are demo defaults, not validated equipment limits.

### 6.5 Task functions

- **Statistics:** reports sample count and mean/minimum/maximum for numeric `temperature_c`, `vibration_g`, and `current_a` fields.
- **Filter:** retains rows for which all three supported measurement fields are finite numbers.
- **Anomaly:** returns each sample that exceeds one or more fixed thresholds, with a list of exceeded fields.

The browser worker and laptop fallback implement the same bounded operation set. Tasks include task ID and status; worker assignment is acknowledged, results/errors are checked against the current assignment, and failed/timed-out work can be retried before fallback.

### 6.6 Kafka offline behavior

The Kafka bus tracks status and attempts to reconnect. When unavailable, events are buffered in a bounded in-memory deque of up to 1,000 records. Queue overflow drops the oldest buffered event and increments a dropped count. The buffer is not durable and can be lost when the server exits.

## 7. Implementation details

### 7.1 Server lifecycle

`run_server.py` launches the FastAPI application through Uvicorn. The application lifespan initializes SQLite, Kafka bus and reconnect loop, task manager, Raft relay, and—only when configured—the serial reader. A periodic reaper updates worker liveness and task timeouts. Shutdown cancels background tasks and closes serial/Kafka resources.

### 7.2 Worker registry

`server/registry.py` keeps connected nodes in memory. Each node record includes ID, display name, socket, timestamps, resources, task counters, online/offline state, and an offline reason. Nodes are considered online only while their WebSocket is connected and a heartbeat has arrived within the configured timeout. The public record includes a computed resource score.

### 7.3 Scheduler and task manager

`server/scheduler.py` separates filtering from ranking. `eligible_nodes` enforces capabilities and task requirements. `Scheduler.choose` supports `resource_aware` and `round_robin`, with an optional preferred node ID. `server/task_manager.py` sends tasks to a worker WebSocket, updates assignment counters, tracks deadlines, retries on errors/timeouts, accepts results, and invokes local fallback when needed.

### 7.4 Raft relay and browser peer

`server/raft_relay.py` accepts voter joins and observer joins. For phones it maps a persistent client ID to a fixed slot (`phone-a` or `phone-b`) and can reclaim a slot when the previous socket is disconnected. It relays valid Raft packets to recipients, publishes cluster snapshots, forwards sensor events to the current leader, and aggregates acknowledgements. Once two acknowledgements exist, it writes the commit record and invokes the coordinator's committed-command handler.

`edge/raft.js` stores each browser peer's term, vote, log, commit index, and last applied index in local storage. It implements randomized election timeout, vote request/response, AppendEntries, log replication, majority commit progression, and callbacks for state/commit updates. It also exposes the automatic-reading policy. Since browser local storage is the peer persistence medium, deleting browser data loses that browser's saved state.

### 7.5 Sensor path

`server/data_ingestion.py` rejects invalid sequence numbers and non-finite/non-numeric measurements, stamps the server time, identifies the source, and calculates anomaly flags. `server/app.py` saves and broadcasts the normalized reading and forwards sensor events through Kafka and the Raft relay. `server/serial_reader.py` optionally opens the configured COM port and parses newline-delimited JSON. The current Arduino sketch has no sensor-library integration: it synthesizes values and can emit an anomaly test via serial command `a`.

### 7.6 Dashboard and phone interface

`dashboard/index.html` and `dashboard/dashboard.js` show current service state and update live using `/ws/dashboard` and `/ws/raft`. The worker resource panel shows score and eligibility and lets the reviewer set minimum RAM, CPU, and battery limits. The old manual task submission card has been removed from the dashboard; automatic tasks still run from committed policy. The backend also retains task APIs for programmatic use. `edge/index.html` and `edge/edge.js` provide connection, display name, demo resource profile, accepted operations, task queue, Raft status, and last result on phones.

### 7.7 Kafka and database

`server/kafka_bus.py` wraps records in a JSON envelope with event ID, creation time, topic, and payload. It publishes and consumes the five configured topics. The consumer updates counts and offsets for the dashboard. `server/database.py` creates SQLite tables for events, tasks, readings, voter-slot assignments, and committed Raft entries. SQLite is local to the laptop and is not replicated.

## 8. Data and communication interfaces

### 8.1 Pages and HTTP routes

| Route | Purpose |
|---|---|
| `GET /` | Dashboard HTML |
| `GET /edge` | Phone worker HTML |
| `GET /api/health` | Service, optional serial, and Kafka status |
| `GET /api/state` | Snapshot of nodes, readings, tasks, events, policy, Kafka, and Raft state |
| `POST /api/readings/simulated` | Validate and ingest one reading labeled simulated |
| `POST /api/tasks` | Submit a supported task through the task manager API |
| `POST /api/scheduler` | Select resource-aware or round-robin policy |

### 8.2 WebSocket routes

| Route | Messages |
|---|---|
| `/ws/edge` | Initial registration, heartbeat, resource report, task acknowledgement, task result, and task error |
| `/ws/raft` | Join, voter state, relayed Raft messages, and commit acknowledgements |
| `/ws/dashboard` | Initial state and live node, sensor, task, Kafka, and Raft updates |
| `/ws/connectivity` | Simple ping/pong connectivity diagnostic |

### 8.3 Reading shape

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

Sequence and three numeric sensor fields are required for ingestion. The server creates its own timestamp and anomaly description. Sources include `simulated` and the configured synthetic serial source.

### 8.4 Kafka topics

| Topic | Examples |
|---|---|
| `raecf.telemetry` | Sensor readings and resource reports |
| `raecf.decisions` | Committed constraints, Auto run policy, and task decision records |
| `raecf.tasks` | Assignment, completion, and fallback events |
| `raecf.raft` | Peer join/leave, RPC audit, commit acknowledgement, committed entry |
| `raecf.events` | General event category supported by publishers |

## 9. Installation and operation

### 9.1 Python setup

Use PowerShell from the project root:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 9.2 Start Kafka (optional)

With Docker Desktop running:

```powershell
docker compose up -d
```

This starts one local KRaft broker for demonstration. Kafka is optional; the app can still operate with Kafka marked offline and events queued in memory.

### 9.3 Start coordinator and connect phones

```powershell
python run_server.py
```

On the laptop open `http://127.0.0.1:8000`. Find the laptop's Wi-Fi IPv4 address using `ipconfig`. Connect phones to the same reachable Wi-Fi/hotspot and open `http://<LAPTOP-IP>:8000/edge` on each phone. Keep those worker pages in the foreground. Allow the server through Windows Firewall for the active network profile if necessary. Ping success does not establish that TCP port 8000 or the WebSocket connection is available.

### 9.4 Reviewer demonstration sequence

1. Start the laptop server; optionally start Kafka.
2. Open the dashboard on localhost and connect both phone `/edge` pages.
3. Confirm names, online states, resource reports, Raft quorum, and Kafka state.
4. On a phone, adjust its demo RAM, optional battery simulation, or accepted operation list and apply the profile.
5. On the dashboard, apply minimum RAM/CPU/battery values. Wait for the cluster proposal to be majority committed.
6. Observe eligibility and score changes. A phone below limits should be a witness and should not execute tasks; a phone at battery zero is ineligible to lead/execute.
7. Generate demo data. Observe sensor values and automatic proposals for anomaly or tenth-sample statistics, then observe commit and task result/fallback.
8. Compare displayed scores and scheduler selection on new tasks. Scores only rank eligible candidates.
9. If Kafka is running, inspect topic counts and records; stop it to demonstrate offline status and bounded in-memory buffering.
10. If and only if an Uno is physically connected, configure its COM port and serial mode. Clearly label the present sketch's output as synthetic.

### 9.5 Optional Arduino path

The sketch is `arduino/raecf_sensor.ino`, with 115200 baud newline-delimited JSON output. Serial reading is disabled by default. Install `pyserial`, set `SERIAL_ENABLED=true`, and set `ARDUINO_PORT` (for example `COM3`) in the server environment. Close Arduino Serial Monitor while the server owns the port. The current sketch reports synthetic generated values; connecting an Uno alone does not make them physical sensor measurements.

## 10. Demonstration and evaluation plan

No live test results are asserted in this report. The following protocol can be used to gather reproducible evidence for a final submission.

| Evaluation area | Procedure | Evidence to record |
|---|---|---|
| Network connectivity | Open each phone worker page and observe worker WebSocket status; separately check HTTP and WebSocket paths. | Device/network diagram, URLs with private IP redacted if needed, connection status, failure messages. |
| Resource reporting | Change phone demo RAM, battery simulation, and capabilities; apply profile. | Before/after dashboard resource cards and profile labels. |
| Eligibility | Set a committed minimum above one phone's report. | Exclusion/witness reason and confirmation that a lower-resource phone does not execute work. |
| Score ranking | Keep two eligible workers and compare their reported score. | Resource cards and selected-worker explanation for a new task. |
| Raft election | Observe peers, terms, roles, candidate votes, and quorum during startup and a resource-driven eligibility change. | Cluster screenshots/event log with majority state. |
| Majority commit | Try automatic operation with all voters available and then fewer than two. | Committed entries when quorum exists; no commit when quorum is absent. |
| Automatic data policy | Generate a threshold violation and a non-anomalous sample sequence ending in a multiple of ten. | Proposal reason, commit, task result, executor, and timing. |
| Scheduler behavior | Use resource-aware and round-robin policies with two eligible phones. | Selected phone, score/reason, task completion or fallback. |
| Kafka | Run and stop the single broker. | Topic count, status, buffer count, reconnect behavior. |
| SQLite persistence | Inspect task/readings/commit history after server restart. | Database inspection or dashboard history after restart. |
| Physical sensor integration | Connect actual sensor hardware only after firmware/parser changes. | Wiring, sensor part numbers, calibration, physical readings, and source labels. |

Existing source tests are in `tests/test_api.py`, `tests/test_data_ingestion.py`, `tests/test_protocol.py`, `tests/test_registry.py`, `tests/test_scheduler.py`, and `tests/test_task_manager.py`. This report does not claim these tests have been run for this revision. They also do not by themselves validate Android background behavior, a real hotspot, Arduino hardware, or a live broker.

## 11. Results and current status

### 11.1 Implemented in source

- FastAPI application with dashboard and phone pages.
- Worker registration, heartbeats, resource reports, status registry, and disconnection reasons.
- Demo controls for phone RAM and optional battery percentage and operation capabilities.
- Resource eligibility checks, resource score, and resource-aware/round-robin scheduler.
- Browser worker functions for statistics, filtering, and anomaly analysis.
- Task acknowledgement/result/error handling, retries, timeouts, and laptop fallback.
- Fixed three-voter browser Raft peer with local browser persistence and majority commit path.
- Resource-aware candidate eligibility/priority and witness representation.
- Automatic anomaly and tenth-sample statistics policy.
- Optional single-node Kafka producer/consumer with topics and bounded in-memory offline queue.
- SQLite persistence for events, readings, tasks, voter assignment, and committed entries.
- Optional serial ingestion path and Arduino synthetic sketch.
- Live dashboard panels for telemetry, nodes, score/eligibility, Raft, Kafka, event log, and task history.

### 11.2 Not established by the source alone

- Successful live phone-to-laptop networking on the user's current Wi-Fi/VPN configuration.
- Stable execution while Android suspends a background worker tab.
- Correct sensor measurements from physical sensors.
- Actual free RAM values on Android.
- Production-grade distributed consensus correctness under arbitrary partitions or stale reports.
- Kafka durability across broker failure or laptop process restart.
- Quantitative performance improvement over another scheduler.
- Security for use outside a trusted local network.

### 11.3 Results to enter after demonstration

The following are placeholders for measured values. Do not fill them from assumptions:

| Metric | Measured value | Method / evidence |
|---|---|---|
| Phone registration success | [To measure] | [Record number of successful connections / attempts] |
| Median resource-report RTT | [To measure] | [Dashboard values over a defined time window] |
| Resource-aware worker selections | [To measure] | [Count eligible task selections and compare score order] |
| Task completion time by operation | [To measure] | [Record executions, sample count, device, and timing] |
| Laptop fallback rate | [To measure] | [Fallback tasks / total tasks] |
| Raft commit latency | [To measure] | [Proposal-to-commit timestamps over repeated runs] |
| Kafka event delivery | [To measure] | [Broker state, topic, record count, offsets] |
| Serial reading integrity | [To measure] | [Only after physical/serial setup; count malformed/missing sequences] |

## 12. Limitations and risk analysis

| Limitation | Effect | Current mitigation / next step |
|---|---|---|
| Central laptop coordinator and relay | If the server/network path fails, browsers cannot relay Raft packets or receive tasks. | Explicitly show central dependency; introduce resilient transport/backend only if required. |
| Fixed cluster membership | Exactly three configured voter IDs; not an arbitrary-size cluster. | Treat as a demonstrator; design safe membership changes before scaling. |
| Mobile tab suspension | Android may pause browser timers and sockets. | Keep worker pages foregrounded and test on target phones. |
| Simulated phone RAM | Score is not based on actual available memory. | Clearly label demo values; investigate native app/agent telemetry if genuine RAM data is required. |
| Browser-dependent battery API | Battery may be unknown or unavailable. | Optional labeled battery simulation and clear unknown handling. |
| Custom score-ranked leader policy | Score changes and stale resource reports can cause new elections or instability. | Test transitions/faults and document the heuristic; do not claim formal verification. |
| Single Kafka broker | No broker redundancy; local buffer is volatile. | Use a multi-broker setup and durable policies for higher availability. |
| Local SQLite only | State is not replicated across servers. | Add backup/replication if persistence availability is required. |
| Synthetic readings and fixed thresholds | Not suitable as validated safety/maintenance thresholds. | Calibrate sensors and thresholds in a controlled setting. |
| No authentication or encryption | Other devices on the LAN may access API and WebSockets. | Use only on a trusted LAN; add identity, TLS, authorization, and input hardening before broader deployment. |
| Deterministic rule policy | Does not learn or adapt from outcomes. | Describe as rules-based automation; evaluate learned methods separately if needed. |

## 13. Future work

1. Integrate actual sensors and update Arduino firmware/parser for calibrated measurements and sensor error states.
2. Replace demo RAM with a trustworthy measurement interface, or retain operator-provided RAM but expose it explicitly as an estimate.
3. Validate the score empirically against execution latency, task failures, battery draw, and network variation; tune the weights based on data.
4. Add reproducible fault-injection scenarios for missed heartbeats, mobile tab suspension, network partitions, delayed reports, and score changes.
5. Review the score-priority extension to Raft for tie-breaking, stale resource state, election liveness, and partition behavior.
6. Add secure enrollment, authentication, TLS, authorization, and rate limits.
7. Add safe dynamic voter membership if the system must support more than two phones.
8. Provide replicated coordinator state or a separate highly available transport for production-like operation.
9. Replace the single Kafka broker with a multi-broker configuration when demonstrating availability.
10. Add measurable experiment exports, repeatable workloads, and charts comparing scheduling strategies.
11. Add task cancellation, task-specific resource requirements, privacy controls, and policy configuration.
12. Create a deployment package and a hardware setup guide after the physical sensor configuration is fixed.

## 14. Conclusion

RAECF is a working software prototype that demonstrates a resource-aware edge workflow: receive a reading, report device resources, determine eligibility, rank worker candidates, commit automatic decisions through a majority-based voter cluster, execute a safe task on a phone or the laptop, publish events, and show the result in a dashboard. Its main value for an academic project is that resource selection, cluster state, task placement, and event flow can be observed together on a local network.

The project should be presented as a deterministic, browser-based prototype with simulated RAM and synthetic sensor input unless real measurements have been integrated and verified. The present implementation is a foundation for sensor integration and measured evaluation; it is not a secured or highly available production edge platform.

## 15. Source-code reference

| Path | Purpose |
|---|---|
| `run_server.py` | Starts Uvicorn/FastAPI. |
| `config.py` | Reads runtime settings from environment variables. |
| `server/app.py` | Application lifecycle, pages, APIs, WebSockets, ingestion, command handling, broadcasts. |
| `server/models.py` | Validated API/WebSocket payload models. |
| `server/registry.py` | Connected worker records and public node snapshots. |
| `server/scheduler.py` | Resource score, eligibility filtering, and selection policy. |
| `server/task_manager.py` | Task lifecycle, retries, results, and local fallback functions. |
| `server/data_ingestion.py` | Reading validation, normalization, and anomaly flags. |
| `server/raft_relay.py` | Fixed-member WebSocket relay and commit acknowledgement aggregation. |
| `server/kafka_bus.py` | Kafka topic producer/consumer and bounded local queue. |
| `server/database.py` | SQLite tables and read/write methods. |
| `server/serial_reader.py` | Optional serial JSON reader/reconnector. |
| `dashboard/index.html` | Laptop dashboard layout. |
| `dashboard/dashboard.js` | Dashboard state, controls, score and event rendering. |
| `dashboard/dashboard.css` | Dashboard styling. |
| `edge/index.html` | Phone worker interface and demo-profile controls. |
| `edge/edge.js` | Phone worker WebSocket, resource reporting, profile, task execution. |
| `edge/raft.js` | Browser voter protocol and automatic policy. |
| `edge/edge.css` | Phone interface styling. |
| `arduino/raecf_sensor.ino` | Synthetic newline-delimited JSON sketch for optional serial demonstration. |
| `docker-compose.yml` | Single local Kafka KRaft broker. |
| `.env.example` | Example environment variable values; not auto-loaded by `config.py`. |
| `requirements.txt` | Python dependencies. |
| `scripts/` | Data-generation, connectivity, and serial-port helper commands. |
| `tests/` | Python test files for API, ingestion, protocol, registry, scheduler, and tasks. |

## 16. Glossary

| Term | Meaning in this project |
|---|---|
| Edge worker | Phone browser connected to `/edge` that reports resources and executes predefined tasks. |
| Coordinator | Laptop-hosted FastAPI service that tracks workers, relays messages, schedules work, and hosts the dashboard. |
| Voter | One of three fixed Raft members (`laptop`, `phone-a`, `phone-b`) that can vote on elections and replicate log entries. |
| Witness | Connected phone voter that does not meet leader resource eligibility; it can vote but is blocked from task execution. |
| Quorum | Majority of the fixed voter set; two votes out of three in this prototype. |
| Resource-aware score | Deterministic higher-is-better heuristic used to rank already-eligible workers/candidates. |
| Kafka topic | Named stream carrying a category of event records. Kafka does not implement the project's Raft consensus. |
| Fallback | Execution of a supported task on the laptop when no eligible phone worker is available or phone execution fails. |
| Simulated reading | Test/demo sensor values, not a calibrated measurement from physical sensors. |
| Demo RAM | Operator-controlled RAM input used for reviewer demonstrations, not actual free memory. |
