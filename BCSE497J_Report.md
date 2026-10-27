# B.Tech. BCSE497J Project I Report

## Resource Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices

**Submitted in partial fulfilment of the requirements for the degree of Bachelor of Technology in [Programme Name]**

| Register Number | Student Name |
|---|---|
| [Register Number] | [Student Name] |

**Project Guide:** [Guide Name]  
**Department / School:** [Department or School Name]  
**Institution:** Vellore Institute of Technology  
**Month and Year:** October 2026

## Declaration

I declare that the project entitled *Resource Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices* is my original work, completed under the supervision of [Guide Name]. The work described here has not been submitted, in whole or in part, for the award of any other degree or diploma. Wherever the work of others has informed this report, it has been acknowledged in the references.

**Place:** Vellore  
**Date:** [Date]  
**Signature of the candidate:** ____________________

## Certificate

This is to certify that the project report entitled *Resource Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices* is a bona fide record of work carried out by [Student Name], [Register Number], under my supervision during the academic year 2026-2027, in partial fulfilment of the requirements for the degree of Bachelor of Technology.

**Signature of the Guide:** ____________________  
**Name and designation:** [Guide Name and Designation]

## Acknowledgements

I would like to thank [Guide Name] for the guidance given during the planning and development of this project. The discussions around system scope, distributed coordination, and the limits of a browser-based prototype were especially helpful in keeping the work practical. I also thank the faculty and facilities of the School of Computer Science and Engineering, Vellore Institute of Technology, for providing the environment in which this work was carried out.

I am grateful to my classmates and reviewers who helped by questioning the behaviour of the prototype during demonstrations. Their feedback drew attention to issues that are easy to overlook in a local system, such as phone browser suspension, resource reporting uncertainty, and the difference between a software demo and a field-ready deployment.

## Abstract

This report presents the Resource Aware Edge Communication Framework (RAECF), a local-network prototype for distributing small data-processing tasks across a laptop and mobile browser workers. The central idea is straightforward: nearby devices should not all be treated as equally capable. A phone may be connected but unsuitable for a task because its advertised memory is low, its battery is depleted, its supported operations do not match the request, or it is already busy. RAECF makes those decisions visible instead of hiding them behind a single coordinator.

The prototype uses a laptop-hosted FastAPI service as the application host, task coordinator, WebSocket relay, and dashboard server. Two Android phone browsers can join as edge workers. They periodically report capabilities, CPU core count, battery state where available, a demo memory value, round-trip time, and current task activity. Before assigning work, the scheduler filters workers against task requirements and then selects an eligible worker with either a resource-aware heuristic or a round-robin policy. The supported work is deliberately bounded to statistics, filtering, and threshold-based anomaly analysis. If no phone qualifies, the laptop executes the same operation as a labelled fallback.

RAECF also includes a fixed three-member, browser-based Raft-style voter group comprising the laptop, phone A, and phone B. A command is considered committed only after a two-out-of-three majority acknowledges it. Resource information affects candidate priority in this educational prototype, but it does not replace the quorum rule. Kafka is used separately for optional event streaming, while SQLite retains local task, reading, event, assignment, and commit history. The dashboard shows the resulting flow: resource reports, worker eligibility, voter state, tasks, readings, and event activity.

The project is intentionally presented as a prototype rather than a production edge platform. Mobile browsers do not expose reliable free-memory information, so RAM is an operator-adjustable demonstration value. Battery information is browser-dependent. The optional Arduino sketch currently emits synthetic readings, and physical-device validation has not yet been established. These boundaries are central to the evaluation: the work demonstrates an inspectable software architecture and a repeatable demonstration procedure, while leaving measured performance, authenticated communication, dynamic membership, and hardware sensing as future work.

## Table of Contents

1. [Introduction](#chapter-1-introduction)
2. [Project Description and Goals](#chapter-2-project-description-and-goals)
3. [Technical Specification](#chapter-3-technical-specification)
4. [Design Approach and Details](#chapter-4-design-approach-and-details)
5. [Methodology and Testing](#chapter-5-methodology-and-testing)
6. [Project Demonstration](#chapter-6-project-demonstration)
7. [Result and Discussion](#chapter-7-result-and-discussion)
8. [Conclusion](#chapter-8-conclusion)
9. [References](#chapter-9-references)
10. [Appendix A](#appendix-a-sample-code)

## List of Figures

- Figure 4.1: RAECF deployment topology
- Figure 4.2: End-to-end data flow
- Figure 4.3: Resource-aware task decision flow
- Figure 4.4: Main interaction sequence

## List of Tables

- Table 2.1: Project objectives
- Table 2.2: Development plan
- Table 3.1: Functional requirements
- Table 3.2: Non-functional requirements
- Table 3.3: Hardware specification
- Table 3.4: Software specification
- Table 4.1: Component responsibilities
- Table 5.1: Evaluation scenarios
- Table 7.1: Current implementation status
- Table 7.2: Metrics to be recorded during demonstration

## List of Abbreviations

| Abbreviation | Meaning |
|---|---|
| API | Application Programming Interface |
| CPU | Central Processing Unit |
| HTTP | Hypertext Transfer Protocol |
| JSON | JavaScript Object Notation |
| LAN | Local Area Network |
| MQTT | Message Queuing Telemetry Transport |
| RAM | Random Access Memory |
| RAECF | Resource Aware Edge Communication Framework |
| RTT | Round-Trip Time |
| SQL | Structured Query Language |
| TLS | Transport Layer Security |
| UI | User Interface |
| WebSocket | Full-duplex web communication protocol |

## Symbols and Notation

| Symbol | Meaning |
|---|---|
| `C` | Number of CPU cores reported by a worker |
| `A` | Number of tasks currently active on a worker |
| `Q` | Number of tasks assigned or queued for a worker |
| `R` | Measured HTTP round-trip time in milliseconds |
| `B` | Reported battery percentage |
| `M` | Advertised memory value in MB |

# Chapter 1 Introduction

## 1.1 Background

Edge computing moves part of an application's processing closer to the place where data is produced or consumed. Instead of sending every event to a remote cloud service, a nearby device can examine the data, make a local decision, or prepare a smaller result for later transmission. This arrangement is particularly useful where network delay, intermittent connectivity, privacy, or bandwidth makes a cloud-only design inconvenient. Satyanarayanan describes the edge as a way of placing computing and storage close to mobile devices and sensors, with the potential to improve responsiveness and tolerate short cloud outages [1].

In practice, an edge environment is rarely uniform. A laptop connected to power, a newer phone on Wi-Fi, and an older phone with a weak battery may all be visible at the same time, but they do not offer the same ability to process a task. Choosing a worker without considering present conditions can lead to avoidable failures or misleading demonstrations. The decision should account for what the device can do, whether it is still connected, and whether it satisfies the task's minimum resource requirements.

RAECF was developed to make this kind of decision observable. It uses ordinary equipment that is available for a classroom demonstration: one laptop, up to two Android phones, a local wireless network, and an optional Arduino Uno connected by USB. The phones run browser pages instead of requiring a native mobile application. The laptop runs the service and the dashboard. This makes the prototype easy to set up, while also exposing the limitations of depending on browser APIs and a central laptop process.

## 1.2 Motivation

The motivation for the project came from a simple gap between many edge-computing diagrams and a small live demo. Diagrams often show devices exchanging work, but they do not show why one device was selected, what happens when it becomes unsuitable, or how a group agrees on an automatic decision. In a student demonstration, those details matter. A reviewer should be able to see the resource values that influenced selection, the current role of each voter, and the final path taken by a task.

The project therefore combines three related ideas. First, it ranks possible workers only after applying explicit eligibility checks. Second, it uses a small majority-based voter group before beginning automatic work. Third, it records and displays the events that connect a sensor-style reading to a task result. The purpose is not to claim a new consensus protocol or a production-grade scheduler. It is to provide a concrete, inspectable environment in which resource-aware placement and distributed coordination can be studied together.

## 1.3 Scope of the Project

RAECF covers local HTTP and WebSocket communication, phone-worker registration, resource reporting, task selection, bounded task execution, browser-based Raft-style coordination, optional Kafka event streaming, and SQLite persistence on the laptop. The task set is intentionally restricted to statistics, numeric filtering, and fixed-threshold anomaly analysis. This restriction avoids arbitrary code execution on phone browsers and keeps the behaviour understandable during a demonstration.

The present scope does not include actual Android free-memory measurement, a high-availability server cluster, secure deployment on a public network, dynamic Raft membership, multi-broker Kafka, or calibrated physical sensors. The optional Arduino path is included only as a synthetic serial source in the current version. These exclusions are not minor implementation details; they define the boundary between the demonstrator described in this report and a production edge system.

## 1.4 Significance of the Project

The value of RAECF lies less in the complexity of any single algorithm than in the way it makes several otherwise hidden decisions visible. A typical small demonstration may show a phone receiving data, but it often leaves unanswered questions: Why was that phone chosen? What information was considered reliable? What happens if the device becomes unsuitable half way through a run? Is the decision an individual client action or an agreed group action? RAECF places those questions on the dashboard and records them in the event history.

This visibility has a practical learning benefit. Resource-aware scheduling is often introduced through mathematical models, while distributed consensus is introduced through state diagrams and proofs. Both can feel abstract when studied separately. In this prototype, a reviewer can lower a phone's demonstration memory, apply a committed threshold, watch the phone become ineligible, and then observe how the task is placed elsewhere or falls back to the laptop. The project therefore serves as a bridge between theoretical concepts and the operational details that influence real edge deployments.

The project also encourages careful language around evidence. A browser-reported memory value, a simulated battery percentage, and a generated sensor sample are useful for exercising the control path. They are not equivalent to instrumented device telemetry or calibrated field data. Treating these distinctions honestly makes the work more credible and gives a clear direction for the next development stage.

## 1.5 Organisation of the Report

The report begins by defining the problem and the objectives of the prototype. It then discusses relevant work on edge computing, scheduling, consensus, and event streaming. The following chapters describe the requirements, architecture, communication paths, and decision rules. The methodology chapter explains how the system should be tested and what evidence is needed for a valid demonstration. The final chapters discuss the present implementation status, limitations, and future scope.

# Chapter 2 Project Description and Goals

## 2.1 Project Overview

RAECF receives sensor-style readings, maintains a live view of connected workers, and assigns a small processing task when a committed policy requires it. The laptop hosts the FastAPI application, a dashboard, the worker registry, the scheduler, the task manager, an optional Kafka connection, and local SQLite storage. Each phone opens the `/edge` page, obtains a stable browser identity, joins as a worker, and can also take part in the three-voter group.

When a reading arrives, the service validates and normalises it, stores it locally, publishes a telemetry event when Kafka is available, and forwards it to the active browser leader through the relay. The leader may propose anomaly analysis immediately for a flagged reading or statistics for every tenth non-anomalous sample. The proposal is replicated and requires a majority acknowledgement. Once the command is committed, the scheduler chooses a suitable phone or labels a local laptop fallback. The dashboard presents the intermediate states rather than showing only the final result.

## 2.2 Literature Review

Edge computing has been discussed as a response to the latency and bandwidth limits of sending all mobile and IoT data to remote infrastructure. Shi *et al.* identify proximity, context awareness, and distributed operation as important characteristics of edge computing, while also noting the management challenges introduced by heterogeneous devices [2]. Those challenges are visible in a small RAECF deployment: a connected phone is not automatically a suitable worker, and a scheduler needs a defensible method for deciding when to use it.

Resource management is a recurring concern in mobile edge systems. The decision may involve processor capacity, available memory, energy, network delay, and the workload already assigned to a node. RAECF uses a deliberately simple heuristic rather than presenting a universal optimisation method. The design is useful for teaching because its inputs and outcome are visible, and because it makes a clear distinction between eligibility and ranking. A worker with a high score still cannot be selected if it does not meet a mandatory capability or threshold.

The coordination part of the project draws on Raft, which separates leader election, log replication, and safety in a replicated-log protocol [3]. Raft is particularly suitable as a conceptual reference because it makes the role of a majority explicit. The project does not claim to implement every property or deployment feature of a complete Raft system. Its browser peers use fixed membership, local browser storage, and a laptop relay. Resource-aware candidate priority is a project-specific policy around this mechanism, not a change to the definition of Raft.

Kafka is used for a different concern: event streaming. Apache Kafka is designed around durable event streams and topics [4]. In RAECF, Kafka carries telemetry, decisions, task lifecycle messages, Raft audit events, and general events when the local broker is running. It does not decide leadership or act as a quorum mechanism. This separation is important because event delivery and consensus solve different problems.

### 2.2.1 Edge Resource Management

Resource management in an edge environment is not simply a question of finding the device with the highest processor count. A good placement decision must account for the task type, the availability of the worker, network delay, energy state, and work already in progress. Mach and Becvar survey mobile-edge offloading approaches and show that architecture and offloading policy are tightly linked to the assumptions made about devices and network conditions [10]. That observation motivates the two-stage approach used in this project. Eligibility represents non-negotiable conditions, whereas scoring expresses a preference among devices that have already met those conditions.

For a small local prototype, an explainable heuristic is preferable to an opaque optimisation model. The reviewer can trace the inputs used for a score and can see why a worker was excluded before ranking begins. This is especially useful when measurements are imperfect. A device may report an unknown battery state, for example, and the system should respond predictably instead of quietly substituting an invented value.

### 2.2.2 Consensus and Coordination

Consensus is used when a group must agree on the order or acceptance of commands despite possible failures or delays. The original Raft work presents leader election, log replication, and safety as distinct concerns, which makes it a useful model for an educational system [3]. RAECF adopts the conceptual separation but deliberately limits the deployment: it uses three named voters and a relay hosted on the laptop. The implementation is therefore not presented as a replacement for a complete fault-tolerant replicated service.

This limitation is important when interpreting the project. A majority acknowledgement means that two of the three configured browser voters have accepted a command through the current relay path. It does not mean that the entire laptop service is replicated or that the phones can continue coordinating after the server disappears. The prototype uses consensus to make the command path explicit, not to make a stronger availability claim than the architecture can support.

### 2.2.3 Event Streaming and Local Persistence

An event stream is useful when the system must record what happened over time: a worker joined, a resource report changed, a command was committed, or a task completed. Kafka provides topic-based event streaming, while SQLite provides a lightweight local record store. RAECF uses both in deliberately different roles. Kafka is optional and supports visibility of event categories; SQLite is the local record of readings, tasks, assignments, and commits. Neither component changes the scheduler's eligibility rules or replaces the voter majority.

## 2.3 Research Gap

Many published edge frameworks assume richer hardware agents, cloud resources, or a production network. A smaller academic prototype needs a different balance. It should be executable with available devices, transparent enough for a reviewer to inspect, and honest about the accuracy of its resource data. There is also a gap between demonstrating task offload and showing the coordination that precedes an automatic task. A dashboard that only reports success hides the very decisions that the project intends to study.

RAECF addresses this gap with a local, browser-based demonstrator. It provides a visible worker score and eligibility reason, a fixed voter group, task lifecycle events, and local history. The framework does not attempt to close the broader research problem of optimal edge scheduling. Instead, it offers a compact platform for examining how resource signals and majority-based decisions interact in a controlled setting.

## 2.4 Problem Statement

In a heterogeneous local edge network, tasks should not be sent to a device solely because it is connected. The chosen worker may lack a required operation, be stale or offline, report insufficient resources, have no usable battery state for the requested constraint, or already be handling another task. At the same time, automatic actions based on incoming readings should not be triggered by an uncoordinated client when the intended design calls for a group decision.

The problem addressed in this project is to design and implement an inspectable local framework that: (a) collects resource and capability information from browser workers, (b) selects suitable workers under stated constraints, (c) obtains a majority commitment for automatic commands in a fixed three-voter group, and (d) exposes the path from input reading to task result on a live dashboard.

## 2.5 Objectives

**Table 2.1: Project objectives**

| ID | Objective |
|---|---|
| O1 | Host the coordinator, dashboard, and browser-worker pages on a laptop. |
| O2 | Register up to two phone workers and maintain their liveness through WebSocket activity. |
| O3 | Collect capabilities, CPU cores, demo memory, battery state, RTT, and task activity. |
| O4 | Apply CPU, memory, battery, and capability constraints before worker selection. |
| O5 | Support resource-aware and round-robin selection policies for comparison. |
| O6 | Use a fixed three-voter browser group to elect a leader and commit commands by majority. |
| O7 | Trigger rule-based anomaly or periodic statistics proposals when automatic mode is enabled. |
| O8 | Execute only predefined browser-safe tasks and use a labelled laptop fallback when necessary. |
| O9 | Record and display readings, task state, resource state, commits, and optional Kafka activity. |

## 2.6 Project Plan

The work was divided into stages so that the task path could be established before optional integrations were added. The first stage defined messages and data models. The second created the dashboard, edge page, registry, and scheduler. The third added task dispatch, fallback, and local storage. The fourth added the browser voter mechanism and relay. Kafka and the optional serial input were added as separate integrations so that their absence would not prevent the core demonstration.

**Table 2.2: Development plan**

| Phase | Main work | Expected output |
|---|---|---|
| Planning | Define task types, resource fields, and system boundaries | Requirement list and message shapes |
| Core service | Build FastAPI routes, dashboard, worker registry, and WebSocket links | Laptop-hosted local application |
| Scheduling | Implement eligibility checks, score calculation, and fallback | Explainable worker selection |
| Coordination | Add voter assignment, relay, election state, and majority acknowledgement | Committed automatic commands |
| Persistence and streaming | Add SQLite records and optional Kafka event topics | Local history and event visibility |
| Demonstration preparation | Prepare scenarios, labels, and evaluation sheet | Repeatable reviewer walkthrough |

## 2.7 Expected Deliverables

The project produces more than a single web page. The expected deliverables are a runnable laptop coordinator, dashboard and phone-worker interfaces, source modules for scheduling and coordination, an optional Docker configuration for Kafka, SQLite history, a synthetic serial-data sketch, automated source-test modules, and this report. A successful demonstration should also produce evidence artefacts such as dashboard screenshots, timestamped task records, and a completed evaluation sheet. These artefacts matter because they distinguish a repeatable demonstration from a one-time observation.

# Chapter 3 Technical Specification

## 3.1 Requirements

The system is intended for a trusted local network. It must tolerate the absence of an optional Kafka broker and the absence of an Arduino connection without losing the core web demonstration. It must also avoid representing simulated resource or sensor values as physical measurements.

### 3.1.1 Functional Requirements

**Table 3.1: Functional requirements**

| ID | Requirement | Project mechanism |
|---|---|---|
| FR-01 | Serve dashboard and phone-worker pages | FastAPI serves `/` and `/edge` |
| FR-02 | Register workers and monitor liveness | `/ws/edge`, heartbeats, and registry timestamps |
| FR-03 | Accept periodic resource reports | Validated WebSocket resource messages |
| FR-04 | Filter workers by capabilities and minima | Scheduler eligibility checks |
| FR-05 | Rank eligible workers | Resource-aware score or round-robin policy |
| FR-06 | Dispatch and track supported tasks | Task manager with acknowledgement, result, retry, and fallback paths |
| FR-07 | Maintain a fixed voter group | Browser peer and WebSocket relay |
| FR-08 | Commit automatic commands by majority | Two acknowledgements from three voters |
| FR-09 | Propose analysis from incoming readings | Rule-based automatic policy |
| FR-10 | Stream optional event records | Kafka producer, consumer, and dashboard state |
| FR-11 | Persist local history | SQLite tables for readings, events, tasks, assignments, and commits |
| FR-12 | Optionally read serial JSON | Configurable serial-reader path |

### 3.1.2 Non-Functional Requirements

**Table 3.2: Non-functional requirements**

| Requirement | Interpretation in RAECF |
|---|---|
| Local operation | The core web application works on a private Wi-Fi or hotspot network without a public cloud dependency. |
| Observability | The dashboard exposes worker state, score, exclusion reasons, tasks, readings, events, and voter status. |
| Safety of execution | The worker accepts only a known set of data operations; it does not evaluate arbitrary code. |
| Input validation | Messages and readings are checked through Pydantic models or explicit validation. |
| Bounded behaviour | In-memory histories, queues, and buffered Kafka events are capped. |
| Graceful degradation | The coordinator continues when Kafka or serial input is unavailable. |
| Security boundary | The current build is for a trusted LAN and does not claim production authentication or encryption. |

### 3.1.3 Quality Attributes and Assumptions

The principal quality attributes are transparency, bounded behaviour, graceful degradation, and local usability. Transparency means that a selection decision should have an explanation that a reviewer can read. Bounded behaviour means that queues, histories, samples, and accepted task types have explicit limits. Graceful degradation means that the dashboard and core scheduler remain usable when the optional broker or serial device is absent. Local usability means that the system can be demonstrated without a cloud account or specialist cluster administration.

The system also depends on several assumptions. Phones and the laptop must be able to reach the laptop's network address. The phone worker page should remain in the foreground during a demonstration. Resource reports are treated as current only while the WebSocket remains connected and heartbeats arrive within the configured timeout. These assumptions are reasonable for a controlled classroom setup, but they would need stronger monitoring and recovery mechanisms in a long-running deployment.

## 3.2 Feasibility Study

### 3.2.1 Technical Feasibility

The prototype is technically feasible with a Windows laptop, two phones with modern browsers, and a shared local network. FastAPI supports HTTP endpoints and WebSockets in the same Python application [6], while browser JavaScript is sufficient for the small fixed task set. SQLite removes the need for a separate database service during a classroom demonstration. The design does, however, depend on the laptop being reachable on TCP port 8000 and on the phone pages remaining active. Android may suspend background tabs, which is why the demonstration procedure keeps the worker pages in the foreground.

### 3.2.2 Economic Feasibility

The core software uses open-source components, and the demonstrator can be run on equipment already available to many students: a laptop, personal phones, and local Wi-Fi. Kafka is optional and can run as a single local broker through Docker when demonstration of event topics is required. An Arduino Uno is optional. Since the project does not require purchase of cloud capacity or proprietary middleware, its incremental cost is low. A formal cost estimate should be added only if the actual procurement records, hardware prices, and operating assumptions are available.

### 3.2.3 Social and Operational Feasibility

The interface is designed around visible state rather than specialist administration tools. A reviewer can connect the phones, change a demo resource profile, apply constraints, generate a reading, and follow the result on the dashboard. The system should only be used on a trusted local network because it lacks user authentication and encrypted transport. It is therefore suitable for teaching and controlled demonstrations, not for deployment where untrusted devices can reach the service.

## 3.3 System Specification

### 3.3.1 Hardware Specification

**Table 3.3: Hardware specification**

| Component | Minimum role in the prototype |
|---|---|
| Laptop | Hosts the FastAPI coordinator, dashboard, SQLite database, relay, and optional Kafka client. |
| Android phones, up to two | Open the `/edge` page; act as browser workers and fixed voter slots. |
| Local Wi-Fi or hotspot | Provides reachability between laptop and phones. |
| Arduino Uno, optional | Sends newline-delimited synthetic JSON over USB serial in the current sketch. |
| USB cable, optional | Connects Arduino to laptop when serial mode is used. |

### 3.3.2 Software Specification

**Table 3.4: Software specification**

| Software | Purpose |
|---|---|
| Python 3.11 or compatible project environment | Runs the coordinator and supporting modules. |
| FastAPI and Uvicorn | Serve the web application and WebSocket endpoints. |
| Modern Android/desktop browser | Runs dashboard or edge-worker JavaScript. |
| SQLite | Stores local project history. |
| Apache Kafka, optional | Streams local demo events by topic. |
| Docker Desktop, optional | Starts the single local Kafka broker configuration. |
| PySerial, optional | Enables serial input from the Arduino path. |

## 3.4 Constraints and Design Boundaries

The framework does not execute arbitrary scripts received from the network. Each task specifies one of a limited number of operations and receives structured data. This constraint is a design choice as well as a safety measure: it allows the phone-worker behaviour to be inspected and keeps the fallback implementation comparable to the browser implementation.

The browser environment imposes other boundaries. It can report available processor cores through common browser capabilities, but it cannot reliably expose actual free RAM. Battery information may not be present, depending on browser support and device policy. RAECF therefore labels adjustable values as demonstration inputs. A genuine deployment would require an authenticated device agent, a native application, or another verified telemetry mechanism.

The networking model is also intentionally narrow. The system operates with ordinary HTTP and WebSockets on a trusted LAN. It does not include identity enrolment, encrypted transport, role-based access control, or rate limiting. These omissions are listed plainly because they affect where and how the prototype can be used.

# Chapter 4 Design Approach and Details

## 4.1 System Architecture

RAECF uses the laptop as the operational centre of a local deployment. This does not make the voter logic irrelevant; rather, it makes the prototype's dependency explicit. Browser peers retain their voter state and exchange protocol messages through the laptop's WebSocket relay. The laptop also owns the task API, the dashboard broadcast path, local persistence, and optional Kafka integration.

**Figure 4.1: RAECF deployment topology**

```text
 Phone A (/edge)  ---- WebSocket ----+
   worker + voter                     |
                                      v
 Phone B (/edge)  ---- WebSocket --> Laptop FastAPI coordinator
   worker + voter                 /       |          \
                                 /        |           +--> SQLite history
 Dashboard (/ as laptop voter) --         +--> Kafka, optional
                                          |
                                          +<-- USB serial, optional
                                                Arduino Uno
                                                current sketch: synthetic JSON
```

Phones use the `/edge` page as their worker and voter interface. The dashboard opened through `127.0.0.1` is treated as the laptop voter. A dashboard loaded from another local address is an observer, not another member of the fixed voter set. The first two distinct phone browser identities are assigned to `phone-a` and `phone-b` and those assignments are retained locally.

## 4.2 Component Design

**Table 4.1: Component responsibilities**

| Component | Responsibilities |
|---|---|
| Edge client | Registers a stable browser identity, sends heartbeats and resource reports, executes supported tasks, presents profile controls, and maintains browser voter state. |
| Dashboard | Shows topology, readings, resource reports, eligibility, scores, tasks, voter roles, Kafka status, and event history. |
| FastAPI coordinator | Serves pages and APIs, validates messages, broadcasts state, normalises readings, and handles committed commands. |
| Worker registry | Stores node state, resource reports, activity counters, liveness, and offline reasons in memory. |
| Scheduler | Separates worker eligibility from worker ranking. |
| Task manager | Dispatches work, handles acknowledgements and results, tracks timeouts/retries, and invokes local fallback. |
| Raft relay | Assigns fixed voter slots, relays valid protocol messages, aggregates acknowledgements, and forwards readings to the leader. |
| Kafka bus | Publishes and consumes topic records when a broker is available; otherwise maintains a bounded volatile buffer. |
| SQLite database | Persists readings, events, tasks, voter assignments, and commit records on the laptop. |

### 4.2.1 Coordinator Responsibilities

The coordinator is the point at which the user interface, message validation, persistence, and automatic workflow meet. It is responsible for serving the dashboard and edge pages, accepting WebSocket connections, accepting simulated-reading requests, broadcasting current state, and passing committed commands to the task manager. It does not treat every incoming message as trusted. Reading fields are checked for type and finite numeric values, and task messages are restricted to the supported operations.

The coordinator also gives the prototype a clear operational centre. This simplifies setup because the laptop provides one address for phones to reach and one place for a reviewer to observe the system. The trade-off is that the coordinator is a single dependency. If it stops, the current browser peers cannot use the relay to exchange voter messages or receive new tasks. The report treats this as an architectural limitation rather than hiding it behind the presence of a voter protocol.

### 4.2.2 Phone Worker Responsibilities

Each phone worker maintains a stable browser identity, a display name, a set of accepted operations, a resource profile, and a WebSocket connection. It sends heartbeats so the server can distinguish a fresh worker from one whose browser has been closed or suspended. When a task arrives, the worker acknowledges the assignment, runs the required bounded operation, and returns either a structured result or an error. The worker does not decide on its own whether it should receive work; selection remains the scheduler's responsibility.

The same page also hosts the browser voter logic. This co-location is practical for the prototype because it reduces the number of devices and interfaces needed for a demonstration. It should not be misunderstood as proof that an application worker and a consensus participant should always be coupled in a larger system. Separating those roles may be desirable when a deployment has stronger fault-isolation or security requirements.

## 4.3 Data Flow Diagram

**Figure 4.2: End-to-end data flow**

```text
Reading source
   -> validation and normalisation
   -> SQLite storage and dashboard broadcast
   -> Kafka telemetry event, if available
   -> leader notification through relay
   -> automatic policy proposes command when rule matches
   -> fixed voter group replicates and acknowledges command
   -> majority commit
   -> scheduler checks workers and chooses executor
   -> phone result or labelled laptop fallback
   -> history, event stream, and dashboard update
```

The input layer accepts a sequence number and numeric values for temperature, vibration, and current. It rejects invalid or non-finite values, adds the server timestamp, marks threshold anomalies, and identifies the source. The source may be `simulated` or the configured synthetic serial feed. The distinction is preserved so that a demo reading is not confused with a calibrated hardware measurement.

### 4.3.1 Data Entities

The application keeps a small set of related entities. A **node** represents a connected phone worker and holds identity, liveness, capabilities, current resource data, and task counters. A **reading** represents one validated sensor-style input with a sequence number, source label, values, timestamp, and anomaly description. A **task** represents a bounded operation with requirements, assignment state, retry information, executor, and result. A **commit** represents a majority-accepted command. An **event** records a meaningful change, such as registration, assignment, completion, fallback, or broker status.

These entities are related through identifiers rather than being merged into one large record. For example, a task can point to an assigned worker and a triggering commit, while its result can be retained independently of later worker state. This separation is useful for explanation: an offline worker record does not erase the history showing that it previously completed a task.

### 4.3.2 Database View

The SQLite database is a local history store rather than a distributed database. It contains tables for events, tasks, readings, voter-slot assignments, and committed entries. A restart may retain these records locally, but another laptop would not automatically receive them. The database is therefore suitable for post-demonstration review and debugging, not for claims of replicated durability.

## 4.4 Resource-Aware Scheduling Design

Worker selection occurs in two separate stages. The first stage is eligibility. A worker must be online, non-stale, capable of the requested operation, and compliant with any configured CPU, memory, and battery requirements. A node reporting zero battery is rejected. Missing memory cannot satisfy a positive memory requirement, and an unknown battery cannot satisfy a positive battery requirement. If no worker remains, the task manager uses the laptop fallback and records the reason.

The second stage ranks the workers that passed those checks. For reported CPU cores `C`, active work `A`, assigned work `Q`, RTT `R`, battery percentage `B`, and advertised memory `M`, the implementation uses the following heuristic:

```text
latency_factor = 1 / (1 + R / 100)                  when RTT is known; otherwise 0
battery_factor = 1                                   when battery is unknown or charging
                 0.5 + B / 200                      otherwise
memory_factor  = clamp(M / 1024, 0.25, 8)            when memory is known; otherwise 1

score = C / (1 + max(A, Q) + Q)
        * latency_factor * battery_factor * memory_factor
```

The score is a deterministic local heuristic, not a measured prediction of completion time. In particular, demo RAM is not a real free-memory measurement, and missing RTT produces a zero score in the current implementation. The value is useful because the dashboard shows it alongside the underlying report. A reviewer can therefore distinguish an exclusion caused by a strict requirement from a lower rank among already eligible devices.

### 4.4.1 Illustrative Decision Example

Consider two phones that both support a statistics task. Phone A advertises more memory but has two tasks already assigned. Phone B has slightly less memory, a healthy battery, and no queued work. If both meet the configured minima, the score can prefer Phone B because the denominator reflects task activity. If the minimum memory is raised above Phone B's advertised value, however, Phone B is removed before scoring and cannot be selected. This example shows why the project keeps eligibility and ranking separate.

The same reasoning applies to unknown data. An unknown battery is not automatically treated as a low battery when no battery threshold is requested; the system uses a neutral factor for the score. When a positive battery requirement is applied, the unknown value cannot prove compliance and therefore becomes an exclusion condition. This makes the policy conservative only when the user has explicitly asked for that constraint.

**Figure 4.3: Resource-aware task decision flow**

```text
New committed task
      |
      v
Is the worker online and fresh? -- no --> reject
      |
     yes
      v
Does it support the task and meet all minima? -- no --> reject / witness
      |
     yes
      v
Calculate displayed score or use round-robin order
      |
      v
Choose phone worker --> dispatch --> result, retry, or fallback
```

## 4.5 Voter and Automatic-Policy Design

The fixed membership is `laptop`, `phone-a`, and `phone-b`; therefore a majority is two. The browser peer keeps term, vote, log, commit index, and last-applied index in browser local storage. It uses election timeouts, vote request/response messages, AppendEntries-style replication, and majority acknowledgement progression. The relay collects state for the dashboard and records accepted commit information locally.

RAECF adds an educational policy around this mechanism. The laptop is always eligible as a candidate. A phone must report CPU information, satisfy committed leader minima, and have a non-zero battery to lead or execute work. A phone that remains connected but does not qualify can still act as a witness: it is a voter in the fixed membership but is not used as a leader or worker. The resource score ranks eligible candidates; it does not allow a candidate to commit a command without the required majority. This distinction prevents the prototype from incorrectly presenting score-based priority as standard Raft behaviour.

When automatic mode is enabled, the current leader keeps a rolling sample buffer of at most 100 readings. It proposes anomaly analysis for a reading above any default threshold and proposes statistics at every tenth non-anomalous sequence number. The thresholds are temperature above 80 degrees Celsius, vibration above 2 g, and current above 10 A. They are demonstration defaults, not calibrated equipment limits.

### 4.5.1 Failure and Recovery Behaviour

If a worker disconnects before a task completes, the task manager records the failure condition and may retry according to its bounded policy before invoking local fallback. If all phones are ineligible, there is no attempt to force a task onto an unsuitable device; the fallback is explicit. If quorum is absent, automatic proposals do not become committed task commands. This behaviour is valuable in a demonstration because a lack of result has an interpretable cause rather than appearing as an unexplained error.

The current browser voter state is stored in local storage. That gives a browser peer continuity across ordinary page reloads, but it is not equivalent to durable server storage. Clearing browser data removes that peer's stored state. Likewise, membership is fixed and does not safely adapt to a third or replacement phone without project-level configuration changes.

## 4.6 Use Case and Sequence Views

The main user is a demonstrator or reviewer. That user starts the service, connects phone pages, observes resource reports, applies minimum resource settings, and generates sample data. Phone workers receive a bounded task and return a structured result. The system itself produces history and dashboard updates.

**Figure 4.4: Main interaction sequence**

```text
Reviewer      Dashboard      Coordinator      Voters         Worker
   |               |               |             |              |
   | connect       |-------------->|             |              |
   | open /edge    |               |-----------> | join         |
   | adjust profile|-------------->| resource report             |
   | generate data |-------------->| validate --> leader         |
   |               |               |<---- majority commit ------|
   |               |               |--------------------------->| task
   |               |               |<---------------------------| result
   | observe state |<--------------| broadcast/history           |
```

## 4.7 Class and Interface View

The implementation can also be understood through its main interfaces. `Registry` owns the current worker records and exposes public node snapshots. `Scheduler` consumes those snapshots and task requirements to return eligibility decisions and a selected worker. `TaskManager` owns the task lifecycle and calls either a worker connection or the local fallback. `RaftRelay` manages voter connections and forwards protocol messages. `DataIngestion` converts raw reading payloads into validated readings. `Database` records durable local history, while `KafkaBus` handles optional topic publication and consumption.

This separation keeps policy decisions from becoming hidden inside transport code. The scheduler does not need to know whether a reading came from a simulated endpoint or a serial port. The task manager does not decide voter roles. The dashboard does not calculate final eligibility on its own; it renders the authoritative state received from the coordinator. Such boundaries make source-level testing more focused and make future replacement of one component less disruptive.

## 4.8 Communication Interfaces and Error Handling

The REST interface exposes health and state snapshots, a simulated-reading endpoint, task submission for programmatic use, and scheduler-policy selection. WebSockets are used for the time-sensitive or continuously changing paths: edge-worker messages, voter relay messages, dashboard updates, and a small connectivity diagnostic. The project uses JSON messages so that payloads can be inspected during debugging and demonstration.

Errors are reported in context. A malformed reading is rejected during ingestion rather than being allowed to reach the automatic policy. A worker that cannot accept a task returns an error linked to the current assignment. A broker outage changes Kafka status and uses a bounded volatile queue instead of crashing the web application. A missing serial device leaves serial mode unavailable while the rest of the coordinator continues. This approach does not eliminate failures, but it makes them visible and limits their effect on unrelated parts of the system.

# Chapter 5 Methodology and Testing

## 5.1 Development Methodology

The project followed an incremental prototype approach. The core path was built first: a worker joins, reports resources, receives an allowed task, and returns a result. The scheduler was then added so that task dispatch could explain why a particular worker was chosen. The voter and relay components were introduced after this path existed, because a commit is useful only when there is an observable command to commit. SQLite history and optional Kafka events were added without making the primary demonstration depend on either one.

The implementation deliberately keeps simulation visible. Browser memory is supplied through an operator control because normal mobile browser APIs do not provide reliable free-memory information. Battery information may be unavailable depending on the browser. The Arduino sketch emits synthetic JSON values. This approach is preferable to giving an appearance of precision that the current devices cannot provide.

## 5.2 Module Description

The server is split into modules with narrow responsibilities. `server/app.py` manages application lifecycle, routes, WebSockets, state broadcasts, reading intake, and committed-command handling. `server/registry.py` tracks workers. `server/scheduler.py` implements eligibility and choice. `server/task_manager.py` owns task state, retries, and fallback. `server/raft_relay.py` handles fixed voter assignment and relay responsibilities. `server/data_ingestion.py` validates readings. `server/kafka_bus.py`, `server/database.py`, and `server/serial_reader.py` handle optional event streaming, local persistence, and serial input respectively.

On the client side, `edge/edge.js` handles worker registration, resource reporting, profile changes, and task execution. `edge/raft.js` maintains the browser voter. The dashboard JavaScript renders the live state and applies configuration choices. The division makes it possible to inspect each concern without treating the project as one large script.

## 5.3 Test and Evaluation Strategy

The project must be evaluated at two levels. Source-level tests can check message validation, registry behaviour, scheduler decisions, task state transitions, and API rules. They do not establish that a particular Android device will remain awake, that a local firewall allows WebSocket traffic, or that a synthetic serial stream represents a physical sensor. Those questions require a live demonstration on the intended equipment.

**Table 5.1: Evaluation scenarios**

| Area | Procedure | Evidence to retain |
|---|---|---|
| Connectivity | Open both phone worker pages on the same network and inspect worker WebSocket state. | Connection status, reachable URL, and any failure message. |
| Resource reporting | Change demo RAM, optional battery value, or supported operations on a phone. | Before/after resource cards and profile labels. |
| Eligibility | Set a committed minimum that one worker does not meet. | Exclusion reason and proof that the worker was not assigned work. |
| Score ranking | Keep two workers eligible and compare their displayed scores. | Worker reports, selected worker, and selection explanation. |
| Majority commit | Run automatic mode with quorum, then with fewer than two voters. | Committed event when quorum exists; absence of commit when it does not. |
| Automatic policy | Send an anomalous reading and a tenth non-anomalous sample. | Proposal reason, commit event, task result, and executor. |
| Fallback | Make all phone workers ineligible or disconnect them. | Fallback label, reason, and local result. |
| Kafka behaviour | Run then stop the local broker. | Status, event count, buffer count, and reconnect behaviour. |
| Persistence | Restart the coordinator after a controlled run. | Local readings, tasks, and commit history. |

## 5.4 Test Boundaries

The repository contains Python test modules for API, data-ingestion, protocol, registry, scheduler, and task-manager behaviour. Their presence shows that these source-level concerns have been separated for testing. This report does not state that the suite passed for the exact submission environment because that result requires an executed, recorded run with its dependency versions. Similarly, a successful local test does not prove mobile background reliability, Kafka durability, Wi-Fi behaviour, or hardware-sensor accuracy.

The difference between a testable assertion and an assumption is important in this project. For example, the scheduler can be tested with a report that declares 4096 MB of RAM, but that does not turn the reported number into an actual measurement from Android. The report therefore treats simulated inputs as controlled demonstration data rather than as device benchmarks.

## 5.5 Evidence Collection Method

A strong demonstration should collect evidence as it runs instead of relying on memory afterwards. For each scenario, the reviewer should record the configuration values, connected workers, eligibility reasons, relevant timestamps, selected executor, final result, and any fallback. Screenshots should include visible labels for simulated values and, where appropriate, a redacted local address. If performance is measured, the number of trials and the time window should be recorded with the result.

The most useful comparison is not a single fastest task. It is the change in behaviour when an input changes: for example, Phone A is eligible before a memory threshold is committed and is excluded after it; Phone B is then selected because it remains eligible. This kind of before-and-after evidence directly tests the stated design. It also prevents a reviewer from drawing a broad performance conclusion from one successful run.

## 5.6 Threats to Validity

Several factors can affect the validity of a demonstration. Wi-Fi conditions can vary between trials, browser scheduling can pause a background tab, and the device-reported values may not correspond to actual hardware availability. The phone count is small, the voter membership is fixed, and the task functions are lightweight. These factors mean that the prototype should not be used to claim general performance superiority over other edge schedulers.

The mitigation is to state the conditions of each run, repeat scenarios where possible, preserve the dashboard evidence, and separate source-level correctness from physical-device observations. The project remains useful when these limits are acknowledged: it demonstrates the control path, not a final benchmark of all edge-computing strategies.

# Chapter 6 Project Demonstration

## 6.1 Setup Procedure

The demonstrator begins from the project root in PowerShell. A Python environment is created, dependencies are installed, and the FastAPI service is started. Kafka is optional; when Docker Desktop is available, the provided Compose configuration starts a single local KRaft broker. The web application remains usable when that broker is offline.

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python run_server.py
```

The laptop dashboard is opened at `http://127.0.0.1:8000`. The demonstrator then identifies the laptop's Wi-Fi IPv4 address and opens `http://<LAPTOP-IP>:8000/edge` on each phone. Both phones must be connected to the same reachable Wi-Fi network or hotspot. If the pages do not connect, the relevant check is TCP and WebSocket reachability on port 8000, not merely a successful ping.

## 6.2 Demonstration Sequence

1. Start the coordinator and, if required, start the optional local Kafka broker.
2. Open the laptop dashboard and connect both phone worker pages.
3. Confirm that names, online status, resource reports, voter roles, quorum state, and Kafka status are visible.
4. Change a phone's demo RAM, simulated battery, or accepted-operation set, then apply the profile.
5. Set minimum memory, CPU, and battery values on the dashboard and wait for the constraint command to be majority committed.
6. Check the eligibility panel. A worker below a required threshold should be excluded from work; it may remain a voter witness where applicable.
7. Generate demo readings. A threshold violation should produce an anomaly proposal, while a suitable tenth sample should produce a statistics proposal.
8. Observe the commit, worker selection, task acknowledgement, result or fallback, and event-history updates.
9. Switch between resource-aware and round-robin scheduling only when two eligible workers are available, then compare the selected worker and explanation.
10. If Kafka is running, observe topic activity. Stop the broker only in a controlled demonstration to show offline status and bounded in-memory buffering.

## 6.3 Optional Serial Demonstration

The optional Arduino path uses `arduino/raecf_sensor.ino` at 115200 baud and outputs newline-delimited JSON. Serial reading is disabled unless the corresponding environment configuration is set. The Arduino Serial Monitor must be closed while the server owns the port. At this stage the sketch generates synthetic values and can emit an anomaly test through its defined command path. Connecting the board does not by itself establish that the project is reading physical temperature, vibration, or current values.

## 6.4 Recommended Demonstration Narrative

The demonstration should be narrated as a sequence of decisions rather than a list of screens. It can begin with the dashboard showing two connected phones and their current profiles. Next, the demonstrator changes one phone's RAM or battery value and explains that it is a labelled demonstration input. A minimum requirement is then committed through the voter group. The key observation is not merely that the dashboard changes colour or text; it is that the previously suitable phone now carries a concrete exclusion reason.

After the constraints are visible, a reading can be generated. The audience should see the reading arrive, the automatic policy choose whether to propose analysis, the quorum status, the committed command, and the selected worker. If the selected worker returns a result, the result should be connected back to the original reading and task type. If a fallback occurs, that is also a valid demonstration outcome when its reason is visible. Presenting the flow in this order makes the project easier to assess and avoids overstating what a single screenshot proves.

# Chapter 7 Result and Discussion

## 7.1 Current Implementation Status

The current codebase implements the complete software path required for a controlled demonstration. A FastAPI application hosts dashboard and phone pages; workers can register, send heartbeats, and publish resource reports. The scheduler contains both eligibility and selection logic. Browser clients implement the bounded task set. The voter relay, browser peer state, SQLite history, optional Kafka integration, and optional serial reader are represented as separate modules.

**Table 7.1: Current implementation status**

| Area | Status supported by the project materials | Interpretation |
|---|---|---|
| Web coordinator and dashboard | Implemented | The laptop can host the main web interface and state broadcasts. |
| Browser workers | Implemented | Up to two phone browser workers can register and report state. |
| Resource-aware and round-robin selection | Implemented | Selection is based on explicit eligibility plus the chosen policy. |
| Bounded task execution and fallback | Implemented | Statistics, filter, and anomaly operations have browser and laptop paths. |
| Fixed voter coordination | Implemented as an educational prototype | A three-member voter group uses majority commitment for commands. |
| SQLite history | Implemented | History is local to the laptop and not replicated. |
| Kafka event stream | Optional implementation | It depends on a local broker and is not a high-availability cluster. |
| Serial input | Optional implementation | The current Arduino sketch supplies synthetic, not physical, readings. |

## 7.2 Discussion

The most useful outcome of the project is the way it connects separate decisions in one visible workflow. A reading is not merely displayed; it can produce a policy proposal. A proposal is not merely accepted by the server; it waits for the configured majority. A committed task is not sent blindly to a phone; the scheduler first checks resource and capability conditions. Finally, the dashboard lets a reviewer trace the decision through to a result or a fallback.

The eligibility-first design is especially important. It avoids a common interpretation error in heuristic scheduling: a numerical score should not override a hard requirement. A phone with an attractive CPU count but missing a required operation must remain ineligible. Likewise, an unknown battery state cannot meet a positive battery requirement. This behaviour makes the demonstration easier to explain and prevents the score from becoming a misleading single indicator.

The project also makes its central dependency visible. Although browser peers store voter state and exchange protocol messages, the laptop is the relay and task-execution host. If that laptop process or its network path fails, the browsers cannot make progress through the current relay. This is a deliberate simplification for the prototype, not an attempt to provide a fault-tolerant service. The same caution applies to the single Kafka broker and local SQLite database.

## 7.3 Measurements to Record

No numerical performance claim is made here because live experiments on the target phones, network, and optional hardware have not been supplied. The following table is the appropriate place to enter values after a repeatable demonstration. Recording evidence with each metric is more useful than filling the table with assumed values.

**Table 7.2: Metrics to be recorded during demonstration**

| Metric | Recorded value | Method / evidence |
|---|---|---|
| Phone registration success rate | [To be measured] | Successful phone connections divided by attempts. |
| Median resource-report RTT | [To be measured] | Dashboard values over a stated observation window. |
| Resource-aware selections | [To be measured] | Count tasks and compare score ordering among eligible workers. |
| Task completion time by operation | [To be measured] | Record operation, sample size, executor, and start/end timestamps. |
| Laptop fallback rate | [To be measured] | Fallback tasks divided by total attempted tasks. |
| Proposal-to-commit latency | [To be measured] | Repeated timestamped quorum trials. |
| Kafka event delivery | [To be measured] | Broker state, topic, record count, and offset evidence. |
| Serial-reading integrity | [To be measured] | Only after serial setup; count malformed or missing sequences. |

## 7.4 Limitations

Several limitations should remain visible in the final presentation. First, demo RAM is operator-controlled rather than a direct Android free-memory reading. Second, the Battery Status API is not consistently available across browsers, so unknown battery state is a normal possibility. Third, mobile browsers can suspend background timers and sockets. Fourth, the resource-priority policy around leader candidacy is a custom educational extension and has not been formally verified under network partitions or stale reports.

The sensor path is also limited. The current Arduino sketch emits synthetic measurements, and the default anomaly thresholds are not calibrated safety limits. Kafka buffering during broker downtime is bounded and held in process memory, so it is not durable. Finally, the service has no authentication, authorisation, or TLS. The project should therefore be used only on a trusted LAN until those controls are designed and validated.

## 7.5 Cost Considerations

The prototype is designed to keep incremental cost low by using an existing laptop, commonly available Android phones, a local network, and open-source software. Kafka is optional, and the core application does not require a paid cloud service. The Arduino board and USB cable are optional demonstration additions rather than mandatory parts of the architecture.

No purchase-price total is claimed in this report because the actual devices and their ownership are not specified. A final cost table should use documented procurement values if a formal budget is required. It should distinguish equipment already available to the student from newly purchased hardware, and should keep recurring costs such as cloud hosting separate from the local prototype's one-time hardware cost.

## 7.6 Future Scope

The next technical priority is replacing simulated telemetry with verified measurements. A native mobile agent or secure device-side service could report resource data more reliably than a browser. The sensor path could then be extended with real sensors, calibration procedures, uncertainty notes, and fault states. Once genuine measurements are available, the scheduler can be evaluated against repeated workloads using completion latency, energy use, error rate, and fallback frequency.

The second priority is resilience and security. A production-oriented version would need authenticated device enrolment, TLS, authorisation, rate limiting, safer membership management, and replicated coordinator state. The custom resource-priority policy should also be tested under stale reports, delays, partitions, and competing elections before it is used beyond an educational setting. These are substantial extensions, but the current module boundaries make them realistic next steps rather than a complete redesign.

# Chapter 8 Conclusion

RAECF demonstrates a complete local edge-processing path using accessible devices: readings are accepted, resource reports are examined, workers are filtered and ranked, automatic commands are committed through a majority-based voter group, safe tasks are executed on a phone or on the laptop fallback, and the result is shown through a dashboard and local history. The project is useful because it makes the decision process visible. It gives a reviewer more than a final success message; it shows why a worker was eligible, which voter was leading, whether quorum existed, and where the work actually ran.

The framework should be understood as a browser-based educational prototype. Its strengths are transparency, a bounded task model, and a practical local setup. Its constraints are equally important: simulated memory, browser-dependent battery state, synthetic sensor input, a central laptop relay, fixed voter membership, local persistence, a single optional Kafka broker, and no production security layer. Future work should replace simulated data with validated measurements, collect quantitative results under repeatable workloads, test fault scenarios, secure the communication path, and redesign the backend for greater availability. Those steps would build on the present architecture without obscuring what the current version has and has not established.

# Chapter 9 References

[1] M. Satyanarayanan, “The emergence of edge computing,” *Computer*, vol. 50, no. 1, pp. 30-39, 2017, doi: 10.1109/MC.2017.9.

[2] W. Shi, J. Cao, Q. Zhang, Y. Li, and L. Xu, “Edge computing: Vision and challenges,” *IEEE Internet of Things Journal*, vol. 3, no. 5, pp. 637-646, 2016, doi: 10.1109/JIOT.2016.2579198.

[3] D. Ongaro and J. Ousterhout, “In search of an understandable consensus algorithm,” in *Proceedings of the 2014 USENIX Annual Technical Conference*, 2014, pp. 305-319. [Online]. Available: https://raft.github.io/raft.pdf

[4] Apache Software Foundation, “Apache Kafka documentation: Introduction,” 2026. [Online]. Available: https://kafka.apache.org/documentation/

[5] I. Fette and A. Melnikov, “The WebSocket Protocol,” RFC 6455, Dec. 2011, doi: 10.17487/RFC6455.

[6] FastAPI, “WebSockets,” documentation, 2026. [Online]. Available: https://fastapi.tiangolo.com/advanced/websockets/

[7] SQLite Consortium, “About SQLite,” 2026. [Online]. Available: https://www.sqlite.org/about.html

[8] Pydantic, “Pydantic documentation,” 2026. [Online]. Available: https://docs.pydantic.dev/

[9] Docker Inc., “Docker Compose documentation,” 2026. [Online]. Available: https://docs.docker.com/compose/

[10] P. Mach and Z. Becvar, “Mobile edge computing: A survey on architecture and computation offloading,” *IEEE Communications Surveys and Tutorials*, vol. 19, no. 3, pp. 1628-1656, 2017, doi: 10.1109/COMST.2017.2682318.

# Appendix A Sample Code

## A.1 Worker-Selection Pseudocode

```text
function chooseWorker(task, workers, requirements, policy):
    eligible = []

    for worker in workers:
        if worker is offline or stale:
            continue
        if task.operation not in worker.capabilities:
            continue
        if worker.cpu_cores is missing:
            continue
        if worker.battery_percent equals 0:
            continue
        if requirements.minimum_ram_mb > 0 and worker.ram_mb is missing:
            continue
        if requirements.minimum_battery_percent > 0 and worker.battery_percent is missing:
            continue
        if worker has a known value below any configured minimum:
            continue
        eligible.append(worker)

    if eligible is empty:
        return laptopFallback(task, reason = "no eligible phone worker")

    if policy is round_robin:
        return nextWorkerInRotation(eligible)

    return workerWithHighestResourceScore(eligible)
```

## A.2 Automatic-Policy Pseudocode

```text
onReading(reading):
    add reading to rollingSamples, keeping at most 100 samples

    if automaticMode is disabled or this peer is not the leader:
        return
    if quorum is not available:
        return

    if reading is anomalous:
        propose("anomaly", recentSamples)
    else if reading.sequence modulo 10 equals 0:
        propose("statistics", recentSamples)
```

## A.3 Source-Code Map

| Path | Purpose |
|---|---|
| `run_server.py` | Starts the Uvicorn/FastAPI application. |
| `server/app.py` | Application lifecycle, APIs, WebSockets, ingestion, and broadcasts. |
| `server/models.py` | Validated request and WebSocket message models. |
| `server/registry.py` | Connected-worker records and public node snapshots. |
| `server/scheduler.py` | Eligibility checks, resource score, and selection policy. |
| `server/task_manager.py` | Task lifecycle, retry, result, and fallback handling. |
| `server/raft_relay.py` | Fixed-member relay and commit acknowledgement aggregation. |
| `server/kafka_bus.py` | Kafka producer/consumer and bounded offline queue. |
| `server/database.py` | SQLite tables and persistence methods. |
| `server/data_ingestion.py` | Reading validation, normalisation, and anomaly flags. |
| `server/serial_reader.py` | Optional serial JSON reader and reconnection path. |
| `edge/edge.js` | Phone worker registration, profile, reports, and task execution. |
| `edge/raft.js` | Browser voter protocol and automatic policy. |
| `dashboard/dashboard.js` | Dashboard state and live visual rendering. |
| `arduino/raecf_sensor.ino` | Synthetic serial JSON sketch for the optional Arduino path. |
