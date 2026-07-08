# EdgeRaft: Resource-Constrained Raft Consensus over Apache Kafka

> A novel Raft consensus protocol designed for resource-constrained IoT edge devices by leveraging **Apache Kafka** as an external event backbone instead of maintaining replicated logs on every node.

![Status](https://img.shields.io/badge/Status-Research%20%26%20Prototype-blue)
![Python](https://img.shields.io/badge/Python-3.x-yellow)
![Kafka](https://img.shields.io/badge/Apache-Kafka-black)
![License](https://img.shields.io/badge/License-Academic-green)

---

## 📖 Overview

**EdgeRaft** is a research-oriented distributed systems project that redesigns the traditional **Raft Consensus Algorithm** for battery-powered IoT devices with limited memory and intermittent connectivity.

Instead of requiring every node to maintain a replicated log, **Apache Kafka** acts as a durable shared event backbone, significantly reducing storage overhead on edge devices while preserving reliable consensus.

This project combines concepts from:

- Distributed Systems
- Apache Kafka
- IoT Edge Computing
- Fault Tolerance
- Consensus Algorithms

---

## 🚀 Motivation

Traditional Raft assumes:

- Persistent local storage
- Stable network connectivity
- Continuous heartbeats
- Always-on servers
- Sufficient RAM and storage

These assumptions don't hold for IoT devices, which often have:

- 64–512 KB RAM
- Battery limitations
- Deep sleep cycles
- Intermittent connectivity
- Limited flash storage

EdgeRaft addresses these limitations with a Kafka-backed architecture.

---

# ✨ Features

- External Kafka-based replicated log
- Resource-aware leader election
- Sleep-aware logical leader leases
- Witness nodes for lightweight quorum participation
- Reduced RAM and storage requirements
- Better support for battery-powered IoT devices
- Fault-tolerant distributed consensus
- Docker-based deployment
- Performance benchmarking support

---

# 🏗 System Architecture

```
                 +--------------------------------+
                 |         Apache Kafka           |
                 |--------------------------------|
                 | raft-log                       |
                 | raft-votes                     |
                 | raft-heartbeat                 |
                 | raft-state                     |
                 +---------------+----------------+
                                 |
        -------------------------------------------------------
        |                     |                      |
+----------------+   +----------------+   +----------------+
| Virtual Node 1 |   | Virtual Node 2 |   | Witness Node   |
| Leader         |   | Follower       |   | Vote Only      |
| Battery 90%    |   | Battery 60%    |   | Battery 15%    |
+----------------+   +----------------+   +----------------+
```

---

# 💡 Core Innovations

## 1. Kafka as External Log Storage

Instead of storing replicated logs on every node:

- Kafka stores all consensus logs
- Nodes publish and consume events
- Eliminates local log replication
- Reduces storage overhead

---

## 2. Sleep-Aware Logical Lease

Leader leases are measured using **Kafka offsets** rather than wall-clock time.

### Benefits

- No false elections after device sleep
- Supports duty-cycled IoT devices
- Better leader stability
- Reduced election storms

---

## 3. Resource-Aware Leader Election

Nodes evaluate available resources before contesting elections.

Election considers:

- Battery percentage
- Available RAM

Nodes below predefined thresholds cannot become leaders.

---

## 4. Witness Nodes

Witness nodes:

- Vote during elections
- Count toward quorum
- Never store replicated logs
- Consume minimal memory

This enables extremely lightweight IoT devices to participate in consensus.

---

# 📂 Kafka Topics

| Topic | Purpose |
|--------|---------|
| `raft-log` | Replicated log entries |
| `raft-votes` | Leader election requests |
| `raft-heartbeat` | Leader heartbeat messages |
| `raft-state` | Recovery and synchronization |

---

# 🛠 Tech Stack

- Python (asyncio)
- Apache Kafka
- confluent-kafka-python
- Docker Compose
- Prometheus
- Grafana
- pytest

---

# 📊 Planned Experiments

- Leader failure recovery
- Network partition testing
- Node sleep/wakeup simulation
- Battery-aware leader election
- Witness node evaluation
- Consensus convergence benchmarking

Metrics include:

- Leader election latency
- Consensus convergence time
- Number of elections
- Recovery latency
- Memory consumption
- CPU utilization

---

# 📈 Advantages

- Lower memory usage
- Reduced storage requirements
- Better battery efficiency
- Sleep-friendly consensus
- Simplified recovery
- Highly scalable
- IoT optimized
- Kafka-backed durability

---

# 📚 Learning Objectives

This project explores concepts including:

- Distributed Systems
- Raft Consensus Algorithm
- Apache Kafka
- Event Streaming
- CAP Theorem
- Fault Tolerance
- IoT Networking
- Distributed State Machines

---

# 🚧 Roadmap

- [ ] Build basic Raft simulator
- [ ] Integrate Apache Kafka
- [ ] Implement Kafka-backed log
- [ ] Resource-aware elections
- [ ] Sleep-aware leases
- [ ] Witness node implementation
- [ ] Docker deployment
- [ ] Performance benchmarking
- [ ] Research paper
- [ ] Patent filing exploration

---

# 📌 Project Status

**Current Phase:** Research & Prototype Development

Future milestones:

- Prototype Implementation
- Experimental Evaluation
- Benchmarking
- Research Publication
- Patent Assessment

---

# 👨‍💻 Author

**Viswendra Choudary Amineni**

B.Tech Computer Science & Engineering

VIT University

---

# 📄 License

This project is currently intended for **academic research and experimental purposes**.

License details will be added upon public release.

---

## ⭐ Support

If you find this project interesting, consider giving it a **⭐ Star** and following its development.
