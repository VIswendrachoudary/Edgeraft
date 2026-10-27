# EdgeRaft

**A resource-aware Raft consensus protocol for IoT edge environments,
built on Apache Kafka as a shared durability backbone.**

---

## Why EdgeRaft? (EdgeRaft vs Standard Raft)

Standard Raft was designed for data-centre servers — always-on machines with reliable clocks, persistent disks, and abundant RAM. IoT edge nodes violate every one of those assumptions.

| Property | Standard Raft | EdgeRaft |
|----------|--------------|----------|
| **Timekeeping** | Wall-clock (pauses during sleep) | Kafka offset (logical, monotonic) |
| **Sleep cycles** | Triggers false elections on wake | Suppressed via Logical Lease |
| **Log storage** | Every node needs a persistent disk | Delegated to Kafka (shared backbone) |
| **Constrained nodes** | No special handling | Witness nodes vote without holding log |
| **Leader selection** | First timeout wins (arbitrary) | Resource-weighted — best node wins |
| **Dying devices** | Can destabilise the cluster | Battery/RAM gate prevents candidacy |
| **Fault tolerance** | ✓ | ✓ + IoT-specific resilience |

---

## Novel Contributions

### 1. Resource-Budget Candidacy Suppression (`§3.1`)
Nodes below configurable thresholds (`battery < 20%` or `RAM < 32 KB`)
suppress their own candidacy. A dying device cannot destabilise the cluster
by triggering spurious elections.

### 2. Resource-Weighted Election Timeout (`§3.2`)
Election timeouts are inversely proportional to a node's composite
**resource score** (`battery% × RAM-KB`). The healthiest node times out
first and wins leadership without any extra negotiation round.

```
Resource score  |  Timeout centre
────────────────┼─────────────────
    102 400     |  150 ms  ← high-battery, high-RAM node
     51 200     |  250 ms
         693    |  350 ms  ← node barely above threshold
```

### 3. Sleep-Aware Logical Lease (`§3.3`)
Instead of wall-clock election timeouts (which expire while a device sleeps),
EdgeRaft uses **Kafka offsets** as a logical clock. A follower that wakes after
a sleep period checks the offset-delta against a configurable lease window.
If `current_offset − lease_granted_at < LEASE_WINDOW`, no election is triggered.

### 4. Witness Nodes (`§3.4`)
Low-storage / low-battery devices can participate as **witness nodes** —
they vote in elections and contribute to quorum without maintaining the
full replicated log. Witnesses vote for the highest-resource-score candidate.

### 5. Kafka as Shared Log Backbone (`§4`)
Rather than each node maintaining an independent disk-backed log, EdgeRaft
delegates log durability to Apache Kafka. Nodes are effectively stateless;
they recover their log by replaying Kafka topics.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        EdgeRaft Cluster                             │
│                                                                     │
│  ┌───────────────┐  ┌───────────────┐  ┌───────────────────────┐  │
│  │  node-1       │  │  node-2       │  │  witness-1            │  │
│  │  LEADER       │  │  FOLLOWER     │  │  (vote-only)          │  │
│  │  🔋 95%       │  │  🔋 60%       │  │  🔋 12%               │  │
│  │  RAM: 1024 KB │  │  RAM: 512 KB  │  │  RAM: 16 KB           │  │
│  └──────┬────────┘  └──────┬────────┘  └──────────┬────────────┘  │
│         │                  │                       │               │
│  ───────┴──────────────────┴───────────────────────┴─────────────  │
│                      Apache Kafka Backbone                          │
│      raft-heartbeat  │  raft-votes  │  raft-log  │  raft-state     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
nodes/
├── core/
│   ├── node.py          # EdgeRaft node state machine (all novel mechanisms)
│   ├── witness_node.py  # Witness variant — votes but never leads
│   ├── kafka_client.py  # Kafka network adapter
│   ├── log_entry.py     # LogEntry dataclass (term, index, command)
│   └── metrics.py       # Per-node metrics collector
├── tests/
│   └── test_scenarios.py  # 7 automated integration tests
├── scripts/
│   ├── demo.py          # Narrated live demo (no Kafka required)
│   └── setup_topics.py  # Create Kafka topics
├── simulator.py         # In-memory network (fast testing, no Kafka)
├── kafka_simulator.py   # Live simulator over real Kafka
└── docker-compose.yml   # Single-node Kafka (KRaft mode)
```

---

## Quick Start

### Option A — In-memory demo (no dependencies)

```bash
python scripts/demo.py
```

Runs all 4 novel mechanisms with coloured narrated output. No Kafka needed.

### Option B — Full test suite

```bash
python -m pytest tests/test_scenarios.py -v
```

Expected output:

```
test_scenario_1_sleep_tolerance              PASSED
test_scenario_2_low_battery_suppression     PASSED
test_scenario_3_leader_crash_reelection     PASSED
test_scenario_4_witness_quorum              PASSED
test_scenario_5_log_replication             PASSED
test_scenario_6_network_partition_no_split_brain  PASSED
test_scenario_7_resource_weighted_election  PASSED

7 passed in ~8s
```

### Option C — Live Kafka cluster

```bash
# 1. Start Kafka
docker compose up -d

# 2. Create topics (first time only)
python scripts/setup_topics.py

# 3. Run the 3-node cluster
python kafka_simulator.py

# 4. Teardown
docker compose down
```

---

## What to Point Out to Examiners

### Automated benchmarks (`python -m pytest tests/test_scenarios.py -v`)

| Test | Novel mechanism proven |
|------|----------------------|
| `test_scenario_1` | Sleeping follower does **not** trigger re-election (logical lease) |
| `test_scenario_2` | Node at 5% battery is blocked from candidacy |
| `test_scenario_3` | Leader crash → surviving nodes elect a new leader, term advances |
| `test_scenario_4` | 10-node cluster with 4 witnesses still reaches consensus |
| `test_scenario_5` | 5 IoT sensor readings replicated & committed across all 3 nodes |
| `test_scenario_6` | Minority partition (2/5 nodes) cannot form quorum — no split-brain |
| `test_scenario_7` | Highest-resource node wins every election deterministically |

### Live Kafka demo (`python kafka_simulator.py`)

1. **Three nodes connect** to the Kafka broker.
2. **Election** — nodes race with resource-weighted timeouts; one logs `Became LEADER for term X`.
3. **Heartbeats** — leader streams `AppendEntries` to `raft-heartbeat` topic with Kafka offsets.
4. **Followers** — update their logical lease; no spurious elections.
5. **Ctrl-C** — metrics summary prints: elections, terms, heartbeats, committed entries per node.

---

## Configuration Reference

| Parameter | Default | Description |
|-----------|---------|-------------|
| `CANDIDATE_BATTERY_THRESHOLD` | `20` % | Minimum battery to seek leadership |
| `CANDIDATE_RAM_THRESHOLD` | `32` KB | Minimum free RAM to seek leadership |
| `LEASE_OFFSET_WINDOW` | `50` | Max offset-delta before a wake-up election |
| Heartbeat interval | `50` ms | `_heartbeat_loop` sleep |
| Election timeout range | `150–350` ms | Resource-weighted, with ±20 ms jitter |
