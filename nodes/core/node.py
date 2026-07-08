"""
core/node.py
────────────
EdgeRaft Node — a resource-aware Raft consensus node designed for
IoT edge environments where nodes may have constrained batteries,
limited RAM, and intermittent network connectivity (sleep cycles).

Novel contributions over standard Raft
───────────────────────────────────────
1. Resource-Budget Candidacy Suppression
   Nodes below configurable battery/RAM thresholds suppress their own
   candidacy, preventing dying or constrained devices from destabilising
   the cluster.

2. Resource-Weighted Election Timeout
   Election timeouts are inversely proportional to a node's composite
   resource score (battery% × RAM-KB). High-resource nodes time out
   faster, giving them a systematic advantage in leader elections without
   requiring a separate negotiation round.

3. Sleep-Aware Logical Lease (Kafka-offset-based)
   Instead of wall-clock timers (which expire while a node sleeps),
   EdgeRaft uses monotonically increasing Kafka offsets as a logical
   clock. A follower that wakes after a sleep period catches up on
   missed offsets; if the offset-delta is within the lease window the
   node does not trigger a spurious election.

4. Full Raft Log Replication
   Leaders track per-follower next_index / match_index and replicate
   log entries via AppendEntries. Followers perform the standard
   consistency check (prevLogIndex / prevLogTerm) before accepting
   entries. The leader advances commit_index once a majority of
   match_index values reach a new entry's index.

5. IoT State Machine
   Committed log entries are applied to an in-memory key-value store
   keyed by device ID — a natural fit for IoT sensor readings or
   configuration updates.
"""

import asyncio
import random
import logging

from core.log_entry import LogEntry
from core.metrics import METRICS


class NodeState:
    FOLLOWER  = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER    = "LEADER"


class Node:
    def __init__(self, node_id: str, network, battery_pct: int = 100, ram_available_kb: int = 1024):
        self.node_id          = node_id
        self.network          = network
        self.battery_pct      = battery_pct
        self.ram_available_kb = ram_available_kb

        # ── Raft persistent state ─────────────────────────────────────────
        self.state        = NodeState.FOLLOWER
        self.current_term = 0
        self.voted_for    = None

        # ── Raft log ──────────────────────────────────────────────────────
        self.log: list[LogEntry] = []
        self.commit_index: int   = -1  # highest committed log index
        self.last_applied: int   = -1  # highest applied to state machine

        # ── Leader volatile state (re-initialised each term) ──────────────
        self.next_index:  dict[str, int] = {}  # peer → next idx to send
        self.match_index: dict[str, int] = {}  # peer → highest replicated idx

        # ── IoT state machine (device → latest payload) ───────────────────
        self.state_machine: dict = {}

        # ── Async tasks ───────────────────────────────────────────────────
        self.election_timeout_task = None
        self.heartbeat_task        = None
        self.votes_received        = 0
        self.running               = False

        self.logger = logging.getLogger(f"Node-{self.node_id}")

        # ── EdgeRaft resource thresholds ──────────────────────────────────
        self.CANDIDATE_BATTERY_THRESHOLD = 20   # % min battery to run for leader
        self.CANDIDATE_RAM_THRESHOLD     = 32   # KB min RAM to run for leader

        # ── Sleep-Aware Logical Lease ─────────────────────────────────────
        self.lease_granted_at_offset = -1
        self.LEASE_OFFSET_WINDOW     = 50    # offsets of grace after sleep
        self.current_kafka_offset    = 0

        # ── Metrics ───────────────────────────────────────────────────────
        self.metrics = METRICS.get_or_create(node_id)

    # =========================================================================
    # Properties / helpers
    # =========================================================================

    @property
    def resource_score(self) -> int:
        """
        Composite resource score used for weighted leader election.
        Higher battery AND more RAM → bigger score → shorter election timeout.
        """
        return self.battery_pct * self.ram_available_kb

    def last_log_index(self) -> int:
        return len(self.log) - 1

    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def can_become_candidate(self) -> bool:
        """Resource-Budget Candidacy Suppression (EdgeRaft §3.1)."""
        if self.battery_pct < self.CANDIDATE_BATTERY_THRESHOLD:
            self.logger.warning(
                f"Candidacy suppressed — battery {self.battery_pct}% < {self.CANDIDATE_BATTERY_THRESHOLD}%"
            )
            return False
        if self.ram_available_kb < self.CANDIDATE_RAM_THRESHOLD:
            self.logger.warning(
                f"Candidacy suppressed — RAM {self.ram_available_kb}KB < {self.CANDIDATE_RAM_THRESHOLD}KB"
            )
            return False
        return True

    def is_lease_valid(self) -> bool:
        """Sleep-Aware Logical Lease check (EdgeRaft §3.2)."""
        if self.lease_granted_at_offset == -1:
            return False
        return (self.current_kafka_offset - self.lease_granted_at_offset) < self.LEASE_OFFSET_WINDOW

    def get_election_timeout(self) -> float:
        """
        Resource-Weighted Election Timeout (EdgeRaft §3.3).

        Nodes with a higher resource score receive a shorter randomised
        timeout, making them statistically more likely to start — and
        win — a leadership election.  The jitter band (±20ms) prevents
        simultaneous elections in a homogeneous cluster.

        Score range  |  Timeout centre
        ─────────────┼────────────────
        max (102 400) |  150 ms (base_min)
        mid ( 51 200) |  250 ms
        min (     0 ) |  350 ms (base_max)
        """
        base_min, base_max = 0.15, 0.35
        max_score  = 100 * 1024           # reference maximum
        normalized = min(self.resource_score / max_score, 1.0)
        center     = base_max - normalized * (base_max - base_min)
        jitter     = random.uniform(-0.02, 0.02)
        return max(base_min, center + jitter)

    # =========================================================================
    # Lifecycle
    # =========================================================================

    async def start(self):
        self.running = True
        self.reset_election_timeout()

    async def stop(self):
        self.running = False
        if self.election_timeout_task:
            self.election_timeout_task.cancel()
        if self.heartbeat_task:
            self.heartbeat_task.cancel()

    def reset_election_timeout(self):
        if self.election_timeout_task:
            self.election_timeout_task.cancel()
        if self.state in (NodeState.FOLLOWER, NodeState.CANDIDATE):
            timeout = self.get_election_timeout()
            self.election_timeout_task = asyncio.create_task(
                self._election_timeout(timeout)
            )

    async def _election_timeout(self, timeout: float):
        try:
            await asyncio.sleep(timeout)
            if self.running:
                if not self.is_lease_valid():
                    await self.start_election()
                else:
                    # Lease still valid — leader is alive, just reset timer
                    self.reset_election_timeout()
        except asyncio.CancelledError:
            pass

    # =========================================================================
    # Leader election
    # =========================================================================

    async def start_election(self):
        if not self.can_become_candidate():
            self.reset_election_timeout()
            return

        self.state         = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for     = self.node_id
        self.votes_received = 1

        self.metrics.elections_started += 1
        self.metrics.highest_term = max(self.metrics.highest_term, self.current_term)
        self.logger.info(f"Starting election for term {self.current_term}")
        self.reset_election_timeout()

        msg = {
            "type":          "RequestVote",
            "term":          self.current_term,
            "candidateId":   self.node_id,
            "batteryPct":    self.battery_pct,
            "ramAvailableKb": self.ram_available_kb,
            "resourceScore": self.resource_score,   # for logging / witness logic
            "lastLogIndex":  self.last_log_index(),
            "lastLogTerm":   self.last_log_term(),
        }
        await self.network.broadcast(self.node_id, msg)

    async def handle_request_vote(self, sender_id: str, msg: dict):
        candidate_id            = msg.get("candidateId")
        candidate_term          = msg.get("term")
        candidate_battery       = msg.get("batteryPct", 100)
        candidate_last_log_idx  = msg.get("lastLogIndex", -1)
        candidate_last_log_term = msg.get("lastLogTerm", 0)

        vote_granted = False

        if candidate_term >= self.current_term:
            if candidate_battery >= self.CANDIDATE_BATTERY_THRESHOLD:
                if self.voted_for is None or self.voted_for == candidate_id:
                    # ── Raft log up-to-date safety check ─────────────────
                    # A voter only grants its vote if the candidate's log is
                    # at least as up-to-date as the voter's own log.
                    my_last_term  = self.last_log_term()
                    my_last_index = self.last_log_index()
                    log_ok = (
                        candidate_last_log_term > my_last_term
                        or (candidate_last_log_term == my_last_term
                            and candidate_last_log_idx >= my_last_index)
                    )
                    if log_ok:
                        vote_granted      = True
                        self.voted_for    = candidate_id
                        self.reset_election_timeout()
                        self.metrics.votes_granted += 1
            else:
                self.logger.warning(
                    f"Rejected vote for {candidate_id} — battery {candidate_battery}% "
                    f"below threshold {self.CANDIDATE_BATTERY_THRESHOLD}%"
                )

        response = {
            "type":       "RequestVoteResponse",
            "term":       self.current_term,
            "voteGranted": vote_granted,
            "target_id":  sender_id,
        }
        await self.network.send_message(self.node_id, sender_id, response)

    async def handle_vote_response(self, sender_id: str, msg: dict):
        if self.state != NodeState.CANDIDATE:
            return
        if msg.get("voteGranted"):
            self.votes_received += 1
            majority = len(self.network.nodes) // 2 + 1
            if self.votes_received >= majority:
                await self.become_leader()

    async def become_leader(self):
        if self.state == NodeState.LEADER:
            return

        self.state = NodeState.LEADER
        self.logger.info(f"Became LEADER for term {self.current_term}")
        self.metrics.elections_won   += 1
        self.metrics.highest_term     = max(self.metrics.highest_term, self.current_term)

        # Initialise per-follower replication pointers
        next_idx = len(self.log)
        for peer_id in self.network.nodes:
            if peer_id != self.node_id:
                self.next_index[peer_id]  = next_idx
                self.match_index[peer_id] = -1
        # Leader has already replicated its own log
        self.match_index[self.node_id] = self.last_log_index()

        if self.election_timeout_task:
            self.election_timeout_task.cancel()
        self.heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    # =========================================================================
    # Log replication
    # =========================================================================

    async def append_command(self, command) -> bool:
        """
        Public API — append a new command to the replicated log.
        Only the current leader may call this.  Returns True on success.

        Example (IoT sensor reading):
            await leader.append_command({
                "device": "edge-sensor-1",
                "metric": "temperature",
                "value":  24.3
            })
        """
        if self.state != NodeState.LEADER:
            self.logger.warning("append_command called on a non-leader node")
            return False
        entry = LogEntry(
            term    = self.current_term,
            index   = len(self.log),
            command = command,
        )
        self.log.append(entry)
        self.match_index[self.node_id] = self.last_log_index()
        self.logger.info(f"[LEADER] Appended entry [{entry.index}]: {command}")
        return True

    async def _send_append_entries(self, peer_id: str):
        """Build and send an AppendEntries RPC to a single peer."""
        next_idx       = self.next_index.get(peer_id, len(self.log))
        prev_log_index = next_idx - 1
        prev_log_term  = (
            self.log[prev_log_index].term
            if 0 <= prev_log_index < len(self.log)
            else 0
        )
        entries_to_send = [e.to_dict() for e in self.log[next_idx:]]

        msg = {
            "type":         "AppendEntries",
            "term":         self.current_term,
            "leaderId":     self.node_id,
            "prevLogIndex": prev_log_index,
            "prevLogTerm":  prev_log_term,
            "entries":      entries_to_send,
            "leaderCommit": self.commit_index,
            "target_id":    peer_id,
        }
        self.metrics.heartbeats_sent += 1
        await self.network.send_message(self.node_id, peer_id, msg)

    async def _heartbeat_loop(self):
        try:
            while self.running and self.state == NodeState.LEADER:
                for peer_id in list(self.network.nodes.keys()):
                    if peer_id != self.node_id:
                        await self._send_append_entries(peer_id)

                # Advance logical clock for lease management
                self.current_kafka_offset    += 1
                self.lease_granted_at_offset  = self.current_kafka_offset
                await asyncio.sleep(0.05)   # 50 ms heartbeat interval
        except asyncio.CancelledError:
            pass

    async def handle_append_entries(self, sender_id: str, msg: dict):
        leader_term    = msg.get("term")
        prev_log_index = msg.get("prevLogIndex", -1)
        prev_log_term  = msg.get("prevLogTerm",  0)
        entries        = msg.get("entries",       [])
        leader_commit  = msg.get("leaderCommit", -1)

        if "_kafka_offset" in msg:
            self.current_kafka_offset = msg["_kafka_offset"]

        self.metrics.heartbeats_received += 1
        success     = False
        match_index = self.last_log_index()

        if leader_term < self.current_term:
            # Stale leader — reject without touching state
            pass
        else:
            if self.state == NodeState.CANDIDATE:
                self.state = NodeState.FOLLOWER
            self.current_term = leader_term
            self.reset_election_timeout()

            # ── Log consistency check ─────────────────────────────────────
            if prev_log_index == -1:
                log_ok = True   # Leader's log is empty: always consistent
            elif (prev_log_index < len(self.log)
                  and self.log[prev_log_index].term == prev_log_term):
                log_ok = True
            else:
                log_ok = False  # Gap or term conflict → reject; leader will retry

            if log_ok:
                if entries:
                    insert_at = prev_log_index + 1
                    # Truncate any conflicting suffix
                    if insert_at < len(self.log):
                        self.log = self.log[:insert_at]
                    for e_dict in entries:
                        self.log.append(LogEntry.from_dict(e_dict))

                if leader_commit > self.commit_index:
                    self.commit_index = min(leader_commit, self.last_log_index())
                    self._apply_committed_entries()

                if "_kafka_offset" in msg:
                    self.lease_granted_at_offset = msg["_kafka_offset"]

                success     = True
                match_index = self.last_log_index()

        response = {
            "type":       "AppendEntriesResponse",
            "term":       self.current_term,
            "success":    success,
            "matchIndex": match_index,
            "target_id":  sender_id,
        }
        await self.network.send_message(self.node_id, sender_id, response)

    async def handle_append_entries_response(self, sender_id: str, msg: dict):
        if self.state != NodeState.LEADER:
            return

        response_term = msg.get("term", 0)
        if response_term > self.current_term:
            # Discovered a newer term — step down immediately
            self.current_term = response_term
            self.state        = NodeState.FOLLOWER
            self.voted_for    = None
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
                self.heartbeat_task = None
            self.reset_election_timeout()
            return

        success     = msg.get("success", False)
        match_index = msg.get("matchIndex", -1)

        if success:
            self.match_index[sender_id] = match_index
            self.next_index[sender_id]  = match_index + 1
            self._advance_commit_index()
        else:
            # Log inconsistency: back off and let next heartbeat retry
            self.next_index[sender_id] = max(0, self.next_index.get(sender_id, 0) - 1)

    def _advance_commit_index(self):
        """
        Leader rule: advance commit_index to the highest N such that:
          • N > commit_index
          • log[N].term == current_term   (only commit own-term entries)
          • a majority of match_index[peer] >= N
        """
        n_nodes  = len(self.network.nodes)
        majority = n_nodes // 2 + 1

        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n].term != self.current_term:
                continue
            count = sum(1 for idx in self.match_index.values() if idx >= n)
            if count >= majority:
                if n > self.commit_index:
                    self.commit_index = n
                    self._apply_committed_entries()
                break

    def _apply_committed_entries(self):
        """Drive committed entries through the state machine in order."""
        while self.last_applied < self.commit_index:
            next_idx = self.last_applied + 1
            if next_idx >= len(self.log):
                break  # Safety guard — log not yet received
            self.last_applied = next_idx
            entry = self.log[self.last_applied]
            self._apply_entry(entry)
            self.metrics.log_entries_committed += 1

    def _apply_entry(self, entry: LogEntry):
        """Apply a committed log entry to the IoT key-value state machine."""
        cmd = entry.command
        if isinstance(cmd, dict):
            device = cmd.get("device", "unknown")
            self.state_machine[device] = cmd
            self.logger.info(f"  ✓ Applied [{entry.index}] → {cmd}")

    # =========================================================================
    # Message dispatch
    # =========================================================================

    async def handle_message(self, sender_id: str, msg: dict):
        if not self.running:
            return

        msg_type = msg.get("type")
        term     = msg.get("term", 0)

        # Honour target routing (used by direct send_message calls)
        target_id = msg.get("target_id")
        if target_id and target_id != self.node_id:
            return

        if "_kafka_offset" in msg:
            self.current_kafka_offset = msg["_kafka_offset"]

        self.metrics.messages_received += 1

        # Step down on discovery of a higher term
        if term > self.current_term:
            self.current_term = term
            self.state        = NodeState.FOLLOWER
            self.voted_for    = None
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
                self.heartbeat_task = None
            self.reset_election_timeout()

        if msg_type == "RequestVote":
            await self.handle_request_vote(sender_id, msg)
        elif msg_type == "RequestVoteResponse":
            await self.handle_vote_response(sender_id, msg)
        elif msg_type == "AppendEntries":
            await self.handle_append_entries(sender_id, msg)
        elif msg_type == "AppendEntriesResponse":
            await self.handle_append_entries_response(sender_id, msg)
