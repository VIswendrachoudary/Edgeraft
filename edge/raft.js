/* Browser-side Raft peer. RPC is relayed by the laptop; protocol state lives on each voter. */
(function (root) {
  const MEMBERS = ["laptop", "phone-a", "phone-b"];

  class RaftPeer {
    constructor(options) {
      this.peerId = options.peerId;
      this.clientId = options.clientId || null;
      this.displayName = options.displayName || this.peerId;
      this.members = [...(options.members || MEMBERS)];
      this.transport = options.transport;
      this.onState = options.onState || (() => {});
      this.onCommit = options.onCommit || (() => {});
      this.storage = options.storage || root.localStorage;
      this.storageKey = `raecf-raft-${this.peerId}`;
      this.electionMinMs = options.electionMinMs || 1800;
      this.electionMaxMs = options.electionMaxMs || 3200;
      this.heartbeatMs = options.heartbeatMs || 700;
      this.onlineMembers = new Set([this.peerId]);
      this.role = "follower";
      this.currentTerm = 0;
      this.votedFor = null;
      this.log = [];
      this.commitIndex = -1;
      this.lastApplied = -1;
      this.leaderId = null;
      this.votes = new Set();
      this.electionVotes = 0;
      this.requirements = { min_memory_mb: 0, min_cpu_cores: 0, min_battery_pct: 0 };
      this.resources = this.peerId === "laptop" ? { coordinator: true } : null;
      this.nextIndex = new Map();
      this.matchIndex = new Map();
      this.electionTimer = null;
      this.heartbeatTimer = null;
      this.running = false;
      this._restore();
    }

    _restore() {
      try {
        const saved = JSON.parse(this.storage?.getItem(this.storageKey) || "null");
        if (!saved) return;
        this.currentTerm = Number(saved.currentTerm) || 0;
        this.votedFor = saved.votedFor || null;
        this.log = Array.isArray(saved.log) ? saved.log : [];
        this.commitIndex = Number.isInteger(saved.commitIndex) ? saved.commitIndex : -1;
        this.lastApplied = Number.isInteger(saved.lastApplied) ? saved.lastApplied : -1;
        this.electionVotes = Number(saved.electionVotes) || 0;
      } catch { /* Start from empty state if local storage is unavailable or corrupt. */ }
    }

    _persist() {
      try {
        this.storage?.setItem(this.storageKey, JSON.stringify({ currentTerm: this.currentTerm,
          votedFor: this.votedFor, log: this.log.slice(-1000), commitIndex: this.commitIndex,
          lastApplied: this.lastApplied, electionVotes: this.electionVotes }));
      } catch { /* Storage quota failures do not change the live protocol state. */ }
    }

    public() {
      const quorum = Math.floor(this.members.length / 2) + 1;
      return { peer_id: this.peerId, client_id: this.clientId, display_name: this.displayName, role: this.role, term: this.currentTerm,
        leader_id: this.leaderId, log_length: this.log.length, commit_index: this.commitIndex,
        last_log_term: this.log.length ? this.log[this.log.length - 1].term : 0,
        last_applied: this.lastApplied, votes: [...this.votes], election_votes: this.role === "candidate" ? this.votes.size : this.electionVotes,
        online_members: [...this.onlineMembers],
        resources: this.resources,
        candidate_score: this._resourceScore(this.resources),
        participation_role: this.peerId === "laptop" ? "coordinator" :
          (this._candidateEligibility(this.peerId, this.resources).eligible ? "eligible voter" : "witness"),
        leader_eligibility: this._candidateEligibility(this.peerId, this.resources),
        quorum, has_quorum: this.onlineMembers.size >= quorum,
        committed: this.log.slice(Math.max(0, this.commitIndex - 9), this.commitIndex + 1).map((entry, offset) => ({
          index: Math.max(0, this.commitIndex - 9) + offset, term: entry.term,
          entry_id: entry.entry_id, command: entry.command
        })) };
    }

    _changed() { this._persist(); this.onState(this.public()); }

    start() {
      if (this.running) return;
      this.running = true;
      this._resetElectionTimer();
      this._sendRecoveredCommitAcks();
      this._changed();
    }

    stop() {
      this.running = false;
      clearTimeout(this.electionTimer);
      clearInterval(this.heartbeatTimer);
      this.role = "follower";
      this._changed();
    }

    setOnlineMembers(members) {
      const nextMembers = new Set([this.peerId, ...(members || []).filter((id) => this.members.includes(id))]);
      if (nextMembers.size === this.onlineMembers.size && [...nextMembers].every((id) => this.onlineMembers.has(id))) return;
      this.onlineMembers = nextMembers;
      this._changed();
    }

    setPeerStates(peers, onlineMembers) {
      this.peerStates = new Map((peers || []).map((peer) => [peer.peer_id, peer]));
      if (onlineMembers) this.setOnlineMembers(onlineMembers);
      this._reconcilePreferredCandidate();
    }

    setPeerResource(clientId, resources, score, displayName) {
      if (!clientId || !this.peerStates) return;
      for (const [peerId, peer] of this.peerStates) {
        if (peer.client_id !== clientId) continue;
        this.peerStates.set(peerId, { ...peer, resources: { ...(resources || {}) },
          candidate_score: Number.isFinite(score) ? score : this._resourceScore(resources),
          display_name: displayName || peer.display_name });
        this._reconcilePreferredCandidate();
        return;
      }
    }

    _reconcilePreferredCandidate() {
      if (!this.running) return;
      const preferred = this._preferredCandidate();
      if ((this.role === "leader" || this.role === "candidate") && preferred !== this.peerId) {
        this._becomeFollower(this.currentTerm, null);
        return;
      }
      const leader = [...this.peerStates.values()].find((peer) => peer.role === "leader" && this.onlineMembers.has(peer.peer_id));
      if (preferred === this.peerId && this.role === "follower" &&
          (!leader || leader.peer_id !== this.peerId && this._peerScore(leader) < this._peerScore(this.public()))) {
        clearTimeout(this.electionTimer);
        this.electionTimer = setTimeout(() => this._startElection(), 100);
      }
    }

    setRequirements(requirements) {
      this.requirements = { min_memory_mb: 0, min_cpu_cores: 0, min_battery_pct: 0, ...(requirements || {}) };
      if ((this.role === "leader" || this.role === "candidate") && !this._candidateEligibility(this.peerId, this.resources).eligible) {
        this._becomeFollower(this.currentTerm, null);
      } else { this._changed(); this._reconcilePreferredCandidate(); }
    }

    setResources(resources) {
      this.resources = resources ? { ...resources } : null;
      const eligibility = this._candidateEligibility(this.peerId, this.resources);
      if ((this.role === "leader" || this.role === "candidate") && !eligibility.eligible) {
        this._becomeFollower(this.currentTerm, null);
      } else { this._changed(); this._reconcilePreferredCandidate(); }
    }

    _candidateEligibility(peerId, resources) {
      if (peerId === "laptop") return { eligible: true, reason: "Laptop coordinator candidate" };
      if (!resources) return { eligible: false, reason: "Waiting for this phone's resource report" };
      const cpu = resources.cpu_cores;
      const ram = resources.memory_mb;
      const battery = resources.battery_pct;
      if (cpu == null || cpu < (this.requirements.min_cpu_cores || 0)) return { eligible: false, reason: `CPU cores ${cpu ?? "unknown"} below leader minimum ${this.requirements.min_cpu_cores || 0}` };
      if ((this.requirements.min_memory_mb || 0) > 0 && (ram == null || ram < this.requirements.min_memory_mb)) return { eligible: false, reason: `RAM ${ram ?? "unknown"} MB below leader minimum ${this.requirements.min_memory_mb} MB` };
      if ((this.requirements.min_battery_pct || 0) > 0 && (battery == null || battery < this.requirements.min_battery_pct)) return { eligible: false, reason: `Battery ${battery ?? "unknown"}% below leader minimum ${this.requirements.min_battery_pct}%` };
      if (battery === 0) return { eligible: false, reason: "Battery is 0%; phone cannot lead" };
      return { eligible: true, reason: "Meets committed leader resource limits" };
    }

    _resourceScore(resources) {
      if (this.peerId === "laptop" && resources?.coordinator) return 0;
      if (!resources || !Number.isFinite(resources.cpu_cores)) return 0;
      const assigned = Number.isFinite(resources.assigned_tasks) ? resources.assigned_tasks : 0;
      const active = Math.max(Number.isFinite(resources.active_tasks) ? resources.active_tasks : 0, assigned);
      const rtt = resources.rtt_ms;
      const battery = resources.battery_pct;
      const latencyFactor = Number.isFinite(rtt) ? 1 / (1 + rtt / 100) : 0;
      const batteryFactor = battery == null || resources.battery_charging ? 1 : 0.5 + battery / 200;
      const memoryFactor = Number.isFinite(resources.memory_mb)
        ? Math.max(0.25, Math.min(resources.memory_mb / 1024, 8)) : 1;
      return (resources.cpu_cores / (1 + active + assigned)) * latencyFactor * batteryFactor * memoryFactor;
    }

    _peerScore(peer) {
      return Number.isFinite(peer?.candidate_score) ? peer.candidate_score : this._resourceScore(peer?.resources);
    }

    _preferredCandidate(candidateOverride = null) {
      const candidates = [];
      const onlineLogs = [];
      for (const peerId of this.members) {
        if (!this.onlineMembers.has(peerId)) continue;
        const state = peerId === this.peerId ? this.public() :
          candidateOverride?.peer_id === peerId ? { ...this.peerStates?.get(peerId), ...candidateOverride } : this.peerStates?.get(peerId);
        if (state?.log_length != null) onlineLogs.push({
          lastIndex: state.log_length - 1, lastTerm: state.last_log_term ?? 0
        });
        const resources = state?.resources;
        if (!state && peerId !== "laptop") continue;
        if (!this._candidateEligibility(peerId, resources).eligible) continue;
        const lastIndex = state?.log_length == null ? -1 : state.log_length - 1;
        const lastTerm = state?.last_log_term ?? 0;
        const score = Number.isFinite(state.candidate_score) ? state.candidate_score : this._resourceScore(resources);
        candidates.push({ peer_id: peerId, score, lastIndex, lastTerm });
      }
      if (!candidates.length || !onlineLogs.length) return null;
      const mostUpToDate = onlineLogs.reduce((best, peer) =>
        peer.lastTerm > best.lastTerm || (peer.lastTerm === best.lastTerm && peer.lastIndex > best.lastIndex) ? peer : best);
      const upToDateCandidates = candidates.filter((peer) =>
        peer.lastTerm > mostUpToDate.lastTerm ||
        (peer.lastTerm === mostUpToDate.lastTerm && peer.lastIndex >= mostUpToDate.lastIndex));
      const scoreOrder = [...upToDateCandidates].sort((a, b) => b.score - a.score || a.peer_id.localeCompare(b.peer_id));
      return scoreOrder[0]?.peer_id || null;
    }

    _send(kind, fields = {}, to = null) {
      const packet = { kind, from: this.peerId, to, term: this.currentTerm, ...fields };
      this.transport({ type: "raft_message", message: packet });
      return packet;
    }

    _resetElectionTimer() {
      if (!this.running) return;
      clearTimeout(this.electionTimer);
      const spread = Math.max(1, this.electionMaxMs - this.electionMinMs);
      const delay = this.electionMinMs + Math.random() * spread;
      this.electionTimer = setTimeout(() => this._startElection(), delay);
    }

    _quorum() { return Math.floor(this.members.length / 2) + 1; }

    _becomeFollower(term, leaderId = null) {
      if (term > this.currentTerm) { this.currentTerm = term; this.votedFor = null; }
      this.role = "follower";
      this.leaderId = leaderId;
      this.votes.clear();
      clearInterval(this.heartbeatTimer);
      this._persist();
      this._resetElectionTimer();
      this._changed();
    }

    _startElection() {
      if (!this.running) return;
      const eligibility = this._candidateEligibility(this.peerId, this.resources);
      if (!eligibility.eligible) {
        this.role = "follower"; this.leaderId = null; this.votedFor = null; this.votes.clear();
        this._changed(); this._resetElectionTimer(); return;
      }
      if (this._preferredCandidate() !== this.peerId) { this._resetElectionTimer(); return; }
      this.currentTerm += 1;
      this.role = "candidate";
      this.leaderId = null;
      this.votedFor = this.peerId;
      this.votes = new Set([this.peerId]);
      this.electionVotes = 1;
      this._persist();
      this._resetElectionTimer();
      this._changed();
      const lastLogIndex = this.log.length - 1;
      const lastLogTerm = lastLogIndex >= 0 ? this.log[lastLogIndex].term : 0;
      this._send("request_vote", { candidate_id: this.peerId, last_log_index: lastLogIndex,
        last_log_term: lastLogTerm, resources: this.resources, candidate_score: this._resourceScore(this.resources) });
      if (this.votes.size >= this._quorum()) this._becomeLeader();
    }

    _becomeLeader() {
      if (!this.running || this.role !== "candidate") return;
      if (!this._candidateEligibility(this.peerId, this.resources).eligible ||
          this._preferredCandidate() !== this.peerId) return this._becomeFollower(this.currentTerm, null);
      this.role = "leader";
      this.leaderId = this.peerId;
      this.electionVotes = this.votes.size;
      this.votes.clear();
      clearTimeout(this.electionTimer);
      this.nextIndex.clear(); this.matchIndex.clear();
      for (const member of this.members) {
        this.nextIndex.set(member, this.log.length);
        this.matchIndex.set(member, member === this.peerId ? this.log.length - 1 : -1);
      }
      this._changed();
      this._replicate();
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = setInterval(() => this._replicate(), this.heartbeatMs);
    }

    propose(command) {
      if (this.role !== "leader" || !this.public().has_quorum) return null;
      const entry = { term: this.currentTerm, entry_id: `${this.peerId}-${this.currentTerm}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
        command: JSON.parse(JSON.stringify(command)) };
      this.log.push(entry);
      this.matchIndex.set(this.peerId, this.log.length - 1);
      this._persist(); this._changed(); this._replicate();
      return { ...entry, index: this.log.length - 1 };
    }

    request(command) {
      if (this.role === "leader") return this.propose(command);
      if (!this.leaderId || !this.public().has_quorum) return null;
      this._send("client_proposal", { command }, this.leaderId);
      return { forwarded: true, leader_id: this.leaderId };
    }

    _replicate() {
      if (this.role !== "leader") return;
      if (!this._candidateEligibility(this.peerId, this.resources).eligible ||
          this._preferredCandidate() !== this.peerId) return this._becomeFollower(this.currentTerm, null);
      for (const member of this.members) {
        if (member === this.peerId) continue;
        const next = Math.max(0, this.nextIndex.get(member) ?? this.log.length);
        const prev = next - 1;
        this._send("append_entries", { leader_id: this.peerId, prev_log_index: prev,
          prev_log_term: prev >= 0 ? this.log[prev]?.term ?? 0 : 0,
          entries: this.log.slice(next), leader_commit: this.commitIndex, leader_resources: this.resources,
          leader_score: this._resourceScore(this.resources) }, member);
      }
    }

    async receive(packet) {
      if (!packet || (packet.to && packet.to !== "*" && packet.to !== this.peerId)) return;
      const term = Number(packet.term) || 0;
      if (term > this.currentTerm) this._becomeFollower(term, packet.kind === "append_entries" ? packet.leader_id : null);
      switch (packet.kind) {
        case "request_vote": return this._onRequestVote(packet);
        case "vote_response": return this._onVoteResponse(packet);
        case "append_entries": return this._onAppendEntries(packet);
        case "append_response": return this._onAppendResponse(packet);
        case "client_proposal": if (this.role === "leader" && packet.command) return this.propose(packet.command); return;
        default: return;
      }
    }

    _onRequestVote(packet) {
      if (packet.term < this.currentTerm) {
        this._send("vote_response", { vote_granted: false }, packet.from); return;
      }
      const lastIndex = this.log.length - 1;
      const lastTerm = lastIndex >= 0 ? this.log[lastIndex].term : 0;
      const upToDate = packet.last_log_term > lastTerm ||
        (packet.last_log_term === lastTerm && packet.last_log_index >= lastIndex);
      const candidateEligible = this._candidateEligibility(packet.candidate_id, packet.resources).eligible;
      const preferred = this._preferredCandidate({ peer_id: packet.candidate_id, resources: packet.resources,
        candidate_score: packet.candidate_score, log_length: packet.last_log_index + 1,
        last_log_term: packet.last_log_term });
      const grant = candidateEligible && upToDate && preferred === packet.candidate_id &&
        (this.votedFor === null || this.votedFor === packet.candidate_id);
      if (grant) {
        this.votedFor = packet.candidate_id;
        this.role = "follower"; this.leaderId = null;
        clearInterval(this.heartbeatTimer);
        this._persist(); this._resetElectionTimer(); this._changed();
      }
      this._send("vote_response", { vote_granted: grant }, packet.from);
    }

    _onVoteResponse(packet) {
      if (packet.term > this.currentTerm) return this._becomeFollower(packet.term);
      if (this.role !== "candidate" || packet.term !== this.currentTerm || !packet.vote_granted) return;
      this.votes.add(packet.from);
      this.electionVotes = this.votes.size;
      this._changed();
      if (this.votes.size >= this._quorum()) this._becomeLeader();
    }

    _onAppendEntries(packet) {
      if (packet.term < this.currentTerm) {
        this._send("append_response", { success: false, match_index: this.log.length - 1,
          conflict_index: this.log.length }, packet.from); return;
      }
      const leaderEligibility = this._candidateEligibility(packet.leader_id, packet.leader_resources);
      const preferred = this._preferredCandidate({ peer_id: packet.leader_id, resources: packet.leader_resources,
        candidate_score: packet.leader_score });
      if (!leaderEligibility.eligible || preferred !== packet.leader_id) {
        if (this.leaderId === packet.leader_id) this.leaderId = null;
        this._send("append_response", { success: false, match_index: this.log.length - 1,
          conflict_index: this.log.length, rejection_reason: leaderEligibility.eligible
            ? "Another eligible voter has a higher scheduler score" : leaderEligibility.reason }, packet.from);
        this._changed();
        return;
      }
      if (this.role !== "follower" || this.leaderId !== packet.leader_id) {
        this.role = "follower"; this.leaderId = packet.leader_id;
        clearInterval(this.heartbeatTimer);
      }
      this._resetElectionTimer();
      const prev = packet.prev_log_index;
      if (prev >= 0 && (!this.log[prev] || this.log[prev].term !== packet.prev_log_term)) {
        const conflict = Math.min(prev, this.log.length);
        this._send("append_response", { success: false, match_index: this.log.length - 1,
          conflict_index: conflict }, packet.from); this._changed(); return;
      }
      const entries = Array.isArray(packet.entries) ? packet.entries : [];
      let index = prev + 1;
      for (const entry of entries) {
        if (this.log[index] && this.log[index].term !== entry.term) this.log = this.log.slice(0, index);
        if (!this.log[index]) this.log.push(entry);
        index += 1;
      }
      if (packet.leader_commit > this.commitIndex) {
        this.commitIndex = Math.min(packet.leader_commit, this.log.length - 1);
        this._applyCommitted();
      }
      this._persist(); this._changed();
      this._send("append_response", { success: true, match_index: prev + entries.length }, packet.from);
    }

    _onAppendResponse(packet) {
      if (packet.term > this.currentTerm) return this._becomeFollower(packet.term);
      if (this.role !== "leader" || packet.term !== this.currentTerm) return;
      const follower = packet.from;
      if (packet.success) {
        this.matchIndex.set(follower, packet.match_index);
        this.nextIndex.set(follower, packet.match_index + 1);
        this._advanceCommit();
      } else {
        this.nextIndex.set(follower, Math.max(0, Math.min(this.nextIndex.get(follower) - 1, packet.conflict_index ?? 0)));
        this._replicate();
      }
      this._changed();
    }

    _advanceCommit() {
      for (let index = this.log.length - 1; index > this.commitIndex; index--) {
        if (this.log[index].term !== this.currentTerm) continue;
        const replicated = [...this.members].filter((member) => (this.matchIndex.get(member) ?? -1) >= index).length;
        if (replicated >= this._quorum()) {
          this.commitIndex = index;
          this._applyCommitted();
          this._replicate();
          break;
        }
      }
    }

    _applyCommitted() {
      while (this.lastApplied < this.commitIndex) {
        this.lastApplied += 1;
        const entry = this.log[this.lastApplied];
        if (!entry) continue;
        this.transport({ type: "commit_ack", term: entry.term, index: this.lastApplied, entry });
        Promise.resolve(this.onCommit({ ...entry, index: this.lastApplied })).catch(() => {});
      }
      this._persist(); this._changed();
    }

    _sendRecoveredCommitAcks() {
      for (let index = 0; index <= this.commitIndex; index++) {
        const entry = this.log[index];
        if (entry) this.transport({ type: "commit_ack", term: entry.term, index, entry });
      }
    }
  }

  class AutoOrchestrator {
    constructor(peer, enabled = true, onDecision = () => {}) {
      this.peer = peer; this.enabled = enabled; this.onDecision = onDecision;
      this.samples = []; this.lastProposal = null; this.requirements = {};
    }

    setEnabled(value) { this.enabled = Boolean(value); }
    setRequirements(value) { this.requirements = { ...(value || {}) }; }

    async onReading(reading) {
      this.samples.push(reading);
      this.samples = this.samples.slice(-100);
      if (!this.enabled || this.peer.role !== "leader" || !this.peer.public().has_quorum) return;
      const anomaly = Boolean(reading.anomaly);
      const sequence = Number(reading.sequence);
      if (!anomaly && (!Number.isInteger(sequence) || sequence % 10 !== 0)) return;
      if (this.lastProposal === sequence) return;
      this.lastProposal = sequence;
      const command = { type: "run_task", task_type: anomaly ? "anomaly" : "statistics",
        samples: this.samples.slice(-20), requirements: this.requirements, auto: true,
        reason: anomaly ? `Automatic anomaly response: ${reading.anomaly}` : `Automatic periodic analysis at sequence ${sequence}` };
      const entry = this.peer.propose(command);
      if (entry) this.onDecision({ ...command, entry_id: entry.entry_id, term: entry.term, index: entry.index });
    }
  }

  root.RaftPeer = RaftPeer;
  root.AutoOrchestrator = AutoOrchestrator;
  if (typeof module !== "undefined" && module.exports) module.exports = { RaftPeer, AutoOrchestrator };
})(globalThis);
