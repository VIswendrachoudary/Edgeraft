const $ = (selector) => document.querySelector(selector);
let state = { nodes: [], readings: [], tasks: [], events: [] };
let socket;
let raftSocket;
let raftPeer;
let autoOrchestrator;
let raftState = null;
let kafkaState = { topic_counts: {} };
const kafkaRows = [];
let clusterRequirements = (() => { try { return { min_memory_mb: 0, min_cpu_cores: 0, min_battery_pct: 0, ...JSON.parse(localStorage.getItem("raecf-requirements") || "{}") }; } catch { return { min_memory_mb: 0, min_cpu_cores: 0, min_battery_pct: 0 }; } })();

function setStatus(text, kind) { const el = $("#server-status"); el.textContent = text; el.className = `badge ${kind}`; }
function clock() { $("#clock").textContent = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }); }
function fmt(value, digits = 1) { return typeof value === "number" && Number.isFinite(value) ? value.toFixed(digits) : "—"; }
function escapeHTML(value) { return String(value ?? "").replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]); }

function readRequirements() {
  return { min_memory_mb: Math.max(0, Number($("#min-memory").value) || 0),
    min_cpu_cores: Math.max(0, Number($("#min-cores").value) || 0),
    min_battery_pct: Math.max(0, Math.min(100, Number($("#min-battery").value) || 0)) };
}
function showRequirements(requirements) {
  clusterRequirements = { min_memory_mb: 0, min_cpu_cores: 0, min_battery_pct: 0, ...requirements };
  localStorage.setItem("raecf-requirements", JSON.stringify(clusterRequirements));
  $("#min-memory").value = clusterRequirements.min_memory_mb;
  $("#min-cores").value = clusterRequirements.min_cpu_cores;
  $("#min-battery").value = clusterRequirements.min_battery_pct;
  autoOrchestrator?.setRequirements(clusterRequirements);
  raftPeer?.setRequirements(clusterRequirements);
  if (typeof renderResources === "function") renderResources();
}

function renderNodes() {
  const online = state.nodes.filter((node) => node.status === "online");
  $("#online-count").textContent = online.length;
  $("#node-summary").textContent = state.nodes.length ? `${online.length} online · ${state.nodes.length - online.length} offline` : "Waiting for edge browsers";
  $("#node-cards").innerHTML = state.nodes.length ? state.nodes.map((node) => {
    const age = node.last_seen ? Math.max(0, Math.floor((Date.now() - Date.parse(node.last_seen)) / 1000)) : null;
    const status = node.status === "online"
      ? `${node.resources?.cpu_cores ?? "?"} logical cores · ${node.resources?.rtt_ms == null ? "RTT unknown" : `${Math.round(node.resources.rtt_ms)} ms RTT`}`
      : `${node.offline_reason || "Edge page disconnected"} · last seen ${age ?? "?"}s ago`;
    return `<div class="phone-node"><i class="node-dot ${node.status === "online" ? "" : "offline"}"></i><strong>${escapeHTML(node.display_name)}</strong><small>${escapeHTML(node.status)} · ${escapeHTML(status)}</small></div>`;
  }).join("") : `<div class="empty-node">Phone browsers appear here after registration.</div>`;

  const guidance = $("#node-guidance");
  if (online.length === 0 && state.nodes.length > 0) {
    guidance.innerHTML = `The coordinator is connected. These phones registered earlier, but their edge WebSockets closed or stopped sending heartbeats. Keep <a href="/edge">the edge page</a> open in the foreground on each phone; this dashboard page only monitors them. Android may pause browser workers when a tab is hidden or the screen locks.`;
    guidance.classList.add("visible");
  } else if (online.length === 0) {
    guidance.innerHTML = `No phone is registered yet. Open <a href="/edge">the edge page</a> on each phone and leave it open while the dashboard runs on the laptop.`;
    guidance.classList.add("visible");
  } else if (online.length < state.nodes.length) {
    guidance.innerHTML = `${state.nodes.length - online.length} phone node(s) are offline. Reopen <a href="/edge">the edge page</a> on them and keep it in the foreground.`;
    guidance.classList.add("visible");
  } else {
    guidance.textContent = "Phone worker pages are connected. Leave /edge open on each phone while tasks are running.";
    guidance.classList.add("visible");
  }
}

function getResourceScore(node) {
  if (Number.isFinite(node.scheduler_score)) return node.scheduler_score;
  const r = node.resources || {};
  if (!Number.isFinite(r.cpu_cores)) return null;
  const assigned = Number.isFinite(node.assigned_tasks) ? node.assigned_tasks : 0;
  const reportedActive = Number.isFinite(r.active_tasks) ? r.active_tasks : 0;
  const active = Math.max(reportedActive, assigned);
  const latencyFactor = Number.isFinite(r.rtt_ms) ? 1 / (1 + r.rtt_ms / 100) : 0;
  const batteryFactor = r.battery_pct == null || r.battery_charging ? 1 : 0.5 + r.battery_pct / 200;
  const memoryFactor = Number.isFinite(r.memory_mb) ? Math.max(0.25, Math.min(r.memory_mb / 1024, 8)) : 1;
  return (r.cpu_cores / (1 + active + assigned)) * latencyFactor * batteryFactor * memoryFactor;
}

function renderResources() {
  const policy = state.scheduler_policy || $("#scheduler-policy").value || "resource_aware";
  const cards = state.nodes.filter((node) => node.status === "online").map((node) => {
    const r = node.resources || {};
    const failures = [];
    if (r.cpu_cores == null) failures.push("CPU core count unknown");
    else if (r.cpu_cores < clusterRequirements.min_cpu_cores) failures.push(`CPU cores below ${clusterRequirements.min_cpu_cores}`);
    if (clusterRequirements.min_memory_mb > 0 && (r.memory_mb == null || r.memory_mb < clusterRequirements.min_memory_mb)) failures.push(`RAM below ${clusterRequirements.min_memory_mb} MB`);
    if (clusterRequirements.min_battery_pct > 0 && r.battery_pct == null) failures.push("battery unknown");
    else if (r.battery_pct != null && r.battery_pct < clusterRequirements.min_battery_pct) failures.push(`battery below ${clusterRequirements.min_battery_pct}%`);
    if (r.battery_pct === 0) failures.push("battery is 0% (worker unavailable)");
    if (!(r.capabilities || []).length) failures.push("accepts no task types");
    const rawScore = getResourceScore(node);
    const score = rawScore == null ? "unavailable" : rawScore.toFixed(3);
    const assignedTasks = Number.isFinite(node.assigned_tasks) ? node.assigned_tasks : 0;
    const activeTasks = Math.max(Number.isFinite(r.active_tasks) ? r.active_tasks : 0, assignedTasks);
    const scoreHelp = policy === "resource_aware"
      ? "Higher scores rank first under resource-aware scheduling."
      : "Reference score; round-robin scheduling selects eligible workers in turn.";
    return `<article class="resource-card"><strong>${escapeHTML(node.display_name)}</strong><div>RAM <b>${r.memory_mb == null ? "unknown" : `${r.memory_mb} MB${r.memory_is_simulated ? " (demo)" : ""}`}</b></div><div>Battery <b>${r.battery_pct == null ? "unknown" : `${r.battery_pct}%${r.battery_is_simulated ? " (demo)" : ""}${r.battery_charging ? " · charging" : ""}`}</b></div><div>CPU <b>${r.cpu_cores ?? "unknown"} cores</b></div><div>RTT <b>${r.rtt_ms == null ? "unknown" : `${r.rtt_ms} ms`}</b>; queue <b>${activeTasks} active, ${assignedTasks} assigned</b></div><div>Accepts <b>${escapeHTML((r.capabilities || []).join(", ") || "none")}</b></div><div>Resource-aware score <b>${score}</b></div><small>${escapeHTML(scoreHelp)}</small><small class="${failures.length ? "bad-text" : "good-text"}">${failures.length ? `Excluded: ${escapeHTML(failures.join("; "))}` : "Meets committed resource limits"}</small></article>`;
  });
  $("#resource-cards").innerHTML = cards.length ? cards.join("") : `<div class="empty">No online workers reporting resources.</div>`;
}
function drawChart() {
  const canvas = $("#sensor-chart");
  const rect = canvas.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.round(rect.width * dpr); canvas.height = Math.round(rect.height * dpr);
  const ctx = canvas.getContext("2d"); ctx.scale(dpr, dpr);
  const width = rect.width, height = rect.height;
  ctx.clearRect(0, 0, width, height);
  const rows = state.readings.slice(-30);
  for (let i = 0; i < 3; i++) { const y = 12 + i * ((height - 22) / 2); ctx.strokeStyle = "#203149"; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(width, y); ctx.stroke(); }
  if (rows.length < 2) return;
  const series = [
    { key: "temperature_c", color: "#67ddc7", normalize: (v) => (v - 20) / 80 },
    { key: "vibration_g", color: "#8796ff", normalize: (v) => v / 4 },
    { key: "current_a", color: "#f2c875", normalize: (v) => v / 15 },
  ];
  series.forEach(({ key, color, normalize }) => {
    ctx.strokeStyle = color; ctx.lineWidth = 1.8; ctx.beginPath();
    rows.forEach((row, index) => {
      const x = 3 + index * (width - 6) / (rows.length - 1);
      const value = normalize(Number(row[key]));
      const y = height - 5 - Math.max(0, Math.min(1, value)) * (height - 18);
      if (index === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.stroke();
  });
}

function renderSensors() {
  const rows = state.readings;
  $("#sample-count").textContent = rows.length;
  if (!rows.length) { $("#sensor-summary").textContent = "No readings received"; $("#temperature").textContent = $("#vibration").textContent = $("#current").textContent = "—"; $("#source-label").textContent = "Waiting for readings"; $("#anomaly-label").textContent = "No anomaly flags"; drawChart(); return; }
  const latest = rows[rows.length - 1];
  $("#sensor-summary").textContent = `${new Date(latest.timestamp).toLocaleTimeString()} · seq ${latest.sequence ?? "—"}`;
  $("#temperature").textContent = fmt(latest.temperature_c); $("#vibration").textContent = fmt(latest.vibration_g, 2); $("#current").textContent = fmt(latest.current_a, 2);
  $("#source-label").textContent = `Source: ${latest.source === "arduino_synthetic" ? "Arduino synthetic" : latest.source}`;
  $("#anomaly-label").textContent = latest.anomaly ? `⚠ ${latest.anomaly}` : "No anomaly flags";
  $("#arduino-status").textContent = latest.source === "arduino_synthetic" ? "Serial stream active · synthetic" : "Arduino not connected";
  drawChart();
}

function renderTasks() {
  const tasks = state.tasks || [];
  const completed = tasks.filter((task) => ["completed", "fallback"].includes(task.status)).length;
  $("#completed-count").textContent = completed;
  $("#task-summary").textContent = tasks.length ? `${tasks.length} in recent history` : "No executions yet";
  $("#task-total").textContent = `${tasks.length} TASKS`;
  $("#task-rows").innerHTML = tasks.length ? tasks.map((task) => {
    const result = task.result ? `<details><summary>View</summary><pre>${escapeHTML(JSON.stringify(task.result, null, 2))}</pre></details>` : "—";
    return `<tr><td>${escapeHTML(task.task_id.slice(0, 8))}</td><td>${escapeHTML(task.task_type)}</td><td>${escapeHTML(task.node_id || "—")}</td><td><span class="task-status status-${escapeHTML(task.status)}">${escapeHTML(task.status)}</span></td><td>${task.attempts}</td><td>${task.result?.end_to_end_ms == null ? "—" : `${task.result.end_to_end_ms} ms`}</td><td>${result}</td><td>${new Date(task.created_at).toLocaleTimeString()}</td></tr>`;
  }).join("") : `<tr><td class="empty" colspan="8">No task history yet</td></tr>`;
}

function addEvent(message, warning = false, time = new Date()) {
  const log = $("#event-log"); log.querySelector(".empty")?.remove();
  const row = document.createElement("div"); row.className = `event${warning ? " warning" : ""}`;
  const stamp = document.createElement("time"); stamp.textContent = new Date(time).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  const text = document.createElement("span"); text.textContent = message;
  row.append(stamp, text); log.prepend(row);
  while (log.children.length > 45) log.lastElementChild.remove();
}

function renderAll() {
  renderNodes(); renderResources(); renderSensors(); renderTasks();
  renderRaft(); renderKafka();
  $("#policy-label").textContent = state.scheduler_policy === "round_robin" ? "Round robin" : "Resource aware";
  $("#scheduler-policy").value = state.scheduler_policy || "resource_aware";
  if (state.events?.length && $("#event-log").querySelector(".empty")) {
    state.events.slice(0, 12).forEach((event) => addEvent(`${event.message}${event.details ? ` · ${JSON.stringify(event.details)}` : ""}`, event.level === "warning", event.timestamp));
  }
}

function renderRaft(cluster = state.raft) {
  if (!cluster) return;
  const local = raftState;
  const peers = cluster.peers || [];
  const leaderPeer = peers.find((peer) => peer.role === "leader");
  const leader = local?.leader_id || leaderPeer?.peer_id;
  const leaderName = leaderPeer?.display_name || leader;
  $("#raft-leader").textContent = leader ? `Leader: ${leaderName}` : "No leader elected yet";
  $("#raft-term").textContent = `Term ${local?.term ?? peers.reduce((n, peer) => Math.max(n, peer.term || 0), 0)}`;
  const online = cluster.online_members || local?.online_members || [];
  const quorum = cluster.quorum || 2;
  const hasQuorum = online.length >= quorum;
  $("#raft-quorum").textContent = `${online.length}/${cluster.members?.length ?? 3} online; quorum ${quorum}`;
  $("#raft-quorum").className = `badge ${hasQuorum ? "good" : "bad"}`;
  $("#raft-peers").innerHTML = (cluster.members || ["laptop", "phone-a", "phone-b"]).map((id) => {
    const peer = peers.find((item) => item.peer_id === id) || { status: online.includes(id) ? "online" : "offline" };
    const registeredNode = state.nodes.find((node) => node.node_id === peer.client_id);
    const reportedName = registeredNode?.display_name || peer.display_name;
    const displayName = id === "laptop" ? "Laptop" :
      reportedName && reportedName !== id ? reportedName :
        peer.client_id ? `Phone ${peer.client_id.slice(-4)}` : id;
    const voteCount = peer.role === "candidate" ? peer.votes?.length ?? 1 : peer.role === "leader" ? peer.election_votes : null;
    const voteSummary = voteCount == null ? "" : `; elected with ${voteCount}/${cluster.members?.length ?? 3} votes`;
    const eligibility = peer.participation_role === "witness"
      ? `Witness: votes only; ${peer.leader_eligibility?.reason || "below leader requirements"}`
      : peer.leader_eligibility?.reason || peer.participation_role || "Eligibility unknown";
    const candidateScore = Number.isFinite(peer.candidate_score) ? peer.candidate_score : getResourceScore(peer);
    const scoreSummary = candidateScore == null ? "score unavailable" : `score ${candidateScore.toFixed(3)}`;
    return `<div class="raft-peer"><strong class="${peer.role === "leader" ? "leader" : ""}">${escapeHTML(displayName)}${peer.role === "leader" ? " | leader" : ""}</strong><small>${escapeHTML(id)} | ${escapeHTML(peer.status || (online.includes(id) ? peer.role || "online" : "offline"))} | ${escapeHTML(peer.role || "state unknown")}${voteSummary} | term ${peer.term ?? 0} | commit ${peer.commit_index ?? "—"}</small><small>${escapeHTML(scoreSummary)} | ${escapeHTML(eligibility)}</small></div>`;
  }).join("");
  const entries = local?.committed || [];
  $("#raft-log").innerHTML = entries.length ? [...entries].reverse().map((item) => `<div class="event"><time>#${item.index}</time><span>${escapeHTML(item.command?.reason || item.command?.type || "command")} · ${escapeHTML(item.command?.task_type || "")}</span></div>`).join("") : `<div class="empty">Waiting for committed Raft entries.</div>`;
}

function renderKafka() {
  const status = kafkaState.status || "connecting";
  $("#kafka-status").textContent = status;
  $("#kafka-status").className = `badge ${status === "online" ? "good" : status === "offline" ? "bad" : "pending"}`;
  $("#kafka-offset").textContent = kafkaState.last_offset ?? "—";
  $("#kafka-buffer").textContent = kafkaState.queued_local ?? 0;
  $("#kafka-topics").innerHTML = Object.entries(kafkaState.topic_counts || {}).map(([topic, count]) => `<div class="topic-item"><strong>${escapeHTML(topic.replace("raecf.", ""))}</strong><small>${count} consumed</small></div>`).join("");
  $("#kafka-events").innerHTML = kafkaRows.length ? kafkaRows.slice(0, 12).map((record) => `<div class="event"><time>${escapeHTML(record.topic.replace("raecf.", ""))}</time><span>offset ${record.offset} · ${escapeHTML(record.payload?.kind || "event")}</span></div>`).join("") : `<div class="empty">${status === "offline" ? "Kafka broker unavailable. Events are buffered locally." : "Waiting for Kafka records."}</div>`;
}

function connectRaft() {
  clearTimeout(connectRaft.timer);
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  raftSocket = new WebSocket(`${scheme}//${location.host}/ws/raft`);
  raftSocket.addEventListener("open", () => {
    const laptopVoter = ["localhost", "127.0.0.1", "[::1]"].includes(location.hostname);
    raftSocket.send(JSON.stringify({ type: "join", role: laptopVoter ? "laptop" : "observer", client_id: laptopVoter ? "laptop-browser" : `observer-${Date.now()}` }));
  });
  raftSocket.addEventListener("message", async (event) => {
    const message = JSON.parse(event.data);
    if (message.type === "join_ack" && message.voter) {
      raftPeer?.stop();
      raftPeer = new RaftPeer({ peerId: message.member_id, clientId: "laptop-browser", displayName: "Laptop", members: message.members,
        electionMinMs: 1800, electionMaxMs: 3200, heartbeatMs: 700,
        transport: (packet) => { if (raftSocket?.readyState === WebSocket.OPEN) raftSocket.send(JSON.stringify(packet)); },
        onState: (peerState) => { raftState = peerState; $("#auto-enabled").disabled = !peerState.has_quorum; $("#apply-constraints").disabled = !peerState.has_quorum; renderRaft(); if (raftSocket?.readyState === WebSocket.OPEN) raftSocket.send(JSON.stringify({ type: "raft_state", state: peerState })); },
        onCommit: (entry) => {
          if (entry.command?.type === "set_auto") { autoOrchestrator?.setEnabled(entry.command.enabled); localStorage.setItem("raecf-auto", String(entry.command.enabled)); $("#auto-enabled").checked = Boolean(entry.command.enabled); }
          if (entry.command?.type === "set_constraints") { showRequirements(entry.command.requirements); $("#constraint-status").textContent = "Cluster resource constraints committed. Automatic tasks now use these limits."; }
          addEvent(`Raft committed ${entry.command?.task_type || entry.command?.type} at #${entry.index}`);
        } });
      autoOrchestrator = new AutoOrchestrator(raftPeer, localStorage.getItem("raecf-auto") !== "false", (decision) => { $("#constraint-status").textContent = `${decision.reason} · proposed for Raft commit`; });
      autoOrchestrator.setRequirements(clusterRequirements);
      raftPeer.setPeerStates(message.cluster?.peers || [], message.cluster?.online_members || []);
      $("#auto-enabled").checked = autoOrchestrator.enabled;
      raftPeer.start();
    } else if (message.type === "cluster_state") {
      state.raft = message.cluster; raftPeer?.setPeerStates(message.cluster.peers, message.cluster.online_members); renderRaft(message.cluster);
    } else if (message.type === "raft_message") await raftPeer?.receive(message.message);
    else if (message.type === "system_event" && message.event?.kind === "sensor_reading") await autoOrchestrator?.onReading(message.event.reading);
    else if (message.type === "system_event" && message.event?.kind === "resource_report") { const node = message.event.node || {}; raftPeer?.setPeerResource(node.node_id, node.resources, node.scheduler_score, node.display_name); addEvent(`Resource report received from ${node.display_name || node.node_id}`); }
  });
  raftSocket.addEventListener("close", () => { raftPeer?.stop(); raftState = null; renderRaft({ ...state.raft, online_members: state.raft?.online_members || [] }); connectRaft.timer = setTimeout(connectRaft, 2500); });
  raftSocket.addEventListener("error", () => { $("#raft-leader").textContent = "Raft relay unavailable"; });
}

async function loadState() {
  try {
    const response = await fetch("/api/state", { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    state = await response.json(); renderAll(); setStatus("Server online", "good");
  } catch (error) { setStatus("Server unavailable", "bad"); addEvent(`State request failed: ${error.message}`, true); }
}

function connectLive() {
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  socket = new WebSocket(`${scheme}//${location.host}/ws/dashboard`);
  socket.addEventListener("open", () => setStatus("Live connected", "good"));
  socket.addEventListener("message", (event) => {
    const message = JSON.parse(event.data);
    if (message.type === "state") { state = message.state; renderAll(); }
    else if (message.type === "node_update") {
      const index = state.nodes.findIndex((n) => n.node_id === message.node.node_id);
      if (index < 0) state.nodes.push(message.node); else state.nodes[index] = message.node;
      renderNodes(); renderResources(); addEvent(`${message.node.display_name} ${message.node.status}`);
    } else if (message.type === "sensor_reading") {
      state.readings.push(message.reading); state.readings = state.readings.slice(-500); renderSensors();
      addEvent(`Sensor seq ${message.reading.sequence ?? "?"}${message.reading.anomaly ? ` · ${message.reading.anomaly}` : ""}`, Boolean(message.reading.anomaly), message.reading.timestamp);
    } else if (message.type === "task_update") {
      const index = state.tasks.findIndex((task) => task.task_id === message.task.task_id);
      if (index < 0) state.tasks.unshift(message.task); else state.tasks[index] = message.task;
      state.tasks = state.tasks.slice(0, 30); renderTasks();
      if (message.decision) $("#constraint-status").textContent = message.decision;
      else if (message.task.status === "fallback" && message.task.error) $("#constraint-status").textContent = `Laptop fallback: ${message.task.error}`;
      addEvent(`Task ${message.task.task_id.slice(0, 8)} ${message.task.status}${message.task.node_id ? ` · ${message.task.node_id}` : ""}`);
    } else if (message.type === "scheduler_policy") {
      state.scheduler_policy = message.policy; renderAll(); addEvent(`Scheduler policy changed to ${message.policy}`);
    } else if (message.type === "raft_cluster") {
      state.raft = message.cluster; renderRaft(message.cluster);
    } else if (message.type === "kafka_status") {
      kafkaState = message.status; renderKafka();
    } else if (message.type === "kafka_record") {
      kafkaRows.unshift(message.record); kafkaRows.splice(12); kafkaState.topic_counts[message.record.topic] = (kafkaState.topic_counts[message.record.topic] || 0) + 1; kafkaState.last_offset = message.record.offset; renderKafka();
    } else if (message.type === "raft_command") {
      addEvent(`Committed command ${message.entry?.entry_id?.slice(0, 12)} ${message.result}`);
      if (message.requirements) showRequirements(message.requirements);
      if (typeof message.auto_enabled === "boolean") { autoOrchestrator?.setEnabled(message.auto_enabled); $("#auto-enabled").checked = message.auto_enabled; }
      if (message.task) { state.tasks.unshift(message.task); state.tasks = state.tasks.slice(0, 30); renderTasks(); }
    }
  });
  socket.addEventListener("close", () => { setStatus("Reconnecting…", "pending"); setTimeout(connectLive, 2000); });
  socket.addEventListener("error", () => setStatus("Live connection error", "bad"));
}

async function makeDemoData() {
  const button = $("#generate-data"); button.disabled = true; button.textContent = "Generating…";
  try {
    const start = Math.max(0, ...state.readings.map((r) => Number(r.sequence) || 0)) + 1;
    for (let i = 0; i < 12; i++) {
      const reading = { sequence: start + i, timestamp: new Date().toISOString(), temperature_c: i === 8 ? 92.4 : 31 + Math.sin(i / 2) * 4 + Math.random() * 1.8, vibration_g: i === 9 ? 2.8 : 0.18 + Math.random() * .55, current_a: 1.1 + Math.random() * .7, source: "simulated" };
      const response = await fetch("/api/readings/simulated", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(reading) });
      if (!response.ok) throw new Error(await response.text());
    }
    addEvent("Generated 12 clearly labelled simulated samples, including separate temperature and vibration anomalies");
  } catch (error) { addEvent(`Demo data failed: ${error.message}`, true); }
  finally { button.disabled = false; button.textContent = "Generate demo data"; }
}

$("#generate-data").addEventListener("click", makeDemoData);
$("#scheduler-policy").addEventListener("change", async (event) => {
  try {
    const response = await fetch("/api/scheduler", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ policy: event.target.value }) });
    if (!response.ok) throw new Error(await response.text());
    state.scheduler_policy = event.target.value; renderAll();
  } catch (error) { addEvent(`Could not change policy: ${error.message}`, true); }
});

$("#auto-enabled").addEventListener("change", (event) => {
  const enabled = event.target.checked;
  const entry = raftPeer?.request({ type: "set_auto", enabled, reason: `Operator ${enabled ? "enabled" : "paused"} automatic policy` });
  if (!entry) { event.target.checked = Boolean(autoOrchestrator?.enabled); addEvent("Only the Raft leader with a majority can change the cluster auto policy.", true); return; }
  $("#constraint-status").textContent = "Auto policy change proposed; it takes effect after majority commit.";
});

$("#apply-constraints").addEventListener("click", () => {
  const requirements = readRequirements();
  const entry = raftPeer?.request({ type: "set_constraints", requirements, reason: "Operator changed scheduler resource limits" });
  if (!entry) { $("#constraint-status").textContent = "Wait for a Raft leader and a majority before applying resource constraints."; return; }
  $("#constraint-status").textContent = entry.forwarded ? `Constraints sent to leader ${entry.leader_id}; waiting for majority commit.` : "Resource limits proposed; they apply after majority commit.";
});

showRequirements(clusterRequirements); $("#apply-constraints").disabled = true;
clock(); setInterval(clock, 1000); loadState(); connectLive(); connectRaft(); window.addEventListener("resize", drawChart);
