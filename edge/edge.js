const $ = (selector) => document.querySelector(selector);
const nameInput = $("#name");
const connectButton = $("#connect");
const statusBadge = $("#status");
const nodeIdLabel = $("#node-id");
const taskList = $("#tasks");
const activeTasks = new Set();
let socket;
let raftSocket;
let raftPeer;
let raftCluster = null;
let autoOrchestrator;
let reconnectTimer;
let raftReconnectTimer;
let heartbeatTimer;
let reportTimer;
let wakeLock = null;
const defaultProfile = { memory_mb: 2048, simulate_battery: false, battery_pct: 70, capabilities: ["statistics", "filter", "anomaly"] };
let demoProfile = (() => { try { return { ...defaultProfile, ...JSON.parse(localStorage.getItem("raecf-demo-profile") || "{}") }; } catch { return { ...defaultProfile }; } })();
let nodeId = localStorage.getItem("raecf-node-id");
if (!nodeId) {
  nodeId = globalThis.crypto?.randomUUID?.() ?? `node-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  localStorage.setItem("raecf-node-id", nodeId);
}
nodeIdLabel.textContent = `ID: ${nodeId}`;
nameInput.value = localStorage.getItem("raecf-display-name") || `Phone ${nodeId.slice(-4)}`;

function badge(text, cls) { statusBadge.textContent = text; statusBadge.className = `badge ${cls}`; }
function send(value) { if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(value)); }

function connectRaft() {
  clearTimeout(raftReconnectTimer);
  if (raftSocket && [WebSocket.OPEN, WebSocket.CONNECTING].includes(raftSocket.readyState)) return;
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  raftSocket = new WebSocket(`${scheme}//${location.host}/ws/raft`);
  raftSocket.addEventListener("open", () => raftSocket.send(JSON.stringify({ type: "join", role: "edge", client_id: nodeId, display_name: nameInput.value.trim() || nodeId })));
  raftSocket.addEventListener("message", async (event) => {
    const message = JSON.parse(event.data);
    if (message.type === "join_ack" && message.voter) {
      raftCluster = message.cluster || raftCluster;
      raftPeer?.stop();
      raftPeer = new RaftPeer({ peerId: message.member_id, clientId: nodeId, displayName: nameInput.value.trim() || nodeId, members: message.members,
        transport: (packet) => { if (raftSocket?.readyState === WebSocket.OPEN) raftSocket.send(JSON.stringify(packet)); },
        onState: (peerState) => {
          $("#raft-term").textContent = peerState.term;
          $("#raft-commit").textContent = peerState.commit_index < 0 ? "—" : peerState.commit_index;
          $("#raft-quorum").textContent = peerState.has_quorum ? `${peerState.online_members.length}/3 online` : "No majority";
          $("#raft-member").textContent = `${nameInput.value.trim() || peerState.peer_id} · ${peerState.participation_role}`;
          $("#raft-member").className = `badge ${peerState.role === "leader" ? "good" : "pending"}`;
          const leaderName = raftCluster?.peers?.find((peer) => peer.peer_id === peerState.leader_id)?.display_name || peerState.leader_id;
          $("#raft-leader").textContent = peerState.leader_id ? `Leader: ${leaderName}` : "Finding leader...";
          $("#auto-enabled").disabled = !peerState.has_quorum;
          if (raftSocket?.readyState === WebSocket.OPEN) raftSocket.send(JSON.stringify({ type: "raft_state", state: peerState }));
        },
        onCommit: (entry) => {
          if (entry.command?.type === "set_auto") {
            autoOrchestrator?.setEnabled(entry.command.enabled);
            localStorage.setItem("raecf-auto", String(entry.command.enabled));
            $("#auto-enabled").checked = Boolean(entry.command.enabled);
          }
          if (entry.command?.type === "set_constraints") {
            autoOrchestrator?.setRequirements(entry.command.requirements);
            raftPeer?.setRequirements(entry.command.requirements);
            localStorage.setItem("raecf-requirements", JSON.stringify(entry.command.requirements));
            $("#peer-info").textContent = `Cluster limits: ${entry.command.requirements.min_memory_mb} MB RAM, ${entry.command.requirements.min_battery_pct}% battery, ${entry.command.requirements.min_cpu_cores} CPU cores minimum.`;
          }
          $("#auto-decision").textContent = `Committed ${entry.command?.task_type || entry.command?.type} at log index ${entry.index}.`;
        }
      });
      autoOrchestrator = new AutoOrchestrator(raftPeer, localStorage.getItem("raecf-auto") !== "false", (decision) => {
        $("#auto-decision").textContent = `${decision.reason} · proposed for majority commit.`;
      });
      try { autoOrchestrator.setRequirements(JSON.parse(localStorage.getItem("raecf-requirements") || "{}")); } catch { autoOrchestrator.setRequirements({}); }
      try { raftPeer.setRequirements(JSON.parse(localStorage.getItem("raecf-requirements") || "{}")); } catch { raftPeer.setRequirements({}); }
      raftPeer.setPeerStates(message.cluster?.peers || [], message.cluster?.online_members || []);
      $("#auto-enabled").checked = autoOrchestrator.enabled;
      raftPeer.start();
    } else if (message.type === "cluster_state") { raftCluster = message.cluster; raftPeer?.setPeerStates(message.cluster.peers, message.cluster.online_members); const leaderName = message.cluster.peers?.find((peer) => peer.peer_id === raftPeer?.leaderId)?.display_name; if (leaderName) $("#raft-leader").textContent = `Leader: ${leaderName}`; }
    else if (message.type === "raft_message") await raftPeer?.receive(message.message);
    else if (message.type === "system_event" && message.event?.kind === "sensor_reading") await autoOrchestrator?.onReading(message.event.reading);
    else if (message.type === "system_event" && message.event?.kind === "resource_report") {
      const node = message.event.node || {};
      raftPeer?.setPeerResource(node.node_id, node.resources, node.scheduler_score, node.display_name);
      if (node.node_id !== nodeId) $("#peer-info").textContent = `${node.display_name || node.node_id} reported ${node.resources?.memory_mb ?? "unknown"} MB advertised RAM, ${node.resources?.cpu_cores ?? "unknown"} CPU cores; capabilities: ${(node.resources?.capabilities || []).join(", ") || "none"}.`;
    }
    else if (message.type === "join_rejected") { badge(`Raft join rejected: ${message.reason}`, "bad"); }
  });
  raftSocket.addEventListener("close", () => {
    raftPeer?.stop(); raftPeer = null; autoOrchestrator = null;
    raftReconnectTimer = setTimeout(connectRaft, 2500);
  });
  raftSocket.addEventListener("error", () => { $("#raft-member").textContent = "Raft connection error"; });
}
async function keepScreenAwake() {
  if (!navigator.wakeLock || document.visibilityState !== "visible") return;
  try {
    if (!wakeLock || wakeLock.released) wakeLock = await navigator.wakeLock.request("screen");
  } catch { /* Wake Lock is optional; the client still reconnects when visible. */ }
}
async function reportResources() {
  let batteryPct = null;
  let charging = null;
  try {
    if (navigator.getBattery) {
      const battery = await navigator.getBattery();
      batteryPct = Math.round(battery.level * 100);
      charging = battery.charging;
      $("#battery").textContent = `${batteryPct}%${charging ? " · charging" : ""}`;
    } else $("#battery").textContent = "Unavailable";
  } catch { $("#battery").textContent = "Unavailable"; }
  if (demoProfile.simulate_battery) {
    batteryPct = demoProfile.battery_pct;
    charging = false;
    $("#battery").textContent = `${batteryPct}% (demo)`;
  }
  const cores = Number.isInteger(navigator.hardwareConcurrency) ? navigator.hardwareConcurrency : null;
  $("#cores").textContent = cores === null ? "Unavailable" : `${cores} logical`;
  $("#memory").textContent = `${demoProfile.memory_mb} MB (demo)`;
  let rtt = null;
  try {
    const start = performance.now();
    await fetch(`/api/health?t=${Date.now()}`, { cache: "no-store" });
    rtt = Math.round(performance.now() - start);
    $("#rtt").textContent = `${rtt} ms`;
  } catch { $("#rtt").textContent = "Unavailable"; }
  const resources = {
    cpu_cores: cores, memory_mb: demoProfile.memory_mb, memory_is_simulated: true,
    battery_pct: batteryPct, battery_is_simulated: demoProfile.simulate_battery, battery_charging: charging,
    rtt_ms: rtt, active_tasks: activeTasks.size, assigned_tasks: activeTasks.size,
    capabilities: demoProfile.capabilities
  };
  raftPeer?.setResources(resources);
  send({ type: "resource_report", node_id: nodeId, resources });
}

function renderDemoProfile() {
  $("#demo-ram").value = demoProfile.memory_mb;
  $("#demo-ram-value").textContent = `${demoProfile.memory_mb} MB`;
  $("#simulate-battery").checked = Boolean(demoProfile.simulate_battery);
  $("#demo-battery").value = demoProfile.battery_pct;
  $("#demo-battery-value").textContent = `${demoProfile.battery_pct}%`;
  document.querySelectorAll('input[name="capability"]').forEach((input) => { input.checked = demoProfile.capabilities.includes(input.value); });
}

function addTask(taskId, state, detail) {
  let card = document.querySelector(`[data-task="${CSS.escape(taskId)}"]`);
  if (!card) {
    card = document.createElement("div"); card.className = "task"; card.dataset.task = taskId;
    taskList.querySelector(".muted")?.remove(); taskList.prepend(card);
  }
  card.replaceChildren();
  const title = document.createElement("strong"); title.textContent = `${taskId.slice(0, 8)} · ${state}`;
  const body = document.createElement("small"); body.textContent = detail;
  card.append(title, body);
  $("#queue-count").textContent = `${activeTasks.size} active`;
}

function compute(type, samples) {
  const fields = ["temperature_c", "vibration_g", "current_a"];
  if (type === "statistics") {
    const result = { count: samples.length };
    for (const field of fields) {
      const values = samples.map((row) => row[field]).filter((value) => typeof value === "number" && Number.isFinite(value));
      if (values.length) result[field] = { mean: values.reduce((a, b) => a + b, 0) / values.length, min: Math.min(...values), max: Math.max(...values) };
    }
    return result;
  }
  if (type === "filter") {
    const valid = samples.filter((row) => fields.every((field) => typeof row[field] === "number" && Number.isFinite(row[field])));
    return { input_count: samples.length, valid_count: valid.length, samples: valid };
  }
  if (type === "anomaly") {
    const limits = { temperature_c: 80, vibration_g: 2, current_a: 10 };
    const anomalies = samples.map((sample) => ({ sample, reasons: Object.entries(limits).filter(([field, limit]) => typeof sample[field] === "number" && sample[field] > limit).map(([field, limit]) => `${field} above ${limit}`) })).filter((item) => item.reasons.length);
    return { checked: samples.length, anomaly_count: anomalies.length, anomalies };
  }
  throw new Error(`Unsupported task: ${type}`);
}

async function executeTask(message) {
  const eligibility = raftPeer?.public().leader_eligibility;
  if (eligibility && !eligibility.eligible) {
    send({ type: "task_error", node_id: nodeId, task_id: message.task_id,
      error: `Witness nodes cannot execute tasks: ${eligibility.reason}` });
    addTask(message.task_id, "Rejected as witness", eligibility.reason);
    return;
  }
  activeTasks.add(message.task_id); addTask(message.task_id, "Running", message.task_type);
  reportResources();
  send({ type: "task_ack", node_id: nodeId, task_id: message.task_id });
  const started = performance.now();
  try {
    const result = compute(message.task_type, message.samples || []);
    const executionMs = Math.round(performance.now() - started);
    result.execution_ms = executionMs;
    result.executor = "browser-edge";
    result.sample_sources = [...new Set((message.samples || []).map((row) => row.source || "unknown"))];
    $("#result").textContent = JSON.stringify(result, null, 2);
    send({ type: "task_result", node_id: nodeId, task_id: message.task_id, result });
    addTask(message.task_id, "Result sent", `${message.task_type} · ${executionMs} ms`);
  } catch (error) {
    send({ type: "task_error", node_id: nodeId, task_id: message.task_id, error: error.message });
    addTask(message.task_id, "Failed", error.message);
  } finally {
    activeTasks.delete(message.task_id);
    $("#queue-count").textContent = `${activeTasks.size} active`;
    reportResources();
  }
}

function connect() {
  clearTimeout(reconnectTimer);
  if (socket && [WebSocket.OPEN, WebSocket.CONNECTING].includes(socket.readyState)) return;
  localStorage.setItem("raecf-display-name", nameInput.value.trim());
  connectButton.disabled = true; badge("Connecting…", "pending");
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  socket = new WebSocket(`${scheme}//${location.host}/ws/edge`);
  socket.addEventListener("open", () => send({ type: "register", node_id: nodeId, display_name: nameInput.value.trim() || nodeId }));
  socket.addEventListener("message", (event) => {
    const message = JSON.parse(event.data);
    if (message.type === "registered") {
      badge("Online", "good"); connectButton.textContent = "Connected"; connectButton.disabled = true;
      keepScreenAwake();
      reportResources();
      clearInterval(heartbeatTimer); clearInterval(reportTimer);
      heartbeatTimer = setInterval(() => send({ type: "heartbeat", node_id: nodeId }), Math.max(2000, message.heartbeat_interval * 1000));
      reportTimer = setInterval(reportResources, Math.max(5000, message.resource_report_interval * 1000));
    } else if (message.type === "task") executeTask(message);
  });
  socket.addEventListener("close", () => {
    badge("Disconnected · retrying", "bad"); connectButton.textContent = "Reconnect"; connectButton.disabled = false;
    reconnectTimer = setTimeout(connect, 2500);
  });
  socket.addEventListener("error", () => badge("Connection error", "bad"));
}

connectButton.addEventListener("click", connect);
$("#demo-ram").addEventListener("input", (event) => { $("#demo-ram-value").textContent = `${event.target.value} MB`; });
$("#demo-battery").addEventListener("input", (event) => { $("#demo-battery-value").textContent = `${event.target.value}%`; });
$("#apply-profile").addEventListener("click", () => {
  demoProfile = { memory_mb: Number($("#demo-ram").value), simulate_battery: $("#simulate-battery").checked,
    battery_pct: Number($("#demo-battery").value), capabilities: [...document.querySelectorAll('input[name="capability"]:checked')].map((input) => input.value) };
  localStorage.setItem("raecf-demo-profile", JSON.stringify(demoProfile));
  $("#profile-status").textContent = `Applied: ${demoProfile.memory_mb} MB simulated RAM; accepts ${demoProfile.capabilities.join(", ") || "no task types"}.`;
  reportResources();
});
$("#auto-enabled").addEventListener("change", (event) => {
  const enabled = event.target.checked;
  const entry = raftPeer?.request({ type: "set_auto", enabled, reason: `Operator ${enabled ? "enabled" : "paused"} automatic policy` });
  if (!entry) { event.target.checked = Boolean(autoOrchestrator?.enabled); return; }
  $("#auto-decision").textContent = "Auto policy change proposed; it takes effect after majority commit.";
});
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState !== "visible") return;
  keepScreenAwake();
  if (!socket || [WebSocket.CLOSED, WebSocket.CLOSING].includes(socket.readyState)) connect();
  else { send({ type: "heartbeat", node_id: nodeId }); reportResources(); }
});
window.addEventListener("online", () => {
  if (!socket || [WebSocket.CLOSED, WebSocket.CLOSING].includes(socket.readyState)) connect();
});
connect();
connectRaft();
renderDemoProfile();
