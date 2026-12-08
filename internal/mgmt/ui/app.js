const state = { view: "overview", data: null };

const titles = {
  overview: "Overview",
  connections: "Connections",
  channels: "Channels",
  mqtt: "MQTT sessions",
  stomp: "STOMP subscriptions",
  amqp10: "AMQP 1.0 links",
  exchanges: "Exchanges",
  queues: "Queues",
  bindings: "Bindings",
  users: "Users",
};

function esc(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function badge(value, ok = true) {
  return `<span class="tag ${ok ? "ok" : "warn"}">${esc(value)}</span>`;
}

async function api(path, options = {}) {
  const res = await fetch(path, { credentials: "same-origin", ...options });
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  if (res.status === 204) return null;
  return res.json();
}

function card(label, value) {
  return `<div class="card"><div class="label">${esc(label)}</div><div class="value">${esc(value)}</div></div>`;
}

function table(headers, rows) {
  if (!rows.length) return `<div class="empty">No items</div>`;
  const head = headers.map((h) => `<th>${esc(h)}</th>`).join("");
  const body = rows
    .map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`)
    .join("");
  return `<table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

async function renderOverview() {
  const [overview, queues] = await Promise.all([api("/api/overview"), api("/api/queues")]);
  const totals = overview.object_totals || {};
  const qt = overview.queue_totals || {};
  const ms = overview.message_stats || {};
  const cards = [
    card("Connections", totals.connections || 0),
    card("Channels", totals.channels || 0),
    card("Exchanges", totals.exchanges || 0),
    card("Queues", totals.queues || 0),
    card("Consumers", totals.consumers || 0),
    card("Ready messages", qt.messages_ready || 0),
    card("Unacknowledged", qt.messages_unacknowledged || 0),
  ].join("");
  const top = queues
    .slice()
    .sort((a, b) => (b.messages || 0) - (a.messages || 0))
    .slice(0, 8)
    .map((q) => [
      `<span class="mono">${esc(q.vhost)}</span>`,
      esc(q.name),
      esc(q.messages_ready),
      esc(q.messages_unacknowledged),
      esc(q.consumers),
      badge(q.type || "classic"),
    ]);
  return `<div class="cards">${cards}</div>
    <h2>Message rates</h2>
    <div class="cards">${card("Published", ms.publish || 0)}${card("Delivered", ms.deliver || 0)}${card("Acked", ms.ack || 0)}</div>
    <h2>Largest queues</h2>
    ${table(["VHost", "Queue", "Ready", "Unacked", "Consumers", "Type"], top)}`;
}

async function renderConnections() {
  const rows = (await api("/api/connections")).map((c) => [
    esc(c.name),
    esc(c.user),
    esc(c.vhost),
    esc(c.protocol),
    esc(c.channels),
    badge(c.state || "running"),
    esc(new Date(c.connected_at || Date.now()).toLocaleString()),
  ]);
  return table(["Name", "User", "VHost", "Protocol", "Channels", "State", "Connected"], rows);
}

async function renderChannels() {
  const rows = (await api("/api/channels")).map((c) => [
    esc(c.name || c.channel),
    esc(c.user),
    esc(c.vhost),
    esc(c.number),
    esc(c.consumer_count),
    esc(c.prefetch_count),
  ]);
  return table(["Channel", "User", "VHost", "Number", "Consumers", "Prefetch"], rows);
}

async function renderMQTT() {
  const data = await api("/api/mqtt/sessions");
  const sessions = (data.sessions || []).map((s) => [
    esc(s.client_id),
    esc(s.user),
    esc(s.vhost),
    badge(s.protocol),
    esc(s.clean_session),
    esc(s.keep_alive),
    esc((s.subscriptions || []).length),
  ]);
  const queues = (data.queues || []).map((q) => [
    `<span class="mono">${esc(q.vhost)}</span>`,
    esc(q.name),
    esc(q.messages_ready),
    esc(q.messages_unacknowledged),
    esc(q.consumers),
  ]);
  return `<h2>Sessions</h2>${table(["Client ID", "User", "VHost", "Version", "Clean", "Keep-alive", "Topics"], sessions)}
    <h2>Session queues</h2>${table(["VHost", "Queue", "Ready", "Unacked", "Consumers"], queues)}`;
}

async function renderSTOMP() {
  const rows = (await api("/api/stomp/subscriptions")).map((s) => [
    esc(s.destination),
    esc(s.queue),
    esc(s.connection_id),
    esc(s.user),
    esc(s.messages_ready),
    esc(s.consumers),
  ]);
  return table(["Destination", "Queue", "Connection", "User", "Ready", "Consumers"], rows);
}

async function renderAMQP10() {
  const rows = (await api("/api/amqp10/links")).map((s) => [
    esc(s.destination),
    esc(s.queue),
    esc(s.connection_id),
    esc(s.user),
    esc(s.messages_ready),
    esc(s.consumers),
  ]);
  return table(["Address", "Queue", "Connection", "User", "Ready", "Consumers"], rows);
}

async function renderExchanges() {
  const rows = (await api("/api/exchanges")).map((e) => [
    `<span class="mono">${esc(e.vhost)}</span>`,
    esc(e.name || "(default)"),
    badge(e.type || "direct"),
    esc(e.durable),
    esc(e.internal),
  ]);
  return table(["VHost", "Name", "Type", "Durable", "Internal"], rows);
}

async function renderQueues() {
  const rows = (await api("/api/queues")).map((q) => [
    `<span class="mono">${esc(q.vhost)}</span>`,
    esc(q.name),
    esc(q.messages_ready),
    esc(q.messages_unacknowledged),
    esc(q.consumers),
    badge(q.type || "classic"),
    esc(q.durable),
  ]);
  return table(["VHost", "Name", "Ready", "Unacked", "Consumers", "Type", "Durable"], rows);
}

async function renderBindings() {
  const rows = (await api("/api/bindings")).map((b) => [
    `<span class="mono">${esc(b.vhost)}</span>`,
    esc(b.source || "(default)"),
    esc(b.destination),
    badge(b.destination_type || "queue"),
    esc(b.routing_key),
  ]);
  return table(["VHost", "Source", "Destination", "Type", "Routing key"], rows);
}

async function renderUsers() {
  const rows = (await api("/api/users")).map((u) => [
    esc(u.name),
    esc([].concat(u.tags || []).join(", ")),
    `<span class="mono">${esc((u.password_hash || "").slice(0, 24))}…</span>`,
  ]);
  return table(["Name", "Tags", "Password hash"], rows);
}

const renderers = {
  overview: renderOverview,
  connections: renderConnections,
  channels: renderChannels,
  mqtt: renderMQTT,
  stomp: renderSTOMP,
  amqp10: renderAMQP10,
  exchanges: renderExchanges,
  queues: renderQueues,
  bindings: renderBindings,
  users: renderUsers,
};

async function refresh() {
  const view = document.getElementById("view");
  document.getElementById("title").textContent = titles[state.view];
  view.innerHTML = `<div class="empty">Loading…</div>`;
  try {
    view.innerHTML = await renderers[state.view]();
  } catch (err) {
    view.innerHTML = `<div class="error">${esc(err.message)}</div>`;
  }
}

document.querySelectorAll(".nav").forEach((button) => {
  button.addEventListener("click", () => {
    document.querySelectorAll(".nav").forEach((b) => b.classList.remove("active"));
    button.classList.add("active");
    state.view = button.dataset.view;
    refresh();
  });
});
document.getElementById("refresh").addEventListener("click", refresh);

async function boot() {
  try {
    const overview = await api("/api/overview");
    document.getElementById("node").textContent = `${overview.cluster_name} · ${overview.product_name} ${overview.product_version}`;
  } catch (_) {}
  refresh();
  setInterval(refresh, 10000);
}

boot();
