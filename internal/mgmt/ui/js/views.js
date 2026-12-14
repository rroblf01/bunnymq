// Route table plus the overview, connection, channel and protocol views.

import {
  api, enc, html, raw, fmtNum, fmtRate, fmtBytes, fmtDuration, fmtTime, tag, yes, props, kvTable,
  toast, run, confirmDialog, download,
} from "./core.js";
import { sample, chart, meter, fromSamples, HISTORY } from "./charts.js";
import { fetchList, listControls, table, withLists, rate } from "./lists.js";
import { exchangesView, exchangeView, queuesView, queueView } from "./objects.js";
import { adminRoutes } from "./admin.js";

const link = (hash, label) => html`<a href="${hash}">${label}</a>`;
export const connLink = (name) => link(`#/connections/${enc(name)}`, name);
export const chanLink = (name) => link(`#/channels/${enc(name)}`, name);
export const queueLink = (vhost, name) => link(`#/queues/${enc(vhost)}/${enc(name)}`, name);
export const exchangeLink = (vhost, name) => link(`#/exchanges/${enc(vhost)}/${enc(name || "amq.default")}`, name || "(AMQP default)");

const rateSeries = [
  ["publish", "Publish"],
  ["confirm", "Publisher confirm"],
  ["deliver", "Deliver (manual ack)"],
  ["deliver_no_ack", "Deliver (auto ack)"],
  ["get", "Get (manual ack)"],
  ["get_no_ack", "Get (auto ack)"],
  ["ack", "Consumer ack"],
  ["redeliver", "Redelivered"],
  ["return_unroutable", "Unroutable (return)"],
  ["drop_unroutable", "Unroutable (drop)"],
];

// rateChart samples message_stats counters and draws the series present.
export function rateChart(key, stats) {
  const counters = {};
  for (const [k] of rateSeries) if (typeof stats?.[k] === "number") counters[k] = stats[k];
  if (typeof stats?.publish_in === "number") counters.publish_in = stats.publish_in;
  if (typeof stats?.publish_out === "number") counters.publish_out = stats.publish_out;
  const details = Object.fromEntries(Object.keys(counters).map((k) => [k, stats[`${k}_details`]]));
  if (!fromSamples(key, details, { counters: true })) sample(key, counters, { counters: true });
  const series = [...rateSeries, ["publish_in", "Publish (in)"], ["publish_out", "Publish (out)"]].filter(([k]) => k in counters);
  if (!series.length) return html`<div class="empty small">No message activity yet.</div>`;
  return chart(key, series, { rate: true });
}

export function queuedChart(key, obj) {
  const details = { ready: obj.messages_ready_details, unacked: obj.messages_unacknowledged_details, total: obj.messages_details };
  if (!fromSamples(key, details)) {
    sample(key, { ready: obj.messages_ready || 0, unacked: obj.messages_unacknowledged || 0, total: obj.messages || 0 });
  }
  return chart(key, [["ready", "Ready"], ["unacked", "Unacked"], ["total", "Total"]]);
}

// ---- overview --------------------------------------------------------------

const overview = {
  title: "Overview",
  async render(ctx) {
    const o = ctx.state.overview;
    const tags = ctx.state.whoami.tags || [];
    const monitor = tags.includes("administrator") || tags.includes("monitoring");
    const admin = tags.includes("administrator");
    const vh = ctx.state.vhost;
    let qt = o.queue_totals || {};
    let ms = o.message_stats || {};
    if (vh) {
      const v = ctx.state.vhosts.find((x) => x.name === vh) || {};
      qt = v;
      ms = v.message_stats || {};
    }
    const nodes = monitor ? await api("nodes").catch(() => []) : [];
    const t = o.object_totals || {};
    return html`
      <section class="panel" id="ov-totals" data-live>
        <div class="cards">
          ${[["Connections", t.connections, "#/connections"], ["Channels", t.channels, "#/channels"], ["Exchanges", t.exchanges, "#/exchanges"],
            ["Queues", t.queues, "#/queues"], ["Consumers", t.consumers, "#/queues"]].map(([l, v, h]) => html`<a class="card" href="${h}"><div class="label">${l}</div><div class="value">${fmtNum(v || 0)}</div></a>`)}
        </div>
      </section>
      <div class="grid2">
        <section class="panel" id="ov-queued" data-live>
          <h2>Queued messages ${vh ? html`<span class="muted">in ${vh}</span>` : ""}</h2>
          ${queuedChart(`ov-q-${vh}`, qt)}
        </section>
        <section class="panel" id="ov-rates" data-live>
          <h2>Message rates ${vh ? html`<span class="muted">in ${vh}</span>` : ""}</h2>
          ${rateChart(`ov-r-${vh}`, ms)}
        </section>
      </div>
      ${nodes.length ? html`<section class="panel" id="ov-nodes" data-live><h2>Nodes</h2>${nodeTable(nodes)}</section>` : ""}
      <div class="grid2">
        <section class="panel"><h2>Ports and contexts</h2>
          ${table(ctx, null, [["Protocol", null, (l) => l.protocol], ["Bound to", null, (l) => l.ip_address], ["Port", null, (l) => l.port]], o.listeners || [])}
          ${table(ctx, null, [["Web context", null, (c) => c.description], ["Bound to", null, (c) => c.ip], ["Port", null, (c) => c.port], ["Path", null, (c) => c.path]], o.contexts || [])}
        </section>
        <section class="panel"><h2>Broker</h2>
          ${props([
            ["Product", `${o.product_name} ${o.product_version}`],
            ["Cluster", o.cluster_name],
            ["Node", o.node],
            ["Runtime", o.crypto_lib_version],
            ["Default queue type", o.default_queue_type],
            ["Exchange types", (o.exchange_types || []).map((x) => x.name).join(", ")],
          ])}
        </section>
      </div>
      ${admin ? definitionsPanel(ctx) : ""}`;
  },
  actions: {
    async exportDefs(el, ctx) {
      const v = document.getElementById("defs-vhost").value;
      const defs = await run(() => api(v ? `definitions/${enc(v)}` : "definitions"));
      if (!defs) return;
      const date = new Date().toISOString().slice(0, 10);
      const host = (ctx.state.overview.node || "bunnymq").replace(/[^\w.-]/g, "_");
      download(`${host}${v ? "_" + v.replace(/[^\w.-]/g, "_") : ""}_${date}.json`, JSON.stringify(defs, null, 2));
    },
  },
  forms: {
    async importDefs(form, ctx) {
      const file = form.file.files[0];
      if (!file) throw new Error("Choose a definitions file");
      const text = await file.text();
      JSON.parse(text);
      const v = form.vhost.value;
      await api(v ? `definitions/${enc(v)}` : "definitions", { method: "POST", body: text });
      toast("Definitions imported");
      ctx.refresh(true);
    },
  },
};

function nodeTable(nodes) {
  return html`<div class="table-wrap"><table class="list"><thead><tr>
    <th>Name</th><th>File descriptors</th><th>Socket descriptors</th><th>Goroutines</th><th>Memory</th><th>Disk space</th><th>Uptime</th><th>Info</th></tr></thead>
    <tbody>${nodes.map((n) => html`<tr>
      <td><b>${n.name}</b><div class="muted small">${n.type} · ${n.os?.name || ""}/${n.os?.arch || ""}</div></td>
      <td>${meter(n.fd_used, n.fd_total, `${fmtNum(n.fd_used)} / ${fmtNum(n.fd_total)}`)}</td>
      <td>${meter(n.sockets_used, n.sockets_total, `${fmtNum(n.sockets_used)} / ${fmtNum(n.sockets_total)}`)}</td>
      <td>${meter(n.proc_used, n.proc_total, `${fmtNum(n.proc_used)}`)}</td>
      <td>${meter(n.mem_used, n.mem_limit, `${fmtBytes(n.mem_used)} / ${fmtBytes(n.mem_limit)} high watermark`, n.mem_alarm)}</td>
      <td>${meter(n.disk_free_limit, n.disk_free, `${fmtBytes(n.disk_free)} free (limit ${fmtBytes(n.disk_free_limit)})`, n.disk_free_alarm)}</td>
      <td>${fmtDuration(n.uptime)}</td>
      <td>${n.mem_alarm ? tag("memory alarm", "err") : ""}${n.disk_free_alarm ? tag("disk alarm", "err") : ""}
        ${tag(n.rates_mode || "basic")} ${tag(`${n.processors} CPUs`)}</td>
    </tr>`)}</tbody></table></div>`;
}

function definitionsPanel(ctx) {
  const opts = html`<option value="">All virtual hosts</option>${ctx.state.vhosts.map((v) => html`<option>${v.name}</option>`)}`;
  return html`<div class="grid2">
    <section class="panel"><h2>Export definitions</h2>
      <p class="muted">Users, virtual hosts, permissions, policies, exchanges, queues and bindings as JSON.</p>
      <div class="row"><select id="defs-vhost">${opts}</select><button class="button" data-action="exportDefs">Download definitions</button></div>
    </section>
    <section class="panel"><h2>Import definitions</h2>
      <form data-form="importDefs" class="row">
        <input type="file" name="file" accept=".json,application/json" required>
        <select name="vhost">${opts}</select>
        <button class="button">Upload definitions</button>
      </form>
    </section></div>`;
}

// ---- connections -----------------------------------------------------------

function clientName(c) {
  const p = c.client_properties || {};
  const name = [p.product, p.version].filter(Boolean).join(" ");
  return name || "";
}

const connections = withLists({
  title: "Connections",
  async render(ctx) {
    const env = await fetchList(ctx, "connections", "connections");
    const cols = [
      ["Name", "name", (c) => html`${connLink(c.name)}${c.user_provided_name ? html`<div class="muted small">${c.user_provided_name}</div>` : ""}`],
      ["Virtual host", "vhost", (c) => c.vhost],
      ["User", "user", (c) => c.user],
      ["State", "state", (c) => stateTag(c.state)],
      ["Protocol", "protocol", (c) => html`${c.protocol}${c.ssl ? tag("TLS", "ok") : ""}`],
      ["Client", null, (c) => clientName(c)],
      ["Channels", "channels", (c) => fmtNum(c.channels), "num"],
      ["From client", "recv_oct", (c) => rateBytes(c, "recv_oct"), "num"],
      ["To client", "send_oct", (c) => rateBytes(c, "send_oct"), "num"],
      ["Connected", "connected_at", (c) => fmtTime(c.connected_at)],
    ];
    return html`<section class="panel">
      ${listControls(ctx, "connections", env, "connections")}
      <div id="conn-list" data-live>${table(ctx, "connections", cols, env.items || [], "No connections")}</div></section>`;
  },
});

// ---- stream connections (rabbitmq_stream_management) ----------------------

const streamConnections = withLists({
  title: "Stream Connections",
  async render(ctx) {
    const env = await fetchList(ctx, "sconns", "stream/connections");
    const cols = [
      ["Name", "name", (c) => html`${connLink(c.name)}${c.user_provided_name ? html`<div class="muted small">${c.user_provided_name}</div>` : ""}`],
      ["Virtual host", "vhost", (c) => c.vhost],
      ["User", "user", (c) => c.user],
      ["State", "state", (c) => stateTag(c.state)],
      ["TLS", "ssl", (c) => yes(c.ssl)],
      ["Client", null, (c) => clientName(c)],
      ["From client", "recv_oct", (c) => rateBytes(c, "recv_oct"), "num"],
      ["To client", "send_oct", (c) => rateBytes(c, "send_oct"), "num"],
      ["Connected", "connected_at", (c) => fmtTime(c.connected_at)],
    ];
    return html`<section class="panel">
      ${listControls(ctx, "sconns", env, "stream connections")}
      <div id="sconn-list" data-live>${table(ctx, "sconns", cols, env.items || [], "No stream connections")}</div></section>`;
  },
});

// publishersTable and streamConsumersTable render the stream protocol
// publishers and consumers of a connection or a stream; withStream adds the
// stream column, withConnection the connection column.
export function publishersTable(ctx, rows, { withStream = true, withConnection = true } = {}) {
  return table(ctx, null, [
    ...(withConnection ? [["Connection", null, (p) => connLink(p.connection_details?.name || "")]] : []),
    ["Publisher id", null, (p) => p.publisher_id, "num"],
    ...(withStream ? [["Stream", null, (p) => queueLink(p.queue.vhost, p.queue.name)]] : []),
    ["Reference", null, (p) => (p.reference ? html`<code>${p.reference}</code>` : "")],
    ["Published", null, (p) => fmtNum(p.published), "num"],
    ["Confirmed", null, (p) => fmtNum(p.confirmed), "num"],
    ["Errored", null, (p) => fmtNum(p.errored), "num"],
  ], rows, "No publishers");
}

export function streamConsumersTable(ctx, rows, { withStream = true, withConnection = true } = {}) {
  return table(ctx, null, [
    ...(withConnection ? [["Connection", null, (c) => connLink(c.connection_details?.name || "")]] : []),
    ["Subscription id", null, (c) => c.subscription_id, "num"],
    ...(withStream ? [["Stream", null, (c) => queueLink(c.queue.vhost, c.queue.name)]] : []),
    ["Active", null, (c) => stateTag(c.activity_status || (c.active ? "up" : "waiting"))],
    ["Credits", null, (c) => fmtNum(c.credits), "num"],
    ["Consumed", null, (c) => fmtNum(c.consumed), "num"],
    ["Offset", null, (c) => fmtNum(c.offset), "num"],
    ["Offset lag", null, (c) => fmtNum(c.offset_lag), "num"],
    ["Properties", null, (c) => (Object.keys(c.properties || {}).length ? html`<code>${JSON.stringify(c.properties)}</code>` : "")],
  ], rows, "No consumers");
}

function rateBytes(obj, key) {
  const r = rate(obj, key);
  return html`${r !== null ? `${fmtBytes(r)}/s` : ""}<div class="muted small">${fmtBytes(obj[key])}</div>`;
}

export function stateTag(s) {
  if (!s) return "";
  const kind = s === "running" || s === "up" ? "ok" : s === "blocked" || s === "blocking" || s === "flow" ? "warn" : s === "idle" ? "muted" : "err";
  return tag(s, kind);
}

const connection = {
  title: (ctx) => `Connection ${ctx.params.name}`,
  async render(ctx) {
    const name = ctx.params.name;
    const [c, channels] = await Promise.all([api(`connections/${enc(name)}?${HISTORY}`), api(`connections/${enc(name)}/channels`).catch(() => [])]);
    const p = c.client_properties || {};
    const stream = c.protocol === "stream" && ctx.state.streamMgmt;
    let pubs = [], cons = [];
    if (stream) {
      const sbase = `stream/connections/${enc(c.vhost)}/${enc(name)}`;
      [pubs, cons] = await Promise.all([api(`${sbase}/publishers`).catch(() => []), api(`${sbase}/consumers`).catch(() => [])]);
    }
    return html`
      <div class="crumbs"><a href="#/connections">Connections</a> / <b>${name}</b></div>
      <div class="grid2">
        <section class="panel" id="conn-props" data-live><h2>Details</h2>${props([
          ["User", c.user],
          ["Virtual host", c.vhost],
          ["Protocol", c.protocol],
          ["State", stateTag(c.state)],
          ["TLS", yes(c.ssl)],
          ["Authentication", c.auth_mechanism],
          ["Connected at", fmtTime(c.connected_at)],
          ["Client address", `${c.peer_host}:${c.peer_port}`],
          ["Server address", `${c.host}:${c.port}`],
          ["Heartbeat", c.timeout ? `${c.timeout} s` : "disabled"],
          ["Frame max", c.frame_max ? `${fmtNum(c.frame_max)} bytes` : ""],
          ["Channel max", c.channel_max ? fmtNum(c.channel_max) : ""],
          ["Received", `${fmtBytes(c.recv_oct)} (${fmtNum(c.recv_cnt)} reads)`],
          ["Sent", `${fmtBytes(c.send_oct)} (${fmtNum(c.send_cnt)} writes)`],
          ["Connection name", c.user_provided_name],
        ])}</section>
        <section class="panel"><h2>Client properties</h2>${kvTable(p)}</section>
      </div>
      <section class="panel" id="conn-traffic" data-live><h2>Data rates</h2>${trafficChart(c)}</section>
      ${stream
        ? html`<section class="panel" id="conn-publishers" data-live><h2>Publishers</h2>${publishersTable(ctx, pubs, { withConnection: false })}</section>
          <section class="panel" id="conn-consumers" data-live><h2>Consumers</h2>${streamConsumersTable(ctx, cons, { withConnection: false })}</section>`
        : html`<section class="panel" id="conn-channels" data-live><h2>Channels</h2>${channelTable(ctx, null, channels)}</section>`}
      ${c.details && Object.keys(c.details).length ? html`<section class="panel"><h2>Protocol details</h2>${kvTable(c.details)}</section>` : ""}
      <section class="panel"><h2>Close this connection</h2>
        <form data-form="close" class="row"><label>Reason <input name="reason" value="Closed via management plugin" size="40"></label>
        <button class="button danger">Force close</button></form></section>`;
  },
  forms: {
    async close(form, ctx) {
      if (!(await confirmDialog("Close this connection? Clients may reconnect.", "Close"))) return false;
      await api(`connections/${enc(ctx.params.name)}`, { method: "DELETE", headers: { "X-Reason": form.reason.value } });
      toast("Connection closed");
      ctx.go("#/connections");
    },
  },
};

function trafficChart(c) {
  if (!fromSamples(`conn-${c.name}`, { recv: c.recv_oct_details, send: c.send_oct_details }, { counters: true })) {
    sample(`conn-${c.name}`, { recv: c.recv_oct || 0, send: c.send_oct || 0 }, { counters: true });
  }
  return chart(`conn-${c.name}`, [["recv", "From client (B/s)"], ["send", "To client (B/s)"]], { rate: true, wide: true });
}

// ---- channels --------------------------------------------------------------

function channelMode(ch) {
  return [ch.confirm ? tag("C", "ok") : "", ch.transactional ? tag("T", "warn") : ""];
}

function channelTable(ctx, key, rows) {
  return table(ctx, key, [
    ["Channel", "name", (ch) => chanLink(ch.name)],
    ["Virtual host", "vhost", (ch) => ch.vhost],
    ["User", "user", (ch) => ch.user],
    ["Mode", null, (ch) => channelMode(ch)],
    ["State", "state", (ch) => stateTag(ch.state)],
    ["Unconfirmed", "messages_unconfirmed", (ch) => fmtNum(ch.messages_unconfirmed), "num"],
    ["Prefetch", "prefetch_count", (ch) => fmtNum(ch.prefetch_count), "num"],
    ["Unacked", "messages_unacknowledged", (ch) => fmtNum(ch.messages_unacknowledged), "num"],
    ["Consumers", "consumer_count", (ch) => fmtNum(ch.consumer_count), "num"],
  ], rows, "No channels");
}

const channels = withLists({
  title: "Channels",
  async render(ctx) {
    const env = await fetchList(ctx, "channels", "channels", { scoped: false });
    let items = env.items || [];
    if (ctx.state.vhost) items = items.filter((c) => c.vhost === ctx.state.vhost);
    return html`<section class="panel">${listControls(ctx, "channels", env, "channels")}
      <p class="muted small">Mode: ${tag("C", "ok")} publisher confirms, ${tag("T", "warn")} transactional.</p>
      <div id="chan-list" data-live>${channelTable(ctx, "channels", items)}</div></section>`;
  },
});

const channel = {
  title: (ctx) => `Channel ${ctx.params.name}`,
  async render(ctx) {
    const ch = await api(`channels/${enc(ctx.params.name)}`);
    const consumers = ch.consumer_details || [];
    return html`
      <div class="crumbs"><a href="#/channels">Channels</a> / <b>${ch.name}</b></div>
      <section class="panel" id="chan-props" data-live><h2>Details</h2>${props([
        ["Connection", connLink(ch.connection_details?.name || "")],
        ["Number", ch.number],
        ["User", ch.user],
        ["Virtual host", ch.vhost],
        ["State", stateTag(ch.state)],
        ["Mode", channelMode(ch)],
        ["Prefetch count", fmtNum(ch.prefetch_count)],
        ["Global prefetch count", fmtNum(ch.global_prefetch_count)],
        ["Messages unacknowledged", fmtNum(ch.messages_unacknowledged)],
        ["Messages unconfirmed", fmtNum(ch.messages_unconfirmed)],
        ["Messages uncommitted", fmtNum(ch.messages_uncommitted)],
        ["Acks uncommitted", fmtNum(ch.acks_uncommitted)],
      ])}</section>
      <section class="panel" id="chan-consumers" data-live><h2>Consumers</h2>${table(ctx, null, [
        ["Consumer tag", null, (c) => html`<code>${c.consumer_tag}</code>`],
        ["Queue", null, (c) => queueLink(c.queue?.vhost, c.queue?.name)],
        ["Ack required", null, (c) => yes(c.ack_required)],
        ["Exclusive", null, (c) => yes(c.exclusive)],
        ["Prefetch", null, (c) => fmtNum(c.prefetch_count), "num"],
        ["Active", null, (c) => stateTag(c.activity_status || (c.active ? "up" : "waiting"))],
        ["Arguments", null, (c) => (Object.keys(c.arguments || {}).length ? html`<code>${JSON.stringify(c.arguments)}</code>` : "")],
      ], consumers, "No consumers")}</section>`;
  },
};

// ---- other protocols -------------------------------------------------------

const protocols = {
  title: "Protocols",
  async render(ctx) {
    const [mqtt, stomp, links] = await Promise.all([
      api("mqtt/sessions").catch(() => ({})),
      api("stomp/subscriptions").catch(() => []),
      api("amqp10/links").catch(() => []),
    ]);
    const vh = ctx.state.vhost;
    const only = (rows) => (vh ? rows.filter((r) => !r.vhost || r.vhost === vh) : rows);
    const sessions = only(mqtt.sessions || []);
    return html`
      <section class="panel" id="p-mqtt" data-live><h2>MQTT sessions</h2>${table(ctx, null, [
        ["Client ID", null, (s) => html`<code>${s.client_id}</code>`],
        ["User", null, (s) => s.user],
        ["Virtual host", null, (s) => s.vhost],
        ["Version", null, (s) => tag(s.protocol)],
        ["Clean session", null, (s) => yes(s.clean_session)],
        ["Keep-alive", null, (s) => (s.keep_alive ? `${s.keep_alive} s` : "")],
        ["Subscriptions", null, (s) => (s.subscriptions || []).map((t) => html`<span class="arg">${typeof t === "string" ? t : `${t.topic} q${t.qos ?? ""}`}</span>`)],
      ], sessions, "No MQTT sessions")}
      ${(mqtt.queues || []).length ? html`<h3>Session queues</h3>${table(ctx, null, [
        ["Queue", null, (q) => queueLink(q.vhost, q.name)],
        ["Virtual host", null, (q) => q.vhost],
        ["Ready", null, (q) => fmtNum(q.messages_ready), "num"],
        ["Unacked", null, (q) => fmtNum(q.messages_unacknowledged), "num"],
        ["Consumers", null, (q) => fmtNum(q.consumers), "num"],
      ], only(mqtt.queues))}` : ""}</section>
      <section class="panel" id="p-stomp" data-live><h2>STOMP subscriptions</h2>${subTable(ctx, only(stomp), "No STOMP subscriptions")}</section>
      <section class="panel" id="p-amqp10" data-live><h2>AMQP 1.0 links</h2>${subTable(ctx, only(links), "No AMQP 1.0 links")}</section>`;
  },
};

function subTable(ctx, rows, empty) {
  return table(ctx, null, [
    ["Destination", null, (s) => html`<code>${s.destination}</code>`],
    ["Queue", null, (s) => (s.queue ? queueLink(s.vhost || "/", s.queue) : "")],
    ["Virtual host", null, (s) => s.vhost],
    ["User", null, (s) => s.user],
    ["Connection", null, (s) => s.connection_id],
    ["Consumer tag", null, (s) => html`<code>${s.consumer_tag}</code>`],
    ["State", null, (s) => stateTag(s.state)],
    ["Since", null, (s) => fmtTime(s.since)],
  ], rows, empty);
}

// ---- routes ----------------------------------------------------------------

export const routes = [
  { path: ["overview"], view: overview },
  { path: ["connections"], view: connections },
  { path: ["connections", ":name"], view: connection },
  { path: ["stream-connections"], view: streamConnections },
  { path: ["channels"], view: channels },
  { path: ["channels", ":name"], view: channel },
  { path: ["exchanges"], view: exchangesView },
  { path: ["exchanges", ":vhost", ":name"], view: exchangeView },
  { path: ["queues"], view: queuesView },
  { path: ["queues", ":vhost", ":name"], view: queueView },
  { path: ["protocols"], view: protocols },
  ...adminRoutes,
];

export { raw, fmtRate };
