// Exchange and queue views: lists, declaration forms, details, bindings,
// publishing and fetching messages.

import {
  api, enc, html, fmtNum, fmtBytes, fmtTime, tag, yes, props, kvTable, argTags, argEditor, readArgs,
  toast, confirmDialog, formData, bindArgEditors,
} from "./core.js";
import { fetchList, listControls, table, withLists, rate } from "./lists.js";
import { queueLink, exchangeLink, chanLink, connLink, rateChart, queuedChart, stateTag, publishersTable, streamConsumersTable } from "./views.js";
import { fmtRate } from "./core.js";
import { HISTORY } from "./charts.js";

const urlName = (n) => enc(n || "amq.default");
const realName = (n) => (n === "amq.default" ? "" : n);

function features(o) {
  return html`${o.durable ? tag("D", "ok") : ""}${o.auto_delete ? tag("AD", "warn") : ""}${o.internal ? tag("I") : ""}${o.exclusive ? tag("Excl", "warn") : ""}${argTags(o.arguments)}${o.policy ? tag(o.policy, "policy") : ""}`;
}

const legend = html`<p class="muted small">Features: ${tag("D", "ok")} durable, ${tag("AD", "warn")} auto-delete, ${tag("I")} internal, ${tag("Excl", "warn")} exclusive; hover an argument for its value.</p>`;

function vhostSelect(ctx, name = "vhost") {
  return html`<select name="${name}">${ctx.state.vhosts.map((v) => html`<option ${v.name === (ctx.state.vhost || "/") ? "selected" : ""}>${v.name}</option>`)}</select>`;
}

const rateCell = (r) => (r === null ? "" : fmtRate(r));

// ---- exchanges -------------------------------------------------------------

export const exchangesView = withLists({
  title: "Exchanges",
  async render(ctx) {
    const env = await fetchList(ctx, "exchanges", "exchanges");
    const cols = [
      ["Virtual host", "vhost", (e) => e.vhost],
      ["Name", "name", (e) => exchangeLink(e.vhost, e.name)],
      ["Type", "type", (e) => e.type],
      ["Features", null, (e) => features(e)],
      ["Message rate in", null, (e) => rateCell(rate(e.message_stats, "publish_in")), "num"],
      ["Message rate out", null, (e) => rateCell(rate(e.message_stats, "publish_out")), "num"],
    ];
    const types = (ctx.state.overview.exchange_types || []).map((t) => t.name);
    return html`<section class="panel">${listControls(ctx, "exchanges", env, "exchanges")}
      <div id="ex-list" data-live>${table(ctx, "exchanges", cols, env.items || [], "No exchanges")}</div>${legend}</section>
      <details class="panel"><summary><h2>Add a new exchange</h2></summary>
        <form data-form="add" class="form">
          <label>Virtual host ${vhostSelect(ctx)}</label>
          <label>Name <input name="name" required></label>
          <label>Type <select name="type">${types.map((t) => html`<option>${t}</option>`)}</select></label>
          <label>Durability <select name="durable"><option value="true">Durable</option><option value="false">Transient</option></select></label>
          <label>Auto delete <select name="auto_delete"><option value="false">No</option><option value="true">Yes</option></select></label>
          <label>Internal <select name="internal"><option value="false">No</option><option value="true">Yes</option></select></label>
          <div class="field"><span>Arguments</span>${argEditor("args", [["alternate-exchange", "string", "Alternate exchange"], ["x-delayed-type", "string", "Delayed type"]])}</div>
          <div><button class="button">Add exchange</button></div>
        </form></details>`;
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      await api(`exchanges/${enc(d.vhost)}/${enc(d.name)}`, {
        method: "PUT",
        body: { type: d.type, durable: d.durable === "true", auto_delete: d.auto_delete === "true", internal: d.internal === "true", arguments: readArgs(form, "args") },
      });
      toast(`Exchange ${d.name} declared`);
      ctx.refresh(true);
    },
  },
});

export const exchangeView = {
  title: (ctx) => `Exchange ${realName(ctx.params.name) || "(AMQP default)"}`,
  async render(ctx) {
    const { vhost, name } = ctx.params;
    const base = `exchanges/${enc(vhost)}/${urlName(name)}`;
    const isDefault = realName(name) === "";
    const [e, src, dst] = await Promise.all([
      api(`${base}?${HISTORY}`),
      isDefault ? [] : api(`${base}/bindings/source`),
      isDefault ? [] : api(`${base}/bindings/destination`),
    ]);
    return html`
      <div class="crumbs"><a href="#/exchanges">Exchanges</a> / <span class="muted">virtual host</span> <code>${vhost}</code> / <b>${e.name || "(AMQP default)"}</b></div>
      <div class="grid2">
        <section class="panel"><h2>Details</h2>${props([
          ["Type", e.type],
          ["Features", features(e)],
          ["Policy", e.policy],
          ["Arguments", Object.keys(e.arguments || {}).length ? kvTable(e.arguments) : ""],
          ["Delayed messages", e.messages_delayed !== undefined ? fmtNum(e.messages_delayed) : ""],
        ])}</section>
        <section class="panel" id="ex-rates" data-live><h2>Message rates</h2>${rateChart(`ex-${vhost}-${name}`, e.message_stats || {})}</section>
      </div>
      ${isDefault ? html`<section class="panel"><p class="muted">The default exchange is implicitly bound to every queue, with a routing key equal to the queue name. It is not possible to bind to it or unbind from it.</p></section>` : html`
      <section class="panel" id="ex-bindings" data-live><h2>Bindings</h2>
        <h3>This exchange routes to</h3>${bindingTable(ctx, src, "destination")}
        ${dst.length ? html`<h3>Routed to this exchange from</h3>${bindingTable(ctx, dst, "source")}` : ""}
      </section>
      <section class="panel"><h2>Add binding from this exchange</h2>
        <form data-form="bind" class="form">
          <label>To <span class="row"><select name="kind"><option value="q">Queue</option><option value="e">Exchange</option></select>
            <input name="dest" required placeholder="name"></span></label>
          <label>Routing key <input name="routing_key"></label>
          <div class="field"><span>Arguments</span>${argEditor("bargs", [["x-match", "string", "x-match"]])}</div>
          <div><button class="button">Bind</button></div>
        </form></section>`}
      ${publishForm(ctx, isDefault)}
      ${isDefault || e.name.startsWith("amq.") ? "" : html`<section class="panel"><h2>Delete this exchange</h2>
        <div class="row"><label class="check"><input type="checkbox" id="if-unused"> Only if unused</label>
        <button class="button danger" data-action="delete">Delete</button></div></section>`}`;
  },
  actions: {
    async delete(el, ctx) {
      const { vhost, name } = ctx.params;
      if (!(await confirmDialog(`Delete exchange ${name}?`))) return;
      const q = document.getElementById("if-unused").checked ? "?if-unused=true" : "";
      await api(`exchanges/${enc(vhost)}/${urlName(name)}${q}`, { method: "DELETE" })
        .then(() => {
          toast("Exchange deleted");
          ctx.go("#/exchanges");
        })
        .catch((e) => toast(e.message, "err"));
    },
    unbind: unbindAction,
  },
  forms: {
    async bind(form, ctx) {
      const { vhost, name } = ctx.params;
      const d = formData(form);
      await api(`bindings/${enc(vhost)}/e/${enc(name)}/${d.kind}/${enc(d.dest)}`, {
        method: "POST",
        body: { routing_key: d.routing_key, arguments: readArgs(form, "bargs") },
      });
      toast("Binding added");
      ctx.refresh(true);
    },
    publish: (form, ctx) => publish(form, ctx, ctx.params.vhost, realName(ctx.params.name), form.routing_key.value),
  },
};

function bindingTable(ctx, rows, side) {
  return table(ctx, null, [
    [side === "destination" ? "To" : "From", null, (b) => {
      const n = b[side];
      const type = side === "destination" ? b.destination_type : "exchange";
      return html`${type === "queue" ? queueLink(b.vhost, n) : exchangeLink(b.vhost, n)} <span class="muted small">${type}</span>`;
    }],
    ["Routing key", null, (b) => html`<code>${b.routing_key}</code>`],
    ["Arguments", null, (b) => (Object.keys(b.arguments || {}).length ? html`<code>${JSON.stringify(b.arguments)}</code>` : "")],
    ["", null, (b) => (b.source === "" ? html`<span class="muted small">default binding</span>` : html`<button class="button small ghost" data-action="unbind"
        data-vhost="${b.vhost}" data-source="${b.source}" data-kind="${b.destination_type === "queue" ? "q" : "e"}" data-dest="${b.destination}" data-props="${b.properties_key}">Unbind</button>`)],
  ], rows, "No bindings");
}

async function unbindAction(el, ctx) {
  const d = el.dataset;
  if (!(await confirmDialog(`Remove the binding from ${d.source} to ${d.dest}?`, "Unbind"))) return;
  try {
    await api(`bindings/${enc(d.vhost)}/e/${enc(d.source)}/${d.kind}/${enc(d.dest)}/${enc(d.props)}`, { method: "DELETE" });
    toast("Binding removed");
    ctx.refresh(true);
  } catch (e) {
    toast(e.message, "err");
  }
}

// ---- publishing ------------------------------------------------------------

function publishForm(ctx, isDefault, queueName) {
  return html`<details class="panel"><summary><h2>Publish message</h2></summary>
    <form data-form="publish" class="form" data-reset="false">
      ${queueName !== undefined
        ? html`<p class="muted">The message is published to the default exchange with routing key <code>${queueName}</code>, routing it to this queue.</p><input type="hidden" name="routing_key" value="${queueName}">`
        : html`<label>Routing key <input name="routing_key" ${isDefault ? "required" : ""}></label>`}
      <label>Delivery mode <select name="delivery_mode"><option value="1">1 - Non-persistent</option><option value="2">2 - Persistent</option></select></label>
      <div class="field"><span>Headers</span>${argEditor("headers")}</div>
      <div class="field"><span>Properties</span>${argEditor("props", [
        ["content_type", "string"], ["content_encoding", "string"], ["priority", "number"], ["correlation_id", "string"],
        ["reply_to", "string"], ["expiration", "string"], ["message_id", "string"], ["timestamp", "number"], ["type", "string"],
        ["user_id", "string"], ["app_id", "string"],
      ])}</div>
      <label class="wide">Payload <textarea name="payload" rows="5"></textarea></label>
      <label>Payload encoding <select name="payload_encoding"><option value="string">String (default)</option><option value="base64">Base64</option></select></label>
      <div><button class="button">Publish message</button></div>
    </form></details>`;
}

async function publish(form, ctx, vhost, exchange, routingKey) {
  const properties = { delivery_mode: Number(form.delivery_mode.value), ...readArgs(form, "props") };
  const headers = readArgs(form, "headers");
  if (Object.keys(headers).length) properties.headers = headers;
  const res = await api(`exchanges/${enc(vhost)}/${urlName(exchange)}/publish`, {
    method: "POST",
    body: { properties, routing_key: routingKey, payload: form.payload.value, payload_encoding: form.payload_encoding.value },
  });
  if (res && res.routed === false) toast("Message published, but not routed", "warn");
  else toast("Message published");
  return true;
}

// ---- queues ----------------------------------------------------------------

const queuePresets = {
  classic: [
    ["x-message-ttl", "number", "Message TTL"], ["x-expires", "number", "Auto expire"], ["x-max-length", "number", "Max length"],
    ["x-max-length-bytes", "number", "Max length bytes"], ["x-overflow", "string", "Overflow behaviour"],
    ["x-dead-letter-exchange", "string", "Dead letter exchange"], ["x-dead-letter-routing-key", "string", "Dead letter routing key"],
    ["x-single-active-consumer", "boolean", "Single active consumer"], ["x-max-priority", "number", "Maximum priority"],
  ],
  quorum: [
    ["x-message-ttl", "number", "Message TTL"], ["x-expires", "number", "Auto expire"], ["x-max-length", "number", "Max length"],
    ["x-max-length-bytes", "number", "Max length bytes"], ["x-delivery-limit", "number", "Delivery limit"], ["x-overflow", "string", "Overflow behaviour"],
    ["x-dead-letter-exchange", "string", "Dead letter exchange"], ["x-dead-letter-routing-key", "string", "Dead letter routing key"],
    ["x-dead-letter-strategy", "string", "Dead letter strategy"], ["x-single-active-consumer", "boolean", "Single active consumer"],
  ],
  stream: [
    ["x-max-length-bytes", "number", "Max length bytes"], ["x-max-age", "string", "Max time retention"],
    ["x-stream-max-segment-size-bytes", "number", "Max segment size in bytes"], ["x-stream-filter-size-bytes", "number", "Filter size (per chunk) in bytes"],
  ],
};

export const queuesView = withLists({
  title: "Queues and Streams",
  async render(ctx) {
    const env = await fetchList(ctx, "queues", "queues");
    const cols = [
      ["Virtual host", "vhost", (q) => q.vhost],
      ["Name", "name", (q) => queueLink(q.vhost, q.name)],
      ["Type", "type", (q) => tag(q.type || "classic", q.type || "classic")],
      ["Features", null, (q) => features(q)],
      ["State", "state", (q) => stateTag(q.state)],
      ["Ready", "messages_ready", (q) => fmtNum(q.messages_ready), "num"],
      ["Unacked", "messages_unacknowledged", (q) => fmtNum(q.messages_unacknowledged), "num"],
      ["Total", "messages", (q) => fmtNum(q.messages), "num"],
      ["Consumers", "consumers", (q) => fmtNum(q.consumers), "num"],
      ["Incoming", null, (q) => rateCell(rate(q.message_stats, "publish")), "num"],
      ["Deliver / get", null, (q) => rateCell(rate(q.message_stats, "deliver_get")), "num"],
      ["Ack", null, (q) => rateCell(rate(q.message_stats, "ack")), "num"],
    ];
    const dqt = (ctx.state.vhosts.find((v) => v.name === (ctx.state.vhost || "/")) || {}).default_queue_type || "classic";
    return html`<section class="panel">${listControls(ctx, "queues", env, "queues")}
      <div id="q-list" data-live>${table(ctx, "queues", cols, env.items || [], "No queues")}</div>${legend}</section>
      <details class="panel"><summary><h2>Add a new queue</h2></summary>
        <form data-form="add" class="form">
          <label>Virtual host ${vhostSelect(ctx)}</label>
          <label>Type <select name="type" data-change="qtype">${["classic", "quorum", "stream"].map((t) => html`<option value="${t}" ${t === dqt ? "selected" : ""}>${t[0].toUpperCase() + t.slice(1)}</option>`)}</select></label>
          <label>Name <input name="name" required></label>
          <label class="classic-only">Durability <select name="durable"><option value="true">Durable</option><option value="false">Transient</option></select></label>
          <label class="classic-only">Auto delete <select name="auto_delete"><option value="false">No</option><option value="true">Yes</option></select></label>
          <div class="field"><span>Arguments</span><div id="qargs">${argEditor("qargs", queuePresets[dqt])}</div></div>
          <div><button class="button">Add queue</button></div>
        </form></details>`;
  },
  after(root) {
    const sel = root.querySelector('[data-change="qtype"]');
    if (sel) toggleClassic(root, sel.value);
  },
  changes: {
    qtype(el) {
      const box = document.getElementById("qargs");
      box.innerHTML = argEditor("qargs", queuePresets[el.value]).toString();
      bindArgEditors(box);
      toggleClassic(document, el.value);
    },
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      const args = readArgs(form, "qargs");
      if (d.type !== "classic") args["x-queue-type"] = d.type;
      const classic = d.type === "classic";
      await api(`queues/${enc(d.vhost)}/${enc(d.name)}`, {
        method: "PUT",
        body: { durable: classic ? d.durable === "true" : true, auto_delete: classic && d.auto_delete === "true", arguments: args },
      });
      toast(`Queue ${d.name} declared`);
      ctx.refresh(true);
    },
  },
});

function toggleClassic(root, type) {
  root.querySelectorAll(".classic-only").forEach((el) => {
    el.hidden = type !== "classic";
  });
}

export const queueView = {
  title: (ctx) => `Queue ${ctx.params.name}`,
  async render(ctx) {
    const { vhost, name } = ctx.params;
    const base = `queues/${enc(vhost)}/${enc(name)}`;
    const [q, bindings] = await Promise.all([api(`${base}?${HISTORY}`), api(`${base}/bindings`)]);
    const stream = q.type === "stream";
    const streamMgmt = stream && ctx.state.streamMgmt;
    let pubs = [], scons = [];
    if (streamMgmt) {
      [pubs, scons] = await Promise.all([
        api(`stream/publishers/${enc(vhost)}/${enc(name)}`).catch(() => []),
        api(`stream/consumers/${enc(vhost)}/${enc(name)}`).catch(() => []),
      ]);
    }
    const consumers = q.consumer_details || [];
    return html`
      <div class="crumbs"><a href="#/queues">Queues and Streams</a> / <span class="muted">virtual host</span> <code>${vhost}</code> / <b>${q.name}</b> ${tag(q.type || "classic", q.type || "classic")}</div>
      <div class="grid2">
        <section class="panel" id="q-props" data-live><h2>Details</h2>${props([
          ["Features", features(q)],
          ["Policy", q.policy],
          ["Operator policy", q.operator_policy],
          ["Effective policy definition", Object.keys(q.effective_policy_definition || {}).length ? kvTable(q.effective_policy_definition) : ""],
          ["State", stateTag(q.state)],
          ["Node", q.node],
          ["Consumers", fmtNum(q.consumers)],
          ["Consumer capacity", q.consumers ? `${Math.round((q.consumer_capacity || 0) * 100)}%` : ""],
          ["Exclusive consumer", q.exclusive_consumer_tag],
          ["Idle since", fmtTime(q.idle_since)],
          ...(stream ? [["Segments", q.segments !== undefined ? fmtNum(q.segments) : ""], ["First message", fmtTime(q.first_timestamp)],
            ["Leader", q.leader]] : []),
          ["Arguments", Object.keys(q.arguments || {}).length ? kvTable(q.arguments) : ""],
        ])}</section>
        <section class="panel" id="q-counts" data-live><h2>Messages</h2>
          <table class="list counts"><thead><tr><th></th><th class="num">Total</th><th class="num">Ready</th><th class="num">Unacked</th>
            ${stream ? "" : html`<th class="num">In memory</th><th class="num">Paged out</th>`}</tr></thead>
          <tbody><tr><th>Messages</th><td class="num">${fmtNum(q.messages)}</td><td class="num">${fmtNum(q.messages_ready)}</td><td class="num">${fmtNum(q.messages_unacknowledged)}</td>
            ${stream ? "" : html`<td class="num">${fmtNum(q.messages_ram)}</td><td class="num">${fmtNum(q.messages_paged_out)}</td>`}</tr>
          ${stream ? "" : html`<tr><th>Bytes</th><td class="num">${fmtBytes(q.message_bytes)}</td><td class="num">${fmtBytes(q.message_bytes_ready)}</td><td class="num">${fmtBytes(q.message_bytes_unacknowledged)}</td>
            <td class="num">${fmtBytes(q.message_bytes_ram)}</td><td class="num">${fmtBytes(q.message_bytes_paged_out)}</td></tr>`}</tbody></table>
        </section>
      </div>
      <div class="grid2">
        <section class="panel" id="q-queued" data-live><h2>Queued messages</h2>${queuedChart(`q-${vhost}-${name}`, q)}</section>
        <section class="panel" id="q-rates" data-live><h2>Message rates</h2>${rateChart(`qr-${vhost}-${name}`, q.message_stats || {})}</section>
      </div>
      <section class="panel" id="q-consumers" data-live><h2>Consumers</h2>${table(ctx, null, [
        ["Channel", null, (c) => (c.channel_details?.name ? chanLink(c.channel_details.name) : "")],
        ["Connection", null, (c) => (c.channel_details?.connection_name ? connLink(c.channel_details.connection_name) : "")],
        ["Consumer tag", null, (c) => html`<code>${c.consumer_tag}</code>`],
        ["Ack required", null, (c) => yes(c.ack_required)],
        ["Exclusive", null, (c) => yes(c.exclusive)],
        ["Prefetch", null, (c) => fmtNum(c.prefetch_count), "num"],
        ["Active", null, (c) => stateTag(c.activity_status || (c.active ? "up" : "waiting"))],
        ["Arguments", null, (c) => (Object.keys(c.arguments || {}).length ? html`<code>${JSON.stringify(c.arguments)}</code>` : "")],
      ], consumers, "No consumers")}</section>
      ${streamMgmt ? html`<section class="panel" id="q-publishers" data-live><h2>Stream publishers</h2>${publishersTable(ctx, pubs, { withStream: false })}</section>
        <section class="panel" id="q-stream-consumers" data-live><h2>Stream consumers</h2>${streamConsumersTable(ctx, scons, { withStream: false })}</section>` : ""}
      <section class="panel" id="q-bindings" data-live><h2>Bindings</h2>${table(ctx, null, [
        ["From", null, (b) => (b.source === "" ? html`<span class="muted">(Default exchange binding)</span>` : exchangeLink(b.vhost, b.source))],
        ["Routing key", null, (b) => html`<code>${b.routing_key}</code>`],
        ["Arguments", null, (b) => (Object.keys(b.arguments || {}).length ? html`<code>${JSON.stringify(b.arguments)}</code>` : "")],
        ["", null, (b) => (b.source === "" ? "" : html`<button class="button small ghost" data-action="unbind" data-vhost="${b.vhost}" data-source="${b.source}"
          data-kind="q" data-dest="${b.destination}" data-props="${b.properties_key}">Unbind</button>`)],
      ], bindings, "No bindings")}
        </section>
      <section class="panel"><h2>Add binding to this queue</h2>
        <form data-form="bind" class="form">
          <label>From exchange <input name="source" required list="exchange-names"></label>
          <label>Routing key <input name="routing_key"></label>
          <div class="field"><span>Arguments</span>${argEditor("bargs", [["x-match", "string", "x-match"]])}</div>
          <div><button class="button">Bind</button></div>
        </form></section>
      ${publishForm(ctx, false, q.name)}
      ${stream ? html`<section class="panel"><h2>Get messages</h2><p class="muted">Messages in a stream are read by consuming from an offset (with the <code>x-stream-offset</code> consumer argument) or over the stream protocol; they cannot be fetched with basic.get.</p></section>` : html`
      <details class="panel" open><summary><h2>Get messages</h2></summary>
        <p class="muted">Getting messages is a destructive action: with "Nack message requeue true" they go back to the queue, with the redelivered flag set.</p>
        <form data-form="get" class="form" data-reset="false">
          <label>Ack mode <select name="ackmode">
            <option value="ack_requeue_true">Nack message requeue true</option>
            <option value="ack_requeue_false">Automatic ack</option>
            <option value="reject_requeue_true">Reject requeue true</option>
            <option value="reject_requeue_false">Reject requeue false</option></select></label>
          <label>Encoding <select name="encoding"><option value="auto">Auto string / base64</option><option value="base64">base64</option></select></label>
          <label>Messages <input name="count" type="number" min="1" value="1"></label>
          <label>Truncate at (bytes) <input name="truncate" type="number" min="1" value="50000"></label>
          <div><button class="button">Get message(s)</button></div>
        </form>
        <div id="got"></div></details>`}
      <div class="grid2">
        <section class="panel"><h2>Purge messages</h2>
          <p class="muted">Removes every ready message from the queue.</p>
          <button class="button danger" data-action="purge" ${stream ? "disabled title=\"Streams cannot be purged\"" : ""}>Purge messages</button></section>
        <section class="panel"><h2>Delete queue</h2>
          <div class="row"><label class="check"><input type="checkbox" id="if-empty"> Only if empty</label>
          <label class="check"><input type="checkbox" id="if-unused"> Only if unused</label>
          <button class="button danger" data-action="delete">Delete queue</button></div></section>
      </div>
      <datalist id="exchange-names"></datalist>`;
  },
  after(root, ctx) {
    const dl = root.querySelector("#exchange-names");
    if (dl && !dl.childElementCount) {
      api(`exchanges/${enc(ctx.params.vhost)}?columns=name`).then((list) => {
        dl.innerHTML = list.filter((e) => e.name).map((e) => html`<option value="${e.name}">`.toString()).join("");
      }).catch(() => {});
    }
  },
  actions: {
    async purge(el, ctx) {
      const { vhost, name } = ctx.params;
      if (!(await confirmDialog(`Purge every ready message from ${name}?`, "Purge"))) return;
      try {
        await api(`queues/${enc(vhost)}/${enc(name)}/contents`, { method: "DELETE" });
        toast("Queue purged");
        ctx.refresh(true);
      } catch (e) {
        toast(e.message, "err");
      }
    },
    async delete(el, ctx) {
      const { vhost, name } = ctx.params;
      if (!(await confirmDialog(`Delete queue ${name} and its messages?`))) return;
      const q = new URLSearchParams();
      if (document.getElementById("if-empty").checked) q.set("if-empty", "true");
      if (document.getElementById("if-unused").checked) q.set("if-unused", "true");
      try {
        await api(`queues/${enc(vhost)}/${enc(name)}${q.size ? "?" + q : ""}`, { method: "DELETE" });
        toast("Queue deleted");
        ctx.go("#/queues");
      } catch (e) {
        toast(e.message, "err");
      }
    },
    unbind: unbindAction,
  },
  forms: {
    async bind(form, ctx) {
      const { vhost, name } = ctx.params;
      const d = formData(form);
      await api(`bindings/${enc(vhost)}/e/${enc(d.source)}/q/${enc(name)}`, {
        method: "POST",
        body: { routing_key: d.routing_key, arguments: readArgs(form, "bargs") },
      });
      toast("Binding added");
      ctx.refresh(true);
    },
    publish: (form, ctx) => publish(form, ctx, ctx.params.vhost, "", ctx.params.name),
    async get(form, ctx) {
      const { vhost, name } = ctx.params;
      const d = formData(form);
      const msgs = await api(`queues/${enc(vhost)}/${enc(name)}/get`, {
        method: "POST",
        body: { count: d.count || 1, ackmode: d.ackmode, encoding: d.encoding, truncate: d.truncate || 50000 },
      });
      const out = document.getElementById("got");
      out.innerHTML = (msgs.length
        ? html`${msgs.map((m, i) => html`<div class="message"><h3>Message ${i + 1}</h3>
            <p class="muted small">The server reported ${fmtNum(m.message_count)} messages remaining.</p>
            ${props([
              ["Exchange", m.exchange || "(AMQP default)"],
              ["Routing key", m.routing_key],
              ["Redelivered", yes(m.redelivered)],
              ["Properties", kvTable(m.properties)],
              ["Payload", html`<span class="muted small">${fmtNum(m.payload_bytes)} bytes, encoding: ${m.payload_encoding}</span><pre class="payload">${m.payload}</pre>`],
            ])}</div>`)}`
        : html`<div class="empty">Queue is empty</div>`).toString();
      ctx.refresh(false);
      return true;
    },
  },
};
