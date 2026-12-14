// Admin views: users, virtual hosts, permissions, policies and operator
// policies, limits, feature flags, deprecated features, the cluster name,
// tracing (with rabbitmq_tracing), shovels (with rabbitmq_shovel_management)
// and federation (with rabbitmq_federation_management).

import { api, enc, html, fmtNum, fmtBytes, tag, yes, props, kvTable, toast, confirmDialog, formData, argEditor, readArgs } from "./core.js";
import { table, withLists, fetchList, listControls } from "./lists.js";

const sections = [
  ["users", "Users"],
  ["vhosts", "Virtual Hosts"],
  ["policies", "Policies"],
  ["limits", "Limits"],
  ["feature-flags", "Feature Flags"],
  ["deprecated-features", "Deprecated Features"],
  ["cluster", "Cluster"],
  ["tracing", "Tracing"],
  ["shovels", "Shovel Status"],
  ["dynamic-shovels", "Shovel Management"],
  ["federation", "Federation Status"],
  ["federation-upstreams", "Federation Upstreams"],
];
const shovelPages = ["shovels", "dynamic-shovels"];
const federationPages = ["federation", "federation-upstreams"];

function isAdmin(ctx) {
  return (ctx.state.whoami.tags || []).includes("administrator");
}

function adminNav(ctx, active) {
  const shown = ([k]) => (k !== "tracing" || ctx.state.tracing) && (!shovelPages.includes(k) || ctx.state.shovels) &&
    (!federationPages.includes(k) || ctx.state.federation);
  const open = (k) => k === "policies" || shovelPages.includes(k) || federationPages.includes(k);
  const visible = sections.filter((s) => shown(s) && (isAdmin(ctx) || open(s[0])));
  return html`<nav class="subnav">${visible.map(([k, l]) => html`<a href="#/admin/${k}" class="${k === active ? "active" : ""}">${l}</a>`)}</nav>`;
}

const tagList = (t) => (Array.isArray(t) ? t : String(t || "").split(",").map((s) => s.trim()).filter(Boolean));
const userLink = (n) => html`<a href="#/admin/users/${enc(n)}">${n}</a>`;
const vhostLink = (n) => html`<a href="#/admin/vhosts/${enc(n)}">${n}</a>`;
const userTags = ["administrator", "monitoring", "policymaker", "management", "impersonator"];

function tagPicker() {
  return html`<div class="presets">Set: ${userTags.map((t) => html`<button type="button" class="link" data-action="addTag" data-tag="${t}">${t}</button>`)}</div>`;
}

function addTag(el) {
  const input = el.closest("form").tags;
  const tags = tagList(input.value);
  if (!tags.includes(el.dataset.tag)) tags.push(el.dataset.tag);
  input.value = tags.join(", ");
}

function vhostOptions(ctx, selected) {
  return ctx.state.vhosts.map((v) => html`<option ${v.name === selected ? "selected" : ""}>${v.name}</option>`);
}

function permissionTable(ctx, rows, first) {
  return table(ctx, null, [
    [first === "user" ? "User" : "Virtual host", null, (p) => (first === "user" ? userLink(p.user) : vhostLink(p.vhost))],
    ["Configure regexp", null, (p) => html`<code>${p.configure}</code>`],
    ["Write regexp", null, (p) => html`<code>${p.write}</code>`],
    ["Read regexp", null, (p) => html`<code>${p.read}</code>`],
    ["", null, (p) => html`<button class="button small ghost" data-action="clearPerm" data-user="${p.user}" data-vhost="${p.vhost}">Clear</button>`],
  ], rows, "No permissions");
}

function topicTable(ctx, rows, first) {
  return table(ctx, null, [
    [first === "user" ? "User" : "Virtual host", null, (p) => (first === "user" ? userLink(p.user) : vhostLink(p.vhost))],
    ["Exchange", null, (p) => p.exchange],
    ["Write regexp", null, (p) => html`<code>${p.write}</code>`],
    ["Read regexp", null, (p) => html`<code>${p.read}</code>`],
    ["", null, (p) => html`<button class="button small ghost" data-action="clearTopic" data-user="${p.user}" data-vhost="${p.vhost}" data-exchange="${p.exchange}">Clear</button>`],
  ], rows, "No topic permissions");
}

function permForms(ctx, fixed) {
  const userField = fixed.user !== undefined ? html`<input type="hidden" name="user" value="${fixed.user}">` : html`<label>User <select name="user">${(fixed.users || []).map((u) => html`<option>${u.name}</option>`)}</select></label>`;
  const vhostField = fixed.vhost !== undefined ? html`<input type="hidden" name="vhost" value="${fixed.vhost}">` : html`<label>Virtual host <select name="vhost">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>`;
  return html`<div class="grid2">
    <section class="panel"><h2>Set permission</h2>
      <form data-form="setPerm" class="form">${userField}${vhostField}
        <label>Configure regexp <input name="configure" value=".*"></label>
        <label>Write regexp <input name="write" value=".*"></label>
        <label>Read regexp <input name="read" value=".*"></label>
        <div><button class="button">Set permission</button></div></form></section>
    <section class="panel"><h2>Set topic permission</h2>
      <form data-form="setTopic" class="form">${userField}${vhostField}
        <label>Exchange <input name="exchange" value="amq.topic"></label>
        <label>Write regexp <input name="write" value=".*"></label>
        <label>Read regexp <input name="read" value=".*"></label>
        <div><button class="button">Set topic permission</button></div></form></section></div>`;
}

const permActions = {
  async clearPerm(el, ctx) {
    const { user, vhost } = el.dataset;
    if (!(await confirmDialog(`Clear the permissions of ${user} in ${vhost}?`, "Clear"))) return;
    await api(`permissions/${enc(vhost)}/${enc(user)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
  },
  async clearTopic(el, ctx) {
    const { user, vhost, exchange } = el.dataset;
    await api(`topic-permissions/${enc(vhost)}/${enc(user)}/${enc(exchange)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
  },
};

const permFormHandlers = {
  async setPerm(form, ctx) {
    const d = formData(form);
    await api(`permissions/${enc(d.vhost)}/${enc(d.user)}`, { method: "PUT", body: { configure: d.configure, write: d.write, read: d.read } });
    toast("Permission set");
    ctx.refresh(true);
  },
  async setTopic(form, ctx) {
    const d = formData(form);
    await api(`topic-permissions/${enc(d.vhost)}/${enc(d.user)}`, { method: "PUT", body: { exchange: d.exchange, write: d.write, read: d.read } });
    toast("Topic permission set");
    ctx.refresh(true);
  },
};

// ---- users -----------------------------------------------------------------

const users = withLists({
  title: "Users",
  async render(ctx) {
    const [env, perms] = await Promise.all([fetchList(ctx, "users", "users", { scoped: false }), api("permissions")]);
    const access = {};
    for (const p of perms) (access[p.user] ||= []).push(p.vhost);
    const cols = [
      ["Name", "name", (u) => userLink(u.name)],
      ["Tags", null, (u) => tagList(u.tags).map((t) => tag(t, t === "administrator" ? "warn" : ""))],
      ["Can access virtual hosts", null, (u) => (access[u.name] || []).join(", ") || html`<span class="muted">No access</span>`],
      ["Has password", null, (u) => yes(u.password_hash)],
    ];
    return html`${adminNav(ctx, "users")}
      <section class="panel">${listControls(ctx, "users", env, "users")}${table(ctx, "users", cols, env.items || [])}</section>
      <details class="panel"><summary><h2>Add a user</h2></summary>
        <form data-form="add" class="form">
          <label>Username <input name="name" required autocomplete="off"></label>
          <label>Password <input name="password" type="password" autocomplete="new-password"></label>
          <label>Confirm password <input name="confirm" type="password" autocomplete="new-password"></label>
          <label class="check"><input type="checkbox" name="nopassword"> No password (the user can only use other authentication methods)</label>
          <label>Tags <input name="tags" placeholder="administrator, monitoring"></label>${tagPicker()}
          <div><button class="button">Add user</button></div></form></details>`;
  },
  actions: { addTag },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      if (!d.nopassword && d.password !== d.confirm) throw new Error("Passwords do not match");
      if (!d.nopassword && !d.password) throw new Error("Please set a password or choose no password");
      const body = { tags: tagList(d.tags).join(",") };
      if (d.nopassword) body.password_hash = "";
      else body.password = d.password;
      await api(`users/${enc(d.name)}`, { method: "PUT", body });
      toast(`User ${d.name} added`);
      ctx.refresh(true);
    },
  },
});

const user = {
  title: (ctx) => `User ${ctx.params.name}`,
  async render(ctx) {
    const name = ctx.params.name;
    const [u, perms, topics, limits] = await Promise.all([
      api(`users/${enc(name)}`),
      api(`users/${enc(name)}/permissions`),
      api(`users/${enc(name)}/topic-permissions`),
      api(`user-limits/${enc(name)}`).catch(() => []),
    ]);
    const lim = limits[0]?.value || {};
    return html`${adminNav(ctx, "users")}
      <div class="crumbs"><a href="#/admin/users">Users</a> / <b>${u.name}</b></div>
      <section class="panel"><h2>Details</h2>${props([
        ["Tags", tagList(u.tags).map((t) => tag(t)).concat([])],
        ["Can log in with password", yes(u.password_hash)],
        ["Password hashing", u.hashing_algorithm],
        ["Limits", Object.keys(lim).length ? kvTable(lim) : ""],
      ])}</section>
      <section class="panel"><h2>Permissions</h2>${permissionTable(ctx, perms, "vhost")}
        <h3>Topic permissions</h3>${topicTable(ctx, topics, "vhost")}</section>
      ${permForms(ctx, { user: name })}
      <div class="grid2">
        <section class="panel"><h2>Update this user</h2>
          <form data-form="update" class="form" data-reset="false">
            <label>Tags <input name="tags" value="${tagList(u.tags).join(", ")}"></label>${tagPicker()}
            <label>New password <input name="password" type="password" autocomplete="new-password" placeholder="leave empty to keep it"></label>
            <label>Confirm <input name="confirm" type="password" autocomplete="new-password"></label>
            <label class="check"><input type="checkbox" name="nopassword"> Remove the password</label>
            <div><button class="button">Update user</button></div></form></section>
        <section class="panel"><h2>User limits</h2>
          <form data-form="limit" class="form">
            <label>Limit <select name="limit"><option value="max-connections">max-connections</option><option value="max-channels">max-channels</option></select></label>
            <label>Value <input name="value" type="number" min="-1" required></label>
            <div><button class="button">Set limit</button></div></form>
          ${Object.keys(lim).map((k) => html`<button class="button small ghost" data-action="clearLimit" data-limit="${k}">Clear ${k}</button> `)}
        </section></div>
      ${name === ctx.state.whoami.name ? "" : html`<section class="panel"><h2>Delete this user</h2><button class="button danger" data-action="delete">Delete user</button></section>`}`;
  },
  actions: {
    ...permActions,
    addTag,
    async delete(el, ctx) {
      if (!(await confirmDialog(`Delete user ${ctx.params.name}?`))) return;
      await api(`users/${enc(ctx.params.name)}`, { method: "DELETE" }).then(() => {
        toast("User deleted");
        ctx.go("#/admin/users");
      }, (e) => toast(e.message, "err"));
    },
    async clearLimit(el, ctx) {
      await api(`user-limits/${enc(ctx.params.name)}/${enc(el.dataset.limit)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    ...permFormHandlers,
    async update(form, ctx) {
      const d = formData(form);
      const u = await api(`users/${enc(ctx.params.name)}`);
      const body = { tags: tagList(d.tags).join(",") };
      if (d.nopassword) body.password_hash = "";
      else if (d.password) {
        if (d.password !== d.confirm) throw new Error("Passwords do not match");
        body.password = d.password;
      } else {
        body.password_hash = u.password_hash || "";
        if (u.hashing_algorithm) body.hashing_algorithm = u.hashing_algorithm;
      }
      await api(`users/${enc(ctx.params.name)}`, { method: "PUT", body });
      toast("User updated");
      ctx.refresh(true);
    },
    async limit(form, ctx) {
      const d = formData(form);
      await api(`user-limits/${enc(ctx.params.name)}/${enc(d.limit)}`, { method: "PUT", body: { value: d.value } });
      toast("Limit set");
      ctx.refresh(true);
    },
  },
};

// ---- virtual hosts ---------------------------------------------------------

const vhosts = withLists({
  title: "Virtual Hosts",
  async render(ctx) {
    const [env, perms] = await Promise.all([fetchList(ctx, "vhosts", "vhosts", { scoped: false }), api("permissions")]);
    const users = {};
    for (const p of perms) (users[p.vhost] ||= []).push(p.user);
    const cols = [
      ["Name", "name", (v) => vhostLink(v.name)],
      ["Description", null, (v) => v.description],
      ["Tags", null, (v) => tagList(v.tags).map((t) => tag(t))],
      ["Default queue type", "default_queue_type", (v) => v.default_queue_type],
      ["Users", null, (v) => (users[v.name] || []).join(", ") || html`<span class="muted">none</span>`],
      ["State", null, (v) => Object.values(v.cluster_state || {}).map((s) => tag(s, s === "running" ? "ok" : "err"))],
      ["Ready", "messages_ready", (v) => fmtNum(v.messages_ready), "num"],
      ["Unacked", "messages_unacknowledged", (v) => fmtNum(v.messages_unacknowledged), "num"],
      ["Total", "messages", (v) => fmtNum(v.messages), "num"],
    ];
    return html`${adminNav(ctx, "vhosts")}
      <section class="panel">${listControls(ctx, "vhosts", env, "virtual hosts")}<div id="vh-list" data-live>${table(ctx, "vhosts", cols, env.items || [])}</div></section>
      <details class="panel"><summary><h2>Add a new virtual host</h2></summary>
        <form data-form="add" class="form">
          <label>Name <input name="name" required></label>
          <label>Description <input name="description"></label>
          <label>Tags <input name="tags" placeholder="comma separated"></label>
          <label>Default queue type <select name="default_queue_type"><option>classic</option><option>quorum</option><option>stream</option></select></label>
          <div><button class="button">Add virtual host</button></div></form></details>`;
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      await api(`vhosts/${enc(d.name)}`, { method: "PUT", body: { description: d.description, tags: tagList(d.tags).join(","), default_queue_type: d.default_queue_type } });
      toast(`Virtual host ${d.name} added`);
      ctx.refresh(true);
    },
  },
});

const vhost = {
  title: (ctx) => `Virtual host ${ctx.params.name}`,
  async render(ctx) {
    const name = ctx.params.name;
    const [v, perms, topics, limits, users] = await Promise.all([
      api(`vhosts/${enc(name)}`),
      api(`vhosts/${enc(name)}/permissions`),
      api(`vhosts/${enc(name)}/topic-permissions`),
      api(`vhost-limits/${enc(name)}`).catch(() => []),
      api("users?columns=name"),
    ]);
    const lim = limits[0]?.value || {};
    return html`${adminNav(ctx, "vhosts")}
      <div class="crumbs"><a href="#/admin/vhosts">Virtual Hosts</a> / <b>${v.name}</b></div>
      <section class="panel"><h2>Details</h2>${props([
        ["Description", v.description],
        ["Tags", tagList(v.tags).map((t) => tag(t))],
        ["Default queue type", v.default_queue_type],
        ["Messages", `${fmtNum(v.messages)} (${fmtNum(v.messages_ready)} ready, ${fmtNum(v.messages_unacknowledged)} unacked)`],
        ["Limits", Object.keys(lim).length ? kvTable(lim) : ""],
      ])}</section>
      <section class="panel"><h2>Permissions</h2>${permissionTable(ctx, perms, "user")}<h3>Topic permissions</h3>${topicTable(ctx, topics, "user")}</section>
      ${permForms(ctx, { vhost: name, users })}
      <div class="grid2">
        <section class="panel"><h2>Update this virtual host</h2>
          <form data-form="update" class="form" data-reset="false">
            <label>Description <input name="description" value="${v.description}"></label>
            <label>Tags <input name="tags" value="${tagList(v.tags).join(", ")}"></label>
            <label>Default queue type <select name="default_queue_type">${["classic", "quorum", "stream"].map((t) => html`<option ${t === v.default_queue_type ? "selected" : ""}>${t}</option>`)}</select></label>
            <div><button class="button">Update</button></div></form></section>
        <section class="panel"><h2>Virtual host limits</h2>
          <form data-form="limit" class="form">
            <label>Limit <select name="limit"><option value="max-connections">max-connections</option><option value="max-queues">max-queues</option></select></label>
            <label>Value <input name="value" type="number" min="-1" required></label>
            <div><button class="button">Set limit</button></div></form>
          ${Object.keys(lim).map((k) => html`<button class="button small ghost" data-action="clearLimit" data-limit="${k}">Clear ${k}</button> `)}
        </section></div>
      <section class="panel"><h2>Delete this virtual host</h2>
        <p class="muted">Deletes every exchange, queue, binding, permission and message in it.</p>
        <button class="button danger" data-action="delete">Delete virtual host</button></section>`;
  },
  actions: {
    ...permActions,
    async delete(el, ctx) {
      if (!(await confirmDialog(`Delete virtual host ${ctx.params.name} and everything in it?`))) return;
      await api(`vhosts/${enc(ctx.params.name)}`, { method: "DELETE" }).then(() => {
        toast("Virtual host deleted");
        ctx.go("#/admin/vhosts");
      }, (e) => toast(e.message, "err"));
    },
    async clearLimit(el, ctx) {
      await api(`vhost-limits/${enc(ctx.params.name)}/${enc(el.dataset.limit)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    ...permFormHandlers,
    async update(form, ctx) {
      const d = formData(form);
      await api(`vhosts/${enc(ctx.params.name)}`, { method: "PUT", body: { description: d.description, tags: tagList(d.tags).join(","), default_queue_type: d.default_queue_type } });
      toast("Virtual host updated");
      ctx.refresh(true);
    },
    async limit(form, ctx) {
      const d = formData(form);
      await api(`vhost-limits/${enc(ctx.params.name)}/${enc(d.limit)}`, { method: "PUT", body: { value: d.value } });
      toast("Limit set");
      ctx.refresh(true);
    },
  },
};

// ---- policies --------------------------------------------------------------

const policyKeys = {
  queues: [
    ["max-length", "number"], ["max-length-bytes", "number"], ["overflow", "string"], ["expires", "number"], ["message-ttl", "number"],
    ["dead-letter-exchange", "string"], ["dead-letter-routing-key", "string"], ["delivery-limit", "number"], ["max-age", "string"],
    ["stream-max-segment-size-bytes", "number"], ["queue-mode", "string"], ["single-active-consumer", "boolean"],
  ],
  exchanges: [["alternate-exchange", "string"]],
};

// The keys an operator policy may set, as in RabbitMQ.
const operatorKeys = [
  ["max-length", "number"], ["max-length-bytes", "number"], ["message-ttl", "number"], ["expires", "number"],
  ["delivery-limit", "number"], ["overflow", "string"], ["max-in-memory-length", "number"], ["max-in-memory-bytes", "number"],
  ["queue-version", "number"], ["target-group-size", "number"],
];

function policyColumns(kind) {
  return [
    ["Virtual host", "vhost", (p) => p.vhost],
    ["Name", "name", (p) => p.name],
    ["Pattern", "pattern", (p) => html`<code>${p.pattern}</code>`],
    ["Apply to", "apply-to", (p) => p["apply-to"]],
    ["Definition", null, (p) => Object.entries(p.definition || {}).map(([k, v]) => html`<span class="arg">${k}: ${typeof v === "object" ? JSON.stringify(v) : String(v)}</span>`)],
    ["Priority", "priority", (p) => p.priority, "num"],
    ["", null, (p) => html`<button class="button small ghost" data-action="edit" data-kind="${kind}" data-policy="${JSON.stringify(p)}">Edit</button>
      <button class="button small ghost" data-action="delete" data-kind="${kind}" data-vhost="${p.vhost}" data-name="${p.name}">Delete</button>`],
  ];
}

function policyForm(ctx, kind) {
  const op = kind === "operator";
  return html`<details class="panel" id="${kind}-form-box"><summary><h2>Add / update ${op ? "an operator policy" : "a policy"}</h2></summary>
    <form data-form="save" class="form"><input type="hidden" name="kind" value="${kind}">
      <label>Virtual host <select name="vhost">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>
      <label>Name <input name="name" required></label>
      <label>Pattern <input name="pattern" required placeholder="^amq\\."></label>
      <label>Apply to <select name="apply_to">${op
        ? html`<option value="queues">Queues [All types]</option><option value="classic_queues">Queues [Classic]</option>
          <option value="quorum_queues">Queues [Quorum]</option><option value="streams">Streams</option>`
        : html`<option value="all">Exchanges and queues</option><option value="exchanges">Exchanges</option><option value="queues">Queues [All types]</option>
          <option value="classic_queues">Queues [Classic]</option><option value="quorum_queues">Queues [Quorum]</option><option value="streams">Streams</option>`}</select></label>
      <label>Priority <input name="priority" type="number" value="0"></label>
      <div class="field"><span>Definition</span>${argEditor(`def-${kind}`, op ? operatorKeys : [...policyKeys.queues, ...policyKeys.exchanges])}</div>
      ${op ? html`<p class="muted small">Operator policies cap queue limits: for each limit the lower of the user policy, operator policy and queue argument applies.</p>` : ""}
      <div><button class="button">Add / update ${op ? "operator policy" : "policy"}</button></div></form></details>`;
}

const policies = withLists({
  title: "Policies",
  async render(ctx) {
    const admin = isAdmin(ctx);
    const [env, openv] = await Promise.all([
      fetchList(ctx, "policies", "policies"),
      admin ? fetchList(ctx, "oppolicies", "operator-policies") : null,
    ]);
    return html`${adminNav(ctx, "policies")}
      <section class="panel"><h2>User policies</h2>${listControls(ctx, "policies", env, "policies")}<div id="pol-list" data-live>${table(ctx, "policies", policyColumns("user"), env.items || [], "No policies")}</div></section>
      ${policyForm(ctx, "user")}
      ${admin
        ? html`<section class="panel"><h2>Operator policies</h2>${listControls(ctx, "oppolicies", openv, "operator policies")}<div id="oppol-list" data-live>${table(ctx, "oppolicies", policyColumns("operator"), openv.items || [], "No operator policies")}</div></section>
          ${policyForm(ctx, "operator")}`
        : ""}`;
  },
  actions: {
    async delete(el, ctx) {
      const { vhost, name, kind } = el.dataset;
      const op = kind === "operator";
      if (!(await confirmDialog(`Delete ${op ? "operator policy" : "policy"} ${name}?`))) return;
      await api(`${op ? "operator-policies" : "policies"}/${enc(vhost)}/${enc(name)}`, { method: "DELETE" }).then(() => {
        toast(op ? "Operator policy deleted" : "Policy deleted");
        ctx.refresh(true);
      }, (e) => toast(e.message, "err"));
    },
    edit(el) {
      const p = JSON.parse(el.dataset.policy);
      const box = document.getElementById(`${el.dataset.kind}-form-box`);
      box.open = true;
      const f = box.querySelector("form");
      f.vhost.value = p.vhost;
      f.name.value = p.name;
      f.pattern.value = p.pattern;
      f.apply_to.value = p["apply-to"];
      f.priority.value = p.priority;
      const rows = f.querySelectorAll(".argrow");
      rows.forEach((r, i) => i && r.remove());
      const args = f.querySelector(".args");
      Object.entries(p.definition || {}).forEach(([k, v]) => {
        const last = [...args.querySelectorAll(".argrow")].pop();
        last.querySelector(".k").value = k;
        last.querySelector(".v").value = Array.isArray(v) ? v.join(",") : String(v);
        last.querySelector(".t").value = typeof v === "number" ? "number" : typeof v === "boolean" ? "boolean" : Array.isArray(v) ? "list" : "string";
        args.dispatchEvent(new Event("input"));
      });
      box.scrollIntoView({ behavior: "smooth" });
    },
  },
  forms: {
    async save(form, ctx) {
      const d = formData(form);
      const op = d.kind === "operator";
      const definition = readArgs(form, `def-${d.kind}`);
      if (!Object.keys(definition).length) throw new Error("A policy needs at least one definition key");
      await api(`${op ? "operator-policies" : "policies"}/${enc(d.vhost)}/${enc(d.name)}`, {
        method: "PUT", body: { pattern: d.pattern, definition, priority: d.priority || 0, "apply-to": d.apply_to },
      });
      toast(`${op ? "Operator policy" : "Policy"} ${d.name} saved`);
      ctx.refresh(true);
    },
  },
});

// ---- limits ----------------------------------------------------------------

const limits = {
  title: "Limits",
  async render(ctx) {
    const [vl, ul, users] = await Promise.all([api("vhost-limits"), api("user-limits"), api("users?columns=name")]);
    const flat = (rows, key) => rows.flatMap((r) => Object.entries(r.value || {}).map(([limit, value]) => ({ owner: r[key], limit, value })));
    return html`${adminNav(ctx, "limits")}
      <div class="grid2">
        <section class="panel"><h2>Virtual host limits</h2>${table(ctx, null, [
          ["Virtual host", null, (r) => vhostLink(r.owner)], ["Limit", null, (r) => r.limit], ["Value", null, (r) => fmtNum(r.value), "num"],
          ["", null, (r) => html`<button class="button small ghost" data-action="clear" data-kind="vhost" data-owner="${r.owner}" data-limit="${r.limit}">Clear</button>`],
        ], flat(vl, "vhost"), "No virtual host limits")}
          <form data-form="set" class="form"><input type="hidden" name="kind" value="vhost">
            <label>Virtual host <select name="owner">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>
            <label>Limit <select name="limit"><option>max-connections</option><option>max-queues</option></select></label>
            <label>Value <input name="value" type="number" min="-1" required></label>
            <div><button class="button">Set / update limit</button></div></form></section>
        <section class="panel"><h2>User limits</h2>${table(ctx, null, [
          ["User", null, (r) => userLink(r.owner)], ["Limit", null, (r) => r.limit], ["Value", null, (r) => fmtNum(r.value), "num"],
          ["", null, (r) => html`<button class="button small ghost" data-action="clear" data-kind="user" data-owner="${r.owner}" data-limit="${r.limit}">Clear</button>`],
        ], flat(ul, "user"), "No user limits")}
          <form data-form="set" class="form"><input type="hidden" name="kind" value="user">
            <label>User <select name="owner">${users.map((u) => html`<option>${u.name}</option>`)}</select></label>
            <label>Limit <select name="limit"><option>max-connections</option><option>max-channels</option></select></label>
            <label>Value <input name="value" type="number" min="-1" required></label>
            <div><button class="button">Set / update limit</button></div></form></section>
      </div>`;
  },
  actions: {
    async clear(el, ctx) {
      const { kind, owner, limit } = el.dataset;
      await api(`${kind}-limits/${enc(owner)}/${enc(limit)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    async set(form, ctx) {
      const d = formData(form);
      await api(`${d.kind}-limits/${enc(d.owner)}/${enc(d.limit)}`, { method: "PUT", body: { value: d.value } });
      toast("Limit set");
      ctx.refresh(true);
    },
  },
};

// ---- feature flags and cluster ---------------------------------------------

const featureFlags = {
  title: "Feature Flags",
  async render(ctx) {
    const flags = await api("feature-flags");
    return html`${adminNav(ctx, "feature-flags")}
      <section class="panel">${table(ctx, null, [
        ["Name", null, (f) => html`<code>${f.name}</code>`],
        ["State", null, (f) => (f.state === "enabled" ? tag("enabled", "ok") : html`${tag(f.state, "muted")} <button class="button small" data-action="enable" data-name="${f.name}">Enable</button>`)],
        ["Stability", null, (f) => tag(f.stability || "stable", f.stability === "experimental" ? "warn" : "")],
        ["Description", null, (f) => html`${f.desc}${f.doc_url ? html` <a href="${f.doc_url}" target="_blank" rel="noopener">docs</a>` : ""}`],
        ["Provided by", null, (f) => f.provided_by],
      ], flags, "No feature flags")}</section>`;
  },
  actions: {
    async enable(el, ctx) {
      await api(`feature-flags/${enc(el.dataset.name)}/enable`, { method: "PUT", body: {} }).then(() => {
        toast("Feature flag enabled");
        ctx.refresh(true);
      }, (e) => toast(e.message, "err"));
    },
  },
};

const deprecatedFeatures = {
  title: "Deprecated Features",
  async render(ctx) {
    const [all, used] = await Promise.all([api("deprecated-features"), api("deprecated-features/used").catch(() => [])]);
    const inUse = new Set(used.map((f) => f.name));
    return html`${adminNav(ctx, "deprecated-features")}
      ${used.length ? html`<div class="notice warn">Deprecated features in use: ${used.map((f) => html`<code>${f.name}</code> `)}</div>` : ""}
      <section class="panel">${table(ctx, null, [
        ["Name", null, (f) => html`<code>${f.name}</code>${inUse.has(f.name) ? html` ${tag("in use", "warn")}` : ""}`],
        ["State", null, (f) => tag(f.state, f.state === "permitted" ? "ok" : "muted")],
        ["Deprecation phase", null, (f) => f.deprecation_phase.replaceAll("_", " ")],
        ["Description", null, (f) => html`${f.desc}${f.doc_url ? html` <a href="${f.doc_url}" target="_blank" rel="noopener">docs</a>` : ""}`],
        ["Provided by", null, (f) => f.provided_by],
      ], all, "No deprecated features")}</section>`;
  },
};

const cluster = {
  title: "Cluster",
  async render(ctx) {
    const [name, nodes] = await Promise.all([api("cluster-name"), api("nodes").catch(() => [])]);
    return html`${adminNav(ctx, "cluster")}
      <section class="panel"><h2>Cluster name</h2>
        <form data-form="rename" class="row" data-reset="false"><input name="name" value="${name.name}" size="40" required>
        <button class="button">Change name</button></form>
        <p class="muted">BunnyMQ runs as a single node; the name is what clients and tools see as the cluster name.</p></section>
      <section class="panel"><h2>Nodes</h2>${table(ctx, null, [
        ["Name", null, (n) => n.name], ["Type", null, (n) => n.type], ["Running", null, (n) => yes(n.running)],
        ["Enabled plugins", null, (n) => (n.enabled_plugins || []).map((p) => tag(p))],
      ], nodes)}</section>`;
  },
  forms: {
    async rename(form, ctx) {
      await api("cluster-name", { method: "PUT", body: { name: form.name.value } });
      toast("Cluster name changed");
      ctx.refresh(true);
    },
  },
};

// ---- tracing ---------------------------------------------------------------

const tracing = {
  title: "Tracing",
  async render(ctx) {
    const [traces, files] = await Promise.all([api("traces"), api("trace-files")]);
    const shown = ctx.state.vhost ? traces.filter((t) => t.vhost === ctx.state.vhost) : traces;
    return html`${adminNav(ctx, "tracing")}
      <section class="panel" data-live><h2>Traces</h2>${table(ctx, null, [
        ["Virtual host", null, (t) => vhostLink(t.vhost)],
        ["Name", null, (t) => t.name],
        ["Pattern", null, (t) => html`<code>${t.pattern}</code>`],
        ["Format", null, (t) => t.format],
        ["Payload limit", null, (t) => (t.max_payload_bytes === undefined ? "unlimited" : fmtBytes(t.max_payload_bytes)), "num"],
        ["Queue", null, (t) => (t.queue ? t.queue.name : "")],
        ["", null, (t) => html`<button class="button small ghost" data-action="stop" data-vhost="${t.vhost}" data-name="${t.name}">Stop</button>`],
      ], shown, "No traces running")}</section>
      <section class="panel"><h2>Add a trace</h2>
        <form data-form="add" class="form">
          <label>Virtual host <select name="vhost">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>
          <label>Name <input name="name" required></label>
          <label>Format <select name="format"><option>text</option><option>json</option></select></label>
          <label>Max payload bytes <input name="max" type="number" min="0" placeholder="unlimited"></label>
          <label>Pattern <input name="pattern" value="#" required></label>
          <label>Tracer connection username <input name="username" autocomplete="off"></label>
          <label>Tracer connection password <input name="password" type="password" autocomplete="new-password"></label>
          <p class="muted">The pattern is matched against routing keys <code>publish.&lt;exchange&gt;</code> and <code>deliver.&lt;queue&gt;</code>.
            Without a username the tracer connects as the configured <code>tracing.username</code>.</p>
          <div><button class="button">Add trace</button></div></form></section>
      <section class="panel" data-live><h2>Trace log files</h2>${table(ctx, null, [
        ["Name", null, (f) => f.name],
        ["Size", null, (f) => fmtBytes(f.size), "num"],
        ["", null, (f) => html`<button class="button small" data-action="download" data-name="${f.name}">Download</button>
          <button class="button small ghost" data-action="remove" data-name="${f.name}">Delete</button>`],
      ], files, "No trace log files")}</section>`;
  },
  actions: {
    async stop(el, ctx) {
      await api(`traces/${enc(el.dataset.vhost)}/${enc(el.dataset.name)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
    async download(el) {
      try {
        const res = await api(`trace-files/${enc(el.dataset.name)}`, { raw: true });
        const url = URL.createObjectURL(await res.blob());
        const a = document.createElement("a");
        a.href = url;
        a.download = el.dataset.name;
        a.click();
        setTimeout(() => URL.revokeObjectURL(url), 10000);
      } catch (e) {
        toast(e.message, "err");
      }
    },
    async remove(el, ctx) {
      if (!(await confirmDialog(`Delete the trace log ${el.dataset.name}?`, "Delete"))) return;
      await api(`trace-files/${enc(el.dataset.name)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      const body = { format: d.format, pattern: d.pattern };
      if (d.max !== "" && d.max !== undefined) body.max_payload_bytes = Number(d.max);
      if (d.username) {
        body.tracer_connection_username = d.username;
        body.tracer_connection_password = d.password || "";
      }
      await api(`traces/${enc(d.vhost)}/${enc(d.name)}`, { method: "PUT", body });
      toast("Trace started");
      ctx.refresh(true);
    },
  },
};

// ---- shovels --------------------------------------------------------------

const shovelState = (s) => tag(s.state, s.state === "running" ? "ok" : s.state === "terminated" ? "err" : "muted");
const shovelEnd = (s, side) => {
  const p = side === "src" ? "src_" : "dest_";
  if (s[p + "queue"] !== undefined) return html`queue <code>${s[p + "queue"]}</code>`;
  if (s[p + "exchange"] !== undefined) {
    const key = s[p + "exchange_key"];
    return html`exchange <code>${s[p + "exchange"]}</code>${key !== undefined ? html` key <code>${key}</code>` : ""}`;
  }
  return "";
};

const shovelStatus = {
  title: "Shovel Status",
  async render(ctx) {
    const all = await api(ctx.state.vhost ? `shovels/${enc(ctx.state.vhost)}` : "shovels");
    return html`${adminNav(ctx, "shovels")}
      <section class="panel" data-live><h2>Shovels</h2>${table(ctx, null, [
        ["Name", null, (s) => s.name],
        ["Virtual host", null, (s) => s.vhost],
        ["State", null, shovelState],
        ["Source", null, (s) => (s.state === "terminated" ? "" : html`${s.src_uri} ${shovelEnd(s, "src")}`)],
        ["Destination", null, (s) => (s.state === "terminated" ? "" : html`${s.dest_uri} ${shovelEnd(s, "dest")}`)],
        ["Forwarded", null, (s) => (s.forwarded === undefined ? "" : fmtNum(s.forwarded)), "num"],
        ["Pending", null, (s) => (s.pending === undefined ? "" : fmtNum(s.pending)), "num"],
        ["Reason", null, (s) => s.reason || ""],
        ["Last changed", null, (s) => s.timestamp],
        ["", null, (s) => html`<button class="button small ghost" data-action="restart" data-vhost="${s.vhost}" data-name="${s.name}">Restart</button>`],
      ], all, "No shovels running")}</section>`;
  },
  actions: {
    async restart(el, ctx) {
      await api(`shovels/vhost/${enc(el.dataset.vhost)}/${enc(el.dataset.name)}/restart`, { method: "DELETE" })
        .then(() => { toast("Shovel restarted"); ctx.refresh(true); }, (e) => toast(e.message, "err"));
    },
  },
};

const endpointFields = (side, label) => html`<fieldset><legend>${label}</legend>
  <label>URI <input name="${side}-uri" value="amqp://" required></label>
  <label>Type <select name="${side}-type"><option value="queue">Queue</option><option value="exchange">Exchange</option></select></label>
  <label>Queue or exchange <input name="${side}-name"></label>
  <label>Routing key <input name="${side}-key" placeholder="exchanges only"></label></fieldset>`;

const dynamicShovels = {
  title: "Shovel Management",
  async render(ctx) {
    const params = await api(ctx.state.vhost ? `parameters/shovel/${enc(ctx.state.vhost)}` : "parameters/shovel");
    return html`${adminNav(ctx, "dynamic-shovels")}
      <section class="panel" data-live><h2>Dynamic shovels</h2>${table(ctx, null, [
        ["Virtual host", null, (p) => vhostLink(p.vhost)],
        ["Name", null, (p) => p.name],
        ["Definition", null, (p) => html`<code>${JSON.stringify(p.value)}</code>`],
        ["", null, (p) => html`<button class="button small ghost" data-action="remove" data-vhost="${p.vhost}" data-name="${p.name}">Delete</button>`],
      ], params, "No dynamic shovels")}</section>
      <section class="panel"><h2>Add a shovel</h2>
        <form data-form="add" class="form">
          <label>Virtual host <select name="vhost">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>
          <label>Name <input name="name" required></label>
          ${endpointFields("src", "Source")}
          ${endpointFields("dest", "Destination")}
          <label>Prefetch count <input name="prefetch" type="number" min="0" placeholder="1000"></label>
          <label>Reconnect delay (s) <input name="delay" type="number" min="0" placeholder="5"></label>
          <label>Acknowledgement mode <select name="ack"><option>on-confirm</option><option>on-publish</option><option>no-ack</option></select></label>
          <label>Delete after <select name="after"><option value="never">Never</option><option value="queue-length">Queue length</option></select></label>
          <label><input type="checkbox" name="fwd"> Add forwarding headers</label>
          <p class="muted">A URI without a host (<code>amqp://</code> or <code>amqp:///vhost</code>) connects to this node directly.</p>
          <div><button class="button">Add shovel</button></div></form></section>`;
  },
  actions: {
    async remove(el, ctx) {
      if (!(await confirmDialog(`Delete the shovel ${el.dataset.name}?`, "Delete"))) return;
      await api(`shovels/vhost/${enc(el.dataset.vhost)}/${enc(el.dataset.name)}`, { method: "DELETE" }).then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      const value = { "src-uri": d["src-uri"], "dest-uri": d["dest-uri"], "ack-mode": d.ack, "src-delete-after": d.after };
      for (const side of ["src", "dest"]) {
        if (d[`${side}-name`] !== "" || side === "src") value[`${side}-${d[`${side}-type`]}`] = d[`${side}-name`];
        if (d[`${side}-type`] === "exchange" && d[`${side}-key`]) value[`${side}-exchange-key`] = d[`${side}-key`];
      }
      if (d.prefetch !== undefined) value["src-prefetch-count"] = d.prefetch;
      if (d.delay !== undefined) value["reconnect-delay"] = d.delay;
      if (d.fwd) value["dest-add-forward-headers"] = true;
      await api(`parameters/shovel/${enc(d.vhost)}/${enc(d.name)}`, { method: "PUT", body: { value } });
      toast("Shovel added");
      ctx.refresh(true);
    },
  },
};

// ---- federation ------------------------------------------------------------

const linkState = (l) => tag(l.status, l.status === "running" ? "ok" : l.status === "error" ? "err" : "muted");

const federationStatus = {
  title: "Federation Status",
  async render(ctx) {
    const all = await api(ctx.state.vhost ? `federation-links/${enc(ctx.state.vhost)}` : "federation-links");
    return html`${adminNav(ctx, "federation")}
      <section class="panel" data-live><h2>Running links</h2>${table(ctx, null, [
        ["Upstream", null, (l) => l.upstream],
        ["URI", null, (l) => l.uri],
        ["Virtual host", null, (l) => l.vhost],
        ["Exchange / queue", null, (l) => (l.type === "exchange" ? html`exchange <code>${l.exchange}</code>` : html`queue <code>${l.queue}</code>`)],
        ["Upstream exchange / queue", null, (l) => l.upstream_exchange ?? l.upstream_queue ?? ""],
        ["State", null, linkState],
        ["Error", null, (l) => l.error || ""],
        ["Last changed", null, (l) => l.timestamp],
        ["", null, (l) => html`<button class="button small ghost" data-action="restart" data-vhost="${l.vhost}" data-id="${l.id}" data-node="${l.node}">Restart</button>`],
      ], all, "No links")}</section>`;
  },
  actions: {
    async restart(el, ctx) {
      await api(`federation-links/vhost/${enc(el.dataset.vhost)}/${enc(el.dataset.id)}/${enc(el.dataset.node)}/restart`, { method: "DELETE" })
        .then(() => { toast("Link restarted"); ctx.refresh(true); }, (e) => toast(e.message, "err"));
    },
  },
};

const federationUpstreams = {
  title: "Federation Upstreams",
  async render(ctx) {
    const params = await api(ctx.state.vhost ? `parameters/federation-upstream/${enc(ctx.state.vhost)}` : "parameters/federation-upstream");
    return html`${adminNav(ctx, "federation-upstreams")}
      <section class="panel" data-live><h2>Upstreams</h2>${table(ctx, null, [
        ["Virtual host", null, (p) => vhostLink(p.vhost)],
        ["Name", null, (p) => p.name],
        ["URI", null, (p) => [].concat(p.value.uri).join(", ")],
        ["Definition", null, (p) => html`<code>${JSON.stringify(p.value)}</code>`],
        ["", null, (p) => html`<button class="button small ghost" data-action="remove" data-vhost="${p.vhost}" data-name="${p.name}">Delete</button>`],
      ], params, "No upstreams")}</section>
      <section class="panel"><h2>Add a new upstream</h2>
        <form data-form="add" class="form">
          <label>Virtual host <select name="vhost">${vhostOptions(ctx, ctx.state.vhost || "/")}</select></label>
          <label>Name <input name="name" required></label>
          <label>URI <input name="uri" value="amqp://" required></label>
          <label>Prefetch count <input name="prefetch" type="number" min="0" placeholder="1000"></label>
          <label>Reconnect delay (s) <input name="delay" type="number" min="0" placeholder="5"></label>
          <label>Acknowledgement mode <select name="ack"><option>on-confirm</option><option>on-publish</option><option>no-ack</option></select></label>
          <label><input type="checkbox" name="trust"> Trust user-id</label>
          <fieldset><legend>Federated exchanges</legend>
            <label>Exchange <input name="exchange" placeholder="the federated exchange's name"></label>
            <label>Max hops <input name="hops" type="number" min="1" placeholder="1"></label>
            <label>Expires (ms) <input name="expires" type="number" min="1"></label>
            <label>Message TTL (ms) <input name="ttl" type="number" min="0"></label></fieldset>
          <fieldset><legend>Federated queues</legend>
            <label>Queue <input name="queue" placeholder="the federated queue's name"></label>
            <label>Consumer tag <input name="tag"></label></fieldset>
          <div><button class="button">Add upstream</button></div></form></section>`;
  },
  actions: {
    async remove(el, ctx) {
      if (!(await confirmDialog(`Delete the upstream ${el.dataset.name}?`, "Delete"))) return;
      await api(`parameters/federation-upstream/${enc(el.dataset.vhost)}/${enc(el.dataset.name)}`, { method: "DELETE" })
        .then(() => ctx.refresh(true), (e) => toast(e.message, "err"));
    },
  },
  forms: {
    async add(form, ctx) {
      const d = formData(form);
      const value = { uri: d.uri, "ack-mode": d.ack, "trust-user-id": !!d.trust };
      const opt = { prefetch: "prefetch-count", delay: "reconnect-delay", hops: "max-hops", expires: "expires", ttl: "message-ttl",
        exchange: "exchange", queue: "queue", tag: "consumer-tag" };
      for (const [k, key] of Object.entries(opt)) if (d[k] !== undefined && d[k] !== "") value[key] = d[k];
      await api(`parameters/federation-upstream/${enc(d.vhost)}/${enc(d.name)}`, { method: "PUT", body: { value } });
      toast("Upstream added");
      ctx.refresh(true);
    },
  },
};

const adminIndex = {
  title: "Admin",
  async render(ctx) {
    ctx.go(isAdmin(ctx) ? "#/admin/users" : "#/admin/policies");
    return html``;
  },
};

export const adminRoutes = [
  { path: ["admin"], view: adminIndex },
  { path: ["admin", "users"], view: users, tab: "admin" },
  { path: ["admin", "users", ":name"], view: user, tab: "admin" },
  { path: ["admin", "vhosts"], view: vhosts, tab: "admin" },
  { path: ["admin", "vhosts", ":name"], view: vhost, tab: "admin" },
  { path: ["admin", "policies"], view: policies, tab: "admin" },
  { path: ["admin", "limits"], view: limits, tab: "admin" },
  { path: ["admin", "feature-flags"], view: featureFlags, tab: "admin" },
  { path: ["admin", "deprecated-features"], view: deprecatedFeatures, tab: "admin" },
  { path: ["admin", "cluster"], view: cluster, tab: "admin" },
  { path: ["admin", "tracing"], view: tracing, tab: "admin" },
  { path: ["admin", "shovels"], view: shovelStatus, tab: "admin" },
  { path: ["admin", "dynamic-shovels"], view: dynamicShovels, tab: "admin" },
  { path: ["admin", "federation"], view: federationStatus, tab: "admin" },
  { path: ["admin", "federation-upstreams"], view: federationUpstreams, tab: "admin" },
];

export { readArgs };
