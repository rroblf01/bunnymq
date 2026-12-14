// Entry point: login, navigation, periodic refresh and event delegation.
//
// A view is { title, render(ctx) -> html, actions, forms, after(root, ctx) }.
// render may mark regions with data-live and an id; periodic refreshes only
// replace those regions, so forms the user is filling in are left alone.

import { api, session, html, esc, toast, run, ApiError, bindArgEditors } from "./core.js";
import { routes } from "./views.js";
import { HISTORY } from "./charts.js";

const app = document.getElementById("app");
const state = {
  vhost: localStorage.getItem("bunnymq.vhost") || "",
  interval: Number(localStorage.getItem("bunnymq.interval") || 5000),
  whoami: null,
  overview: null,
  vhosts: [],
  lists: {},
  timer: null,
  rendering: false,
  route: null,
};

// ---- login -----------------------------------------------------------------

function showLogin(message = "") {
  stopTimer();
  state.whoami = null;
  state.route = null;
  document.title = "BunnyMQ Management";
  app.innerHTML = html`<div class="login">
    <form class="login-box" id="login">
      <div class="brand big"><span class="logo">B</span><span>BunnyMQ</span></div>
      <p class="muted">Management</p>
      ${message ? html`<div class="error">${message}</div>` : ""}
      <label>Username<input name="user" autocomplete="username" required autofocus></label>
      <label>Password<input name="password" type="password" autocomplete="current-password"></label>
      <label class="check"><input type="checkbox" name="remember"> Remember me</label>
      <button class="button wide">Log in</button>
    </form></div>`.toString();
  document.getElementById("login").addEventListener("submit", async (e) => {
    e.preventDefault();
    const f = e.target;
    session.save(f.user.value, f.password.value, f.remember.checked);
    await start();
  });
}

async function start() {
  try {
    state.whoami = await api("whoami");
  } catch (e) {
    session.clear();
    showLogin(e instanceof ApiError && e.status === 401 ? (e.message === "Not_Authorized" ? "Login failed" : e.message) : e.message);
    return;
  }
  session.user = state.whoami;
  // The stream pages exist while rabbitmq_stream_management is enabled.
  state.streamMgmt = await api("stream/connections?page=1&page_size=1").then(() => true, () => false);
  // The tracing page exists while rabbitmq_tracing is enabled, the shovel
  // pages while rabbitmq_shovel_management is and the federation pages while
  // rabbitmq_federation_management is.
  // /api/nodes needs the monitoring tag; asking otherwise would log a 403.
  const tags = state.whoami.tags || [];
  const plugins = tags.includes("administrator") || tags.includes("monitoring")
    ? await api("nodes").then((nodes) => nodes.flatMap((n) => n.enabled_plugins || []), () => [])
    : [];
  state.tracing = tags.includes("administrator") && plugins.includes("rabbitmq_tracing");
  state.shovels = plugins.includes("rabbitmq_shovel_management");
  state.federation = plugins.includes("rabbitmq_federation_management");
  renderShell();
  await navigate();
}

window.addEventListener("bunnymq:logout", () => showLogin("Your session has expired, please log in again."));

// ---- shell -----------------------------------------------------------------

const nav = [
  ["overview", "Overview"],
  ["connections", "Connections"],
  ["stream-connections", "Stream Connections"],
  ["channels", "Channels"],
  ["exchanges", "Exchanges"],
  ["queues", "Queues and Streams"],
  ["protocols", "Protocols"],
  ["admin", "Admin"],
];

function canSee(section) {
  const tags = state.whoami?.tags || [];
  const admin = tags.includes("administrator");
  if (section === "admin") return admin || tags.includes("policymaker");
  if (section === "stream-connections") return !!state.streamMgmt;
  return true;
}

function renderShell() {
  const who = state.whoami;
  app.innerHTML = html`
    <header class="topbar">
      <a class="brand" href="#/"><span class="logo">B</span><span>BunnyMQ</span></a>
      <div class="cluster" id="cluster"></div>
      <div class="top-actions">
        <label>Virtual host
          <select id="vhost"><option value="">All</option></select></label>
        <label>Refresh
          <select id="interval">${[
            [5000, "every 5 s"],
            [10000, "every 10 s"],
            [30000, "every 30 s"],
            [60000, "every 1 min"],
            [0, "off"],
          ].map(([v, l]) => html`<option value="${v}" ${v === state.interval ? "selected" : ""}>${l}</option>`)}</select></label>
        <span class="user" title="${(who.tags || []).join(", ")}">${who.name}</span>
        <button class="button ghost small" id="logout">Log out</button>
      </div>
    </header>
    <nav class="tabs" id="tabs">${nav.filter(([k]) => canSee(k)).map(([k, l]) => html`<a href="#/${k}" data-tab="${k}">${l}</a>`)}</nav>
    <main class="content" id="view"></main>
    <footer class="footer" id="footer"></footer>`.toString();
  document.getElementById("logout").addEventListener("click", () => {
    session.clear();
    location.hash = "#/";
    showLogin();
  });
  document.getElementById("vhost").addEventListener("change", (e) => {
    state.vhost = e.target.value;
    localStorage.setItem("bunnymq.vhost", state.vhost);
    state.lists = {};
    refresh(true);
  });
  document.getElementById("interval").addEventListener("change", (e) => {
    state.interval = Number(e.target.value);
    localStorage.setItem("bunnymq.interval", String(state.interval));
    schedule();
  });
  const view = document.getElementById("view");
  view.addEventListener("click", onClick);
  view.addEventListener("submit", onSubmit);
  view.addEventListener("change", onChange);
  view.addEventListener("input", onInput);
}

async function loadHeader() {
  const [overview, vhosts] = await Promise.all([api(`overview?${HISTORY}`), api(`vhosts?${HISTORY}`).catch(() => [])]);
  state.overview = overview;
  state.vhosts = vhosts;
  if (state.vhost && !vhosts.some((v) => v.name === state.vhost)) state.vhost = "";
  const sel = document.getElementById("vhost");
  if (sel) {
    sel.innerHTML = html`<option value="">All</option>${vhosts.map((v) => html`<option ${v.name === state.vhost ? "selected" : ""}>${v.name}</option>`)}`.toString();
  }
  const cluster = document.getElementById("cluster");
  if (cluster) {
    cluster.innerHTML = html`<span>Cluster <b>${overview.cluster_name}</b></span>
      <span class="muted">${overview.product_name} ${overview.product_version}</span>`.toString();
  }
  const footer = document.getElementById("footer");
  if (footer) {
    footer.innerHTML = html`<a href="/metrics" target="_blank" rel="noopener">Prometheus metrics</a>
      <span class="muted">Last update ${new Date().toLocaleTimeString()}</span>`.toString();
  }
}

// ---- routing ---------------------------------------------------------------

function parseHash() {
  const parts = location.hash.replace(/^#\/?/, "").split("/").filter((p) => p !== "").map(decodeURIComponent);
  return parts.length ? parts : ["overview"];
}

function resolve(parts) {
  for (const r of routes) {
    if (r.path.length !== parts.length) continue;
    const params = {};
    let ok = true;
    r.path.forEach((seg, i) => {
      if (seg.startsWith(":")) params[seg.slice(1)] = parts[i];
      else if (seg !== parts[i]) ok = false;
    });
    if (ok) return { view: r.view, params, tab: r.tab || parts[0] };
  }
  return null;
}

async function navigate() {
  if (!state.whoami) return;
  const parts = parseHash();
  const found = resolve(parts);
  state.route = found;
  document.querySelectorAll("#tabs a").forEach((a) => a.classList.toggle("active", found && a.dataset.tab === found.tab));
  const view = document.getElementById("view");
  if (!found) {
    view.innerHTML = html`<div class="empty">Page not found. <a href="#/">Back to the overview</a></div>`.toString();
    return;
  }
  view.innerHTML = `<div class="loading">Loading…</div>`;
  await refresh(true);
}

window.addEventListener("hashchange", navigate);

function ctx() {
  return { state, params: state.route?.params || {}, refresh: (full = true) => refresh(full), go: (h) => (location.hash = h) };
}

// refresh renders the current view. A full refresh replaces the whole page;
// otherwise only data-live regions are swapped.
async function refresh(full = false) {
  if (!state.route) return;
  if (state.rendering) {
    state.pending = state.pending || { full: false };
    state.pending.full ||= full;
    return;
  }
  state.rendering = true;
  const route = state.route;
  const view = document.getElementById("view");
  if (!view) {
    state.rendering = false;
    return;
  }
  try {
    await loadHeader();
    const c = ctx();
    const out = (await route.view.render(c)).toString();
    if (route !== state.route || !view.isConnected) return;
    document.title = `${typeof route.view.title === "function" ? route.view.title(c) : route.view.title} - BunnyMQ`;
    if (full || !view.querySelector("[data-live]")) {
      view.innerHTML = out;
      bindArgEditors(view);
    } else {
      const tpl = document.createElement("template");
      tpl.innerHTML = out;
      view.querySelectorAll("[data-live]").forEach((el) => {
        const next = tpl.content.getElementById(el.id);
        if (next && next.innerHTML !== el.innerHTML && !el.contains(document.activeElement)) el.replaceWith(next);
      });
    }
    route.view.after?.(view, c);
  } catch (e) {
    if (route !== state.route || !view.isConnected) return;
    if (e instanceof ApiError && e.status === 404) {
      view.innerHTML = html`<div class="empty">Object not found: it may have been deleted. <a href="#/${state.route.tab}">Back</a></div>`.toString();
    } else if (!(e instanceof ApiError && e.status === 401)) {
      if (full) view.innerHTML = html`<div class="error">${e.message}</div>`.toString();
      else toast(e.message, "err");
    }
  } finally {
    state.rendering = false;
    const pending = state.pending;
    state.pending = null;
    if (pending) await refresh(pending.full);
    else schedule();
  }
}

function stopTimer() {
  clearTimeout(state.timer);
  state.timer = null;
}

function schedule() {
  stopTimer();
  if (state.interval && state.whoami) {
    state.timer = setTimeout(() => {
      if (document.hidden) schedule();
      else refresh(false);
    }, state.interval);
  }
}

// ---- event delegation ------------------------------------------------------

async function onClick(e) {
  const el = e.target.closest("[data-action]");
  if (!el || !state.route) return;
  const fn = state.route.view.actions?.[el.dataset.action];
  if (!fn) return;
  e.preventDefault();
  el.disabled = true;
  try {
    await fn(el, ctx());
  } finally {
    el.disabled = false;
  }
}

async function onSubmit(e) {
  const form = e.target;
  const fn = state.route?.view.forms?.[form.dataset.form];
  if (!fn) return;
  e.preventDefault();
  const button = form.querySelector("button:not([type=button])");
  if (button) button.disabled = true;
  try {
    const ok = await run(() => fn(form, ctx()));
    if (ok && form.dataset.reset !== "false") form.reset();
  } finally {
    if (button) button.disabled = false;
  }
}

function onChange(e) {
  const fn = state.route?.view.changes?.[e.target.dataset.change];
  if (fn) fn(e.target, ctx());
}

let inputTimer;
function onInput(e) {
  const fn = state.route?.view.inputs?.[e.target.dataset.input];
  if (!fn) return;
  clearTimeout(inputTimer);
  inputTimer = setTimeout(() => fn(e.target, ctx()), 300);
}

document.addEventListener("visibilitychange", () => {
  if (!document.hidden && state.whoami) refresh(false);
});

// ---- boot ------------------------------------------------------------------

if (session.auth) start();
else showLogin();

export { esc };
