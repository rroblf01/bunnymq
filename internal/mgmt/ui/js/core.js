// Shared helpers for the management UI: credentials, API calls, HTML
// escaping, formatting, tables, forms and dialogs. No dependencies.

const AUTH_KEY = "bunnymq.auth";

export const session = {
  get auth() {
    return sessionStorage.getItem(AUTH_KEY) || localStorage.getItem(AUTH_KEY);
  },
  save(user, password, remember) {
    const value = "Basic " + btoa(unescape(encodeURIComponent(`${user}:${password}`)));
    sessionStorage.setItem(AUTH_KEY, value);
    if (remember) localStorage.setItem(AUTH_KEY, value);
    else localStorage.removeItem(AUTH_KEY);
  },
  clear() {
    sessionStorage.removeItem(AUTH_KEY);
    localStorage.removeItem(AUTH_KEY);
  },
  user: null,
};

export class ApiError extends Error {
  constructor(status, reason) {
    super(reason || `HTTP ${status}`);
    this.status = status;
  }
}

// api calls the management API. path is relative to /api/; body is sent as
// JSON. A 401 drops the stored credentials and shows the login form.
export async function api(path, { method = "GET", body, headers = {}, raw = false } = {}) {
  const init = { method, headers: { ...headers }, cache: "no-store" };
  if (session.auth) init.headers.Authorization = session.auth;
  if (body !== undefined) {
    init.headers["Content-Type"] = "application/json";
    init.body = typeof body === "string" ? body : JSON.stringify(body);
  }
  const res = await fetch("/api/" + path, init);
  if (res.status === 401 && path !== "whoami") {
    session.clear();
    window.dispatchEvent(new Event("bunnymq:logout"));
  }
  if (!res.ok) {
    let reason = res.statusText;
    try {
      const err = await res.json();
      reason = err.reason || err.error || reason;
    } catch {
      /* not JSON */
    }
    throw new ApiError(res.status, reason);
  }
  if (raw) return res;
  if (res.status === 204 || res.headers.get("Content-Length") === "0") return null;
  const text = await res.text();
  return text ? JSON.parse(text) : null;
}

// enc encodes one path segment, keeping RabbitMQ's %2F for the default vhost.
export const enc = (s) => encodeURIComponent(s);

export function esc(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

// html is a tagged template that escapes every interpolated value unless it
// was produced by html itself (or wrapped in raw()).
class Safe {
  constructor(s) {
    this.s = s;
  }
  toString() {
    return this.s;
  }
}
export const raw = (s) => new Safe(String(s));
export function html(strings, ...values) {
  let out = strings[0];
  values.forEach((v, i) => {
    out += flatten(v) + strings[i + 1];
  });
  return new Safe(out);
}
function flatten(v) {
  if (v instanceof Safe) return v.s;
  if (Array.isArray(v)) return v.map(flatten).join("");
  if (v === null || v === undefined || v === false) return "";
  return esc(v);
}

export function fmtNum(n) {
  if (n === undefined || n === null || n === "") return "";
  if (typeof n !== "number") return String(n);
  return n.toLocaleString("en-US", { maximumFractionDigits: n < 10 && n % 1 ? 2 : 0 });
}

export function fmtRate(n) {
  if (n === undefined || n === null) return "";
  return `${n < 10 ? n.toFixed(1) : Math.round(n).toLocaleString("en-US")}/s`;
}

export function fmtBytes(n) {
  if (n === undefined || n === null || n === "") return "";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0;
  while (Math.abs(n) >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return `${i ? n.toFixed(1) : n} ${units[i]}`;
}

export function fmtDuration(ms) {
  if (ms === undefined || ms === null) return "";
  let s = Math.floor(ms / 1000);
  const d = Math.floor(s / 86400);
  s %= 86400;
  const h = Math.floor(s / 3600);
  s %= 3600;
  const m = Math.floor(s / 60);
  s %= 60;
  if (d) return `${d}d ${h}h`;
  if (h) return `${h}h ${m}m`;
  if (m) return `${m}m ${s}s`;
  return `${s}s`;
}

export function fmtTime(ts) {
  if (!ts) return "";
  const d = new Date(ts);
  return Number.isNaN(d.getTime()) ? String(ts) : d.toLocaleString();
}

export function fmtValue(v) {
  if (v === null || v === undefined) return "";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

export const tag = (label, kind = "") => html`<span class="tag ${kind}">${label}</span>`;
export const yes = (v) => (v ? tag("yes", "ok") : tag("no", "muted"));

// args renders a RabbitMQ arguments table as compact key/value tags.
export function argTags(args) {
  if (!args || !Object.keys(args).length) return "";
  return html`${Object.entries(args)
    .filter(([k]) => argNames[k] !== null)
    .map(([k, v]) => html`<span class="arg" title="${k}: ${fmtValue(v)}">${shortArg(k)}</span>`)}`;
}
const argNames = {
  "x-message-ttl": "TTL",
  "x-expires": "Exp",
  "x-max-length": "Lim",
  "x-max-length-bytes": "Lim B",
  "x-dead-letter-exchange": "DLX",
  "x-dead-letter-routing-key": "DLK",
  "x-max-priority": "Pri",
  "x-queue-mode": "Mode",
  "x-single-active-consumer": "SAC",
  "x-delivery-limit": "DL",
  "x-overflow": "Ovfl",
  "x-max-age": "Age",
  "x-stream-max-segment-size-bytes": "Seg",
  "x-queue-type": null,
};
function shortArg(k) {
  return argNames[k] === undefined ? k.replace(/^x-/, "") : argNames[k];
}

// detailsTable renders a two-column property table.
export function props(rows) {
  const body = rows
    .filter((r) => r && r[1] !== undefined && r[1] !== null && r[1] !== "")
    .map(([k, v]) => html`<tr><th>${k}</th><td>${v}</td></tr>`);
  return html`<table class="props">${body}</table>`;
}

export function kvTable(obj) {
  if (!obj || !Object.keys(obj).length) return html`<span class="muted">none</span>`;
  return props(Object.entries(obj).map(([k, v]) => [k, typeof v === "object" ? html`<code>${JSON.stringify(v)}</code>` : String(v)]));
}

export function toast(message, kind = "ok") {
  const box = document.getElementById("toasts");
  const el = document.createElement("div");
  el.className = `toast ${kind}`;
  el.textContent = message;
  box.appendChild(el);
  setTimeout(() => el.classList.add("hide"), 3500);
  setTimeout(() => el.remove(), 4000);
}

// confirmDialog asks for confirmation in a modal; it resolves to true or false.
export function confirmDialog(message, okLabel = "Delete") {
  return new Promise((resolve) => {
    const dlg = document.createElement("dialog");
    dlg.className = "modal";
    dlg.innerHTML = html`<form method="dialog"><p>${message}</p>
      <div class="row end"><button value="cancel" class="button ghost">Cancel</button>
      <button value="ok" class="button danger">${okLabel}</button></div></form>`.toString();
    document.body.appendChild(dlg);
    dlg.addEventListener("close", () => {
      resolve(dlg.returnValue === "ok");
      dlg.remove();
    });
    dlg.showModal();
  });
}

// run wraps an action with error reporting and an optional success message.
export async function run(fn, success) {
  try {
    const r = await fn();
    if (success) toast(success);
    return r ?? true;
  } catch (e) {
    toast(e.message, "err");
    return false;
  }
}

// formData reads a form into a plain object; numeric inputs become numbers
// and checkboxes booleans.
export function formData(form) {
  const out = {};
  for (const el of form.elements) {
    if (!el.name || el.disabled) continue;
    if (el.type === "checkbox") out[el.name] = el.checked;
    else if (el.type === "number") out[el.name] = el.value === "" ? undefined : Number(el.value);
    else out[el.name] = el.value;
  }
  return out;
}

// argRows is an editable list of key = value [type] rows, like RabbitMQ's
// arguments editor. Values are typed as string, number, boolean or list.
export function argEditor(name, presets = []) {
  const chips = presets.length
    ? html`<div class="presets">Add: ${presets.map((p) => html`<button type="button" class="link" data-arg="${p[0]}" data-type="${p[1] || "string"}">${p[2] || p[0]}</button>`)}</div>`
    : "";
  return html`<div class="args" data-args="${name}">${argRow()}</div>${chips}`;
}
function argRow(key = "", type = "string") {
  return html`<div class="argrow"><input class="k" placeholder="key" value="${key}"> = <input class="v" placeholder="value">
    <select class="t">${["string", "number", "boolean", "list"].map((t) => html`<option ${t === type ? "selected" : ""}>${t}</option>`)}</select></div>`;
}
export function bindArgEditors(root) {
  root.querySelectorAll(".args").forEach((box) => {
    const grow = () => {
      const rows = [...box.querySelectorAll(".argrow")];
      if (rows[rows.length - 1].querySelector(".k").value) box.insertAdjacentHTML("beforeend", argRow().toString());
    };
    box.addEventListener("input", grow);
    const presets = box.nextElementSibling;
    if (presets && presets.classList.contains("presets")) {
      presets.addEventListener("click", (e) => {
        const b = e.target.closest("[data-arg]");
        if (!b) return;
        const rows = [...box.querySelectorAll(".argrow")];
        const empty = rows.find((r) => !r.querySelector(".k").value);
        empty.querySelector(".k").value = b.dataset.arg;
        empty.querySelector(".t").value = b.dataset.type;
        empty.querySelector(".v").focus();
        grow();
      });
    }
  });
}
export function readArgs(root, name) {
  const box = root.querySelector(`[data-args="${name}"]`);
  const out = {};
  if (!box) return out;
  for (const row of box.querySelectorAll(".argrow")) {
    const k = row.querySelector(".k").value.trim();
    if (!k) continue;
    const v = row.querySelector(".v").value;
    switch (row.querySelector(".t").value) {
      case "number":
        if (Number.isNaN(Number(v))) throw new Error(`${k}: not a number`);
        out[k] = Number(v);
        break;
      case "boolean":
        out[k] = v === "true" || v === "1" || v === "yes";
        break;
      case "list":
        out[k] = v.split(",").map((s) => s.trim()).filter(Boolean);
        break;
      default:
        out[k] = v;
    }
  }
  return out;
}

export function debounce(fn, ms = 250) {
  let t;
  return (...a) => {
    clearTimeout(t);
    t = setTimeout(() => fn(...a), ms);
  };
}

export function download(name, text, type = "application/json") {
  const url = URL.createObjectURL(new Blob([text], { type }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
