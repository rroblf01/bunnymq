// Small SVG time-series charts. The broker keeps the history: objects
// fetched with HISTORY carry "samples" in their *_details, which become the
// chart's points. Without them, each sampler records values at every refresh.

import { html, raw, fmtNum, fmtRate } from "./core.js";

const WINDOW_MS = 10 * 60 * 1000;
const samplers = new Map();

// HISTORY asks the API for ten minutes of samples, every five seconds.
export const HISTORY = ["lengths", "msg_rates", "data_rates"].map((k) => `${k}_age=600&${k}_incr=5`).join("&");

// fromSamples sets a chart's points from the broker's samples: details maps
// series keys to *_details objects. Counters become per-second rates. It
// returns false when the objects carry no samples.
export function fromSamples(key, details, { counters = false } = {}) {
  const entries = Object.entries(details).filter(([, d]) => Array.isArray(d?.samples) && d.samples.length > 1);
  if (!entries.length) return false;
  const byTime = new Map();
  for (const [k, d] of entries) {
    const s = [...d.samples].reverse(); // oldest first
    s.forEach((p, i) => {
      let v = p.sample;
      if (counters) {
        if (!i) return;
        const dt = (p.timestamp - s[i - 1].timestamp) / 1000;
        v = dt > 0 && p.sample >= s[i - 1].sample ? (p.sample - s[i - 1].sample) / dt : 0;
      }
      if (!byTime.has(p.timestamp)) byTime.set(p.timestamp, {});
      byTime.get(p.timestamp)[k] = v;
    });
  }
  const points = [...byTime.entries()].sort((a, b) => a[0] - b[0]).map(([t, v]) => ({ t, v }));
  samplers.set(key, { points, last: null });
  return true;
}

// sample records values for a chart key. Counters (cumulative totals) become
// rates; gauges are stored as they are.
export function sample(key, values, { counters = false } = {}) {
  const now = Date.now();
  let s = samplers.get(key);
  if (!s) {
    s = { points: [], last: null };
    samplers.set(key, s);
  }
  if (counters) {
    if (s.last) {
      const dt = (now - s.last.t) / 1000;
      if (dt > 0.2) {
        const rates = {};
        for (const [k, v] of Object.entries(values)) {
          const prev = s.last.v[k];
          rates[k] = prev === undefined || v < prev ? 0 : (v - prev) / dt;
        }
        s.points.push({ t: now, v: rates });
        s.last = { t: now, v: values };
      }
    } else {
      s.last = { t: now, v: values };
    }
  } else {
    s.points.push({ t: now, v: values });
  }
  while (s.points.length && s.points[0].t < now - WINDOW_MS) s.points.shift();
  return s.points;
}

export function latest(key) {
  const s = samplers.get(key);
  return s && s.points.length ? s.points[s.points.length - 1].v : {};
}

const palette = ["#4f46e5", "#0d9488", "#d97706", "#db2777", "#2563eb", "#65a30d", "#9333ea", "#dc2626"];

// chart renders series (an array of [key, label]) from a sampler as an SVG
// line chart with a legend showing the latest values.
export function chart(key, series, { rate = false, height = 150, wide = false } = {}) {
  const points = samplers.get(key)?.points || [];
  const W = wide ? 1240 : 640;
  const H = wide ? 180 : height;
  const pad = { l: 46, r: 8, t: 8, b: 20 };
  const now = Date.now();
  const t0 = now - WINDOW_MS;
  let max = 0;
  for (const p of points) for (const [k] of series) max = Math.max(max, p.v[k] || 0);
  max = niceMax(max);
  const x = (t) => pad.l + ((t - t0) / WINDOW_MS) * (W - pad.l - pad.r);
  const y = (v) => H - pad.b - (v / max) * (H - pad.t - pad.b);
  const grid = [0, 0.25, 0.5, 0.75, 1].map((f) => {
    const v = max * f;
    return `<line x1="${pad.l}" x2="${W - pad.r}" y1="${y(v)}" y2="${y(v)}" class="grid"/>` +
      `<text x="${pad.l - 6}" y="${y(v) + 4}" class="axis" text-anchor="end">${short(v)}</text>`;
  });
  const ticks = [10, 8, 6, 4, 2, 0].map((m) => {
    const t = now - m * 60000;
    return `<text x="${x(t)}" y="${H - 4}" class="axis" text-anchor="middle">${m ? `-${m}m` : "now"}</text>`;
  });
  const lines = series.map(([k], i) => {
    if (points.length < 2) return "";
    const d = points.map((p, j) => `${j ? "L" : "M"}${x(p.t).toFixed(1)},${y(p.v[k] || 0).toFixed(1)}`).join("");
    return `<path d="${d}" stroke="${palette[i % palette.length]}" class="series"/>`;
  });
  const last = points.length ? points[points.length - 1].v : {};
  const legend = series.map(
    ([k, label], i) => html`<div class="legend-item"><i style="background:${palette[i % palette.length]}"></i>
      <span>${label}</span><b>${rate ? fmtRate(last[k] || 0) : fmtNum(last[k] || 0)}</b></div>`,
  );
  const svg = `<svg viewBox="0 0 ${W} ${H}" class="chart-svg" role="img">${grid.join("")}${ticks.join("")}${lines.join("")}</svg>`;
  return html`<div class="chart"><div class="chart-plot">${raw(svg)}</div><div class="legend">${legend}</div></div>`;
}

function niceMax(v) {
  if (v <= 0) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 2, 2.5, 5, 10]) if (v <= m * p) return m * p;
  return 10 * p;
}

function short(v) {
  if (v >= 1e9) return `${+(v / 1e9).toFixed(1)}G`;
  if (v >= 1e6) return `${+(v / 1e6).toFixed(1)}M`;
  if (v >= 1e3) return `${+(v / 1e3).toFixed(1)}k`;
  return `${+v.toFixed(v < 10 ? 1 : 0)}`;
}

// meter renders a usage bar, red past the limit's alarm.
export function meter(used, limit, label, alarm = false) {
  const pct = limit ? Math.min(100, (used / limit) * 100) : 0;
  return html`<div class="meter ${alarm ? "alarm" : pct > 80 ? "warn" : ""}" title="${label}">
    <div class="meter-fill" style="width:${pct.toFixed(1)}%"></div><span>${label}</span></div>`;
}
