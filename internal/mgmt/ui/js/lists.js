// Paged, filterable, sortable object lists backed by the API's own paging
// (page, page_size, name, use_regex, sort, sort_reverse).

import { api, enc, html } from "./core.js";

export function listState(ctx, key) {
  const lists = ctx.state.lists;
  if (!lists[key]) lists[key] = { page: 1, size: 50, name: "", regex: false, sort: "", rev: false };
  return lists[key];
}

// fetchList loads one page. base is the collection path (such as "queues");
// scoped collections are narrowed to the selected vhost.
export async function fetchList(ctx, key, base, { scoped = true } = {}) {
  const st = listState(ctx, key);
  const path = scoped && ctx.state.vhost ? `${base}/${enc(ctx.state.vhost)}` : base;
  const q = new URLSearchParams({ page: st.page, page_size: st.size });
  if (st.name) q.set("name", st.name);
  if (st.regex) q.set("use_regex", "true");
  if (st.sort) {
    q.set("sort", st.sort);
    q.set("sort_reverse", String(st.rev));
  }
  try {
    return await api(`${path}?${q}`);
  } catch (e) {
    if (st.page > 1 && /page_out_of_range/.test(e.message)) {
      st.page = 1;
      return fetchList(ctx, key, base, { scoped });
    }
    throw e;
  }
}

export function listControls(ctx, key, env, noun) {
  const st = listState(ctx, key);
  const pages = Math.max(1, env.page_count || 1);
  const pageOptions = Array.from({ length: pages }, (_, i) => html`<option value="${i + 1}" ${i + 1 === st.page ? "selected" : ""}>${i + 1}</option>`);
  return html`<div class="list-controls">
    <span>Page <select data-change="page" data-list="${key}">${pageOptions}</select> of ${pages}</span>
    <label>Filter <input data-input="filter" data-list="${key}" value="${st.name}" placeholder="name"></label>
    <label class="check"><input type="checkbox" data-change="regex" data-list="${key}" ${st.regex ? "checked" : ""}> Regex</label>
    <span class="muted">Displaying ${env.item_count ?? 0} of ${env.filtered_count ?? 0} ${noun}${env.filtered_count !== env.total_count ? ` (${env.total_count} total)` : ""}</span>
    <label class="push">Page size <select data-change="size" data-list="${key}">${[20, 50, 100, 500].map((n) => html`<option ${n === st.size ? "selected" : ""}>${n}</option>`)}</select></label>
  </div>`;
}

// table renders columns [label, sortField|null, cellFn] for rows.
export function table(ctx, key, columns, rows, empty = "No items") {
  const st = key ? listState(ctx, key) : null;
  if (!rows.length) return html`<div class="empty">${empty}</div>`;
  const head = columns.map(([label, sort, , cls]) => {
    if (!st || !sort) return html`<th class="${cls || ""}">${label}</th>`;
    const mark = st.sort === sort ? (st.rev ? " ▾" : " ▴") : "";
    return html`<th class="sortable ${cls || ""}" data-action="sort" data-list="${key}" data-sort="${sort}">${label}${mark}</th>`;
  });
  const body = rows.map((r) => html`<tr>${columns.map(([, , cell, cls]) => html`<td class="${cls || ""}">${cell(r)}</td>`)}</tr>`);
  return html`<div class="table-wrap"><table class="list"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
}

// listHandlers are merged into every view that shows lists.
export const listHandlers = {
  actions: {
    sort(el, ctx) {
      const st = listState(ctx, el.dataset.list);
      if (st.sort === el.dataset.sort) st.rev = !st.rev;
      else {
        st.sort = el.dataset.sort;
        st.rev = false;
      }
      ctx.refresh(true);
    },
  },
  changes: {
    page(el, ctx) {
      listState(ctx, el.dataset.list).page = Number(el.value);
      ctx.refresh(true);
    },
    size(el, ctx) {
      const st = listState(ctx, el.dataset.list);
      st.size = Number(el.value);
      st.page = 1;
      ctx.refresh(true);
    },
    regex(el, ctx) {
      const st = listState(ctx, el.dataset.list);
      st.regex = el.checked;
      st.page = 1;
      ctx.refresh(true);
    },
  },
  inputs: {
    filter(el, ctx) {
      const st = listState(ctx, el.dataset.list);
      st.name = el.value;
      st.page = 1;
      ctx.refresh(true).then(() => {
        const input = document.querySelector(`[data-input="filter"][data-list="${el.dataset.list}"]`);
        if (input) {
          input.focus();
          input.setSelectionRange(input.value.length, input.value.length);
        }
      });
    },
  },
};

// withLists merges list handlers into a view definition.
export function withLists(view) {
  return {
    ...view,
    actions: { ...listHandlers.actions, ...(view.actions || {}) },
    changes: { ...listHandlers.changes, ...(view.changes || {}) },
    inputs: { ...listHandlers.inputs, ...(view.inputs || {}) },
  };
}

export function rate(obj, key) {
  const d = obj?.[`${key}_details`];
  return d && typeof d.rate === "number" ? d.rate : null;
}
