// Phase 1: India map + metric toggle, current month, values table.
// Phase 2a: choose a region (map click, dropdown or table row) -> zoom, fade others,
//           breadcrumb, and a summary card comparing the month with its 2010–2020 normal.
// Phase 2b: a chosen region shows its states, coloured on their own scale; choose a state
//           (map click, State dropdown or table row) -> India › Region › State.
import { createMap } from "./map.js";

// Sequential, one hue light -> dark. Temperature: orange; rainfall: blue.
const RAMPS = {
  temperature: ["#fde7d9", "#fbc8a6", "#f8a672", "#f47230", "#d95b1c", "#b04512", "#7f310c"],
  precipitation: ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
};
const NOTES = {
  temperature:
    "Average daily high: the mean of each day's maximum 2 m air temperature over the period, area-weighted over the area.",
  precipitation:
    "Total rainfall over the period (bias-corrected precipitation), area-weighted over the area. A month in progress shows the total so far.",
};
const REGION_KEYS = ["north", "south", "east", "west", "central"];
// Direction words per metric: warmer/cooler, wetter/drier (colour is a hint, the words carry it).
const DIRECTION = {
  temperature: { above: ["warmer than normal", "dir-warm"], below: ["cooler than normal", "dir-cool"], normal: ["about normal", "dir-normal"] },
  precipitation: { above: ["wetter than normal", "dir-wet"], below: ["drier than normal", "dir-dry"], normal: ["about normal", "dir-normal"] },
};
const NO_DATA = "#d3d8de";

const $ = (sel) => document.querySelector(sel);
const params = new URLSearchParams(location.search);
const ui = {
  metric: params.get("metric") === "precipitation" ? "precipitation" : "temperature",
  region: REGION_KEYS.includes(params.get("region")) ? params.get("region") : null,
  state: params.get("state") || null, // validated against /api/areas in main()
};
const cache = new Map();
let mapApi = null;
let areaList = []; // /api/areas
let stateMeta = {}; // area_key -> { name, region }
let current = null; // last region-level ValuesOut
let currentStates = null; // last state-level ValuesOut for ui.region
let drawnStatesFor = null; // region whose state shapes are on the map
let token = 0; // ignore out-of-order responses

// ---------------------------------------------------------------- helpers
async function getJSON(url) {
  const res = await fetch(url, { headers: { Accept: "application/json" } });
  if (!res.ok) {
    let detail = res.statusText;
    try { detail = (await res.json()).detail || detail; } catch { /* not JSON */ }
    throw new Error(`${res.status}: ${detail}`);
  }
  return res.json();
}

function cached(url) {
  if (!cache.has(url)) {
    const p = getJSON(url).catch((e) => { cache.delete(url); throw e; }); // allow a retry
    cache.set(url, p);
  }
  return cache.get(url);
}

function fmtValue(v, decimals, unit) {
  if (v === null || v === undefined) return "–";
  const n = new Intl.NumberFormat("en-IN", { minimumFractionDigits: decimals, maximumFractionDigits: decimals }).format(v);
  return `${n} ${unit}`;
}

function fmtDate(iso) {
  return new Date(`${iso}T00:00:00`).toLocaleDateString("en-IN", { day: "numeric", month: "short", year: "numeric" });
}

const escapeHtml = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const regionName = (key) => (key ? key[0].toUpperCase() + key.slice(1) : "");

function hexToRgb(h) { return [1, 3, 5].map((i) => parseInt(h.slice(i, i + 2), 16)); }
function rgbToHex(c) { return "#" + c.map((x) => Math.round(x).toString(16).padStart(2, "0")).join(""); }

/** Colour for t in [0,1] along a ramp (linear between stops). */
function rampColour(ramp, t) {
  const x = Math.min(1, Math.max(0, t)) * (ramp.length - 1);
  const i = Math.min(ramp.length - 2, Math.floor(x));
  const a = hexToRgb(ramp[i]), b = hexToRgb(ramp[i + 1]), f = x - i;
  return rgbToHex(a.map((v, k) => v + (b[k] - v) * f));
}

/** Scale over a set of areas (the five regions, or one region's states).
 *  Rainfall is heavily skewed (one wet area can be 50x a dry one), so it uses a
 *  square-root scale; temperature is linear. */
function makeScale(values, metric) {
  const ramp = RAMPS[metric];
  const nums = values.filter((v) => v !== null && v !== undefined);
  let lo = Math.min(...nums), hi = Math.max(...nums);
  if (!isFinite(lo)) return { lo: null, hi: null, sqrt: false, colour: () => null };
  if (hi - lo < 1e-9) { lo = Math.max(0, lo - 1); hi += 1; }
  const sqrt = metric === "precipitation";
  const f = sqrt ? (v) => Math.sqrt(Math.max(0, v)) : (v) => v;
  const a = f(lo), b = f(hi);
  // Start just above the lightest step so the lowest area stays visible on the background.
  return { lo, hi, sqrt, colour: (v) => (v === null || v === undefined ? null : rampColour(ramp, 0.12 + 0.88 * ((f(v) - a) / (b - a)))) };
}

const regionAreas = () => (current ? current.areas.filter((a) => a.level === "region") : []);
const regionScale = () => makeScale(regionAreas().map((a) => a.value), ui.metric);
const stateScale = () => makeScale((currentStates ? currentStates.areas : []).map((a) => a.value), ui.metric);

function updateUrl() {
  const url = new URL(location.href);
  url.searchParams.set("metric", ui.metric);
  for (const k of ["region", "state"]) {
    if (ui[k]) url.searchParams.set(k, ui[k]);
    else url.searchParams.delete(k);
  }
  history.replaceState(null, "", url);
}

// ---------------------------------------------------------------- rendering
function renderPeriod(v) {
  const p = v.period;
  const parts = [`<strong>${p.label}</strong>`, p.coverage_label];
  if (p.data_through) parts.push(`data through ${fmtDate(p.data_through)}`);
  let html = parts.join(" · ");
  if (p.preliminary) html += ` <span class="badge" title="Includes GEOS-IT days; MERRA-2 replaces them about a month later">Preliminary</span>`;
  if (p.is_fallback) html += ` <span class="badge badge-info">This month has no data yet; showing the latest month</span>`;
  $("#period").innerHTML = html;
}

function renderLegend() {
  const v = current;
  const ramp = RAMPS[ui.metric];
  const byStates = ui.region && currentStates;
  const scale = byStates ? stateScale() : regionScale();
  const span = byStates ? `${escapeHtml(regionName(ui.region))}'s states` : "the five regions";
  $("#legend").innerHTML = `
    <div class="legend-title">${v.metric_label} (${v.unit})</div>
    <div class="legend-bar" style="background: linear-gradient(to right, ${ramp.slice(1).join(", ")})"></div>
    <div class="legend-ticks"><span>${fmtValue(scale.lo, v.decimals, v.unit)}</span><span>${fmtValue(scale.hi, v.decimals, v.unit)}</span></div>
    <div class="legend-sub">Colours span ${span} this month${scale.sqrt ? " (square-root scale)" : ""}.</div>`;
}

/** Table rows: India + the regions; with a region chosen, India + that region + its states. */
function renderTable() {
  const v = current;
  const rs = regionScale(), ss = stateScale();
  $("#value-head").textContent = `${v.metric_label} (${v.unit})`;
  const india = v.areas.find((a) => a.level === "india");
  const byValue = (a, b) => (b.value ?? -Infinity) - (a.value ?? -Infinity);
  let rows;
  if (ui.region) {
    const region = v.areas.find((a) => a.area_key === ui.region);
    const states = currentStates ? [...currentStates.areas].sort(byValue) : [];
    rows = [india, region, ...states].filter(Boolean);
    $("#values-caption").textContent = `${v.metric_label}: India, ${regionName(ui.region)} and its states, ${v.period.label}`;
  } else {
    rows = [india, ...regionAreas().sort(byValue)].filter(Boolean);
    $("#values-caption").textContent = `${v.metric_label} by region, ${v.period.label}`;
  }
  const selectedKey = ui.state || ui.region || "india";
  $("#values tbody").innerHTML = rows
    .map((a) => {
      const colour = a.level === "state" ? ss.colour(a.value) : rs.colour(a.value);
      const swatch = a.level === "india" ? `<span class="swatch swatch-outline"></span>` : `<span class="swatch" style="background:${colour || NO_DATA}"></span>`;
      const sel = a.area_key === selectedKey ? " selected" : "";
      const coarse = a.level === "state" && a.cells !== null && a.cells <= 3
        ? `&nbsp;<span class="coarse-mark" title="Based on ${a.cells} grid cell${a.cells === 1 ? "" : "s"}: a coarse estimate">≈</span>` : "";
      return `<tr data-key="${a.area_key}" data-level="${a.level}" class="lvl-${a.level}${sel}" tabindex="0" aria-selected="${sel ? "true" : "false"}">
        <td>${swatch}${escapeHtml(a.name)}${coarse}</td>
        <td class="num">${fmtValue(a.value, v.decimals, v.unit)}</td>
        <td class="num">${a.days}</td></tr>`;
    })
    .join("");
  for (const tr of document.querySelectorAll("#values tbody tr")) {
    const { key, level } = tr.dataset;
    const go = () => (level === "state" ? selectState(key) : selectRegion(level === "india" ? null : key));
    if (level !== "india") {
      tr.addEventListener("mouseenter", () => mapApi && mapApi.highlight(level, key));
      tr.addEventListener("mouseleave", () => mapApi && mapApi.highlight(level, null));
    }
    tr.addEventListener("click", go);
    tr.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); go(); } });
  }
  $("#metric-note").textContent = NOTES[v.metric];
}

function renderBreadcrumb() {
  const crumbs = [{ key: "", label: "India", go: () => selectRegion(null) }];
  if (ui.region) crumbs.push({ key: ui.region, label: regionName(ui.region), go: () => selectRegion(ui.region) });
  if (ui.state) crumbs.push({ key: ui.state, label: (stateMeta[ui.state] || {}).name || ui.state });
  const last = crumbs.length - 1;
  const bc = $("#breadcrumb");
  bc.innerHTML = crumbs
    .map((c, i) => (i === last
      ? `<span aria-current="page">${escapeHtml(c.label)}</span>`
      : `<a href="#" data-i="${i}">${escapeHtml(c.label)}</a><span class="sep" aria-hidden="true">›</span>`))
    .join("");
  for (const a of bc.querySelectorAll("a")) {
    a.addEventListener("click", (e) => { e.preventDefault(); crumbs[Number(a.dataset.i)].go(); });
  }
}

function renderSummary(sm) {
  const [words, cls] = (sm.difference.direction && DIRECTION[sm.metric][sm.difference.direction]) || ["", "dir-normal"];
  const normal = sm.normal.prorated
    ? `${fmtValue(sm.normal.comparable, sm.decimals, sm.unit)} expected by now (${fmtValue(sm.normal.full_month, sm.decimals, sm.unit)} for the full month)`
    : fmtValue(sm.normal.full_month, sm.decimals, sm.unit);
  const rows = [`<div><span class="summary-k">Normal</span> ${normal}</div>`,
    `<div class="summary-basis">${escapeHtml(sm.normal.basis)} (${sm.normal.years} years)</div>`];
  if (sm.parent) rows.push(`<div><span class="summary-k">${escapeHtml(sm.parent.name)} region</span> ${fmtValue(sm.parent_value, sm.decimals, sm.unit)}</div>`);
  if (sm.level !== "india") rows.push(`<div><span class="summary-k">All India</span> ${fmtValue(sm.india_value, sm.decimals, sm.unit)}</div>`);
  if (sm.level === "region") rows.push(`<div class="summary-states"><span class="summary-k">States/UTs</span> ${sm.states.map((s) => escapeHtml(s.name)).join(", ")}</div>`);
  if (sm.level === "state" && sm.cells !== null) {
    rows.push(sm.coarse
      ? `<div class="summary-coarse">Coarse estimate: based on ${sm.cells} grid cell${sm.cells === 1 ? "" : "s"} (~55 km each), so it reflects the surrounding area as much as ${escapeHtml(sm.name)} itself.</div>`
      : `<div class="summary-basis">Area-weighted over ${sm.cells} grid cells (~55 km each).</div>`);
  }
  $("#summary").innerHTML = `
    <div class="summary-head">${escapeHtml(sm.name)} · ${sm.metric_label}</div>
    <div class="summary-value">${fmtValue(sm.value, sm.decimals, sm.unit)}${sm.preliminary ? ` <span class="badge">Preliminary</span>` : ""}</div>
    <div class="summary-diff ${cls}">${escapeHtml(sm.difference.label)}${words ? ` · ${words}` : ""}</div>
    <div class="summary-grid">${rows.join("")}</div>`;
}

/** State dropdown: one region's states when a region is chosen, else all, grouped by region. */
function renderStateSelect() {
  const sel = $("#state-select");
  const states = areaList.filter((a) => a.level === "state");
  const opt = (s) => `<option value="${s.area_key}">${escapeHtml(s.name)}</option>`;
  let html = `<option value="">${ui.region ? `All of ${escapeHtml(regionName(ui.region))}` : "All states"}</option>`;
  if (ui.region) html += states.filter((s) => s.region === ui.region).map(opt).join("");
  else html += REGION_KEYS.map((r) => `<optgroup label="${regionName(r)}">${states.filter((s) => s.region === r).map(opt).join("")}</optgroup>`).join("");
  sel.innerHTML = html;
  sel.value = ui.state || "";
}

function paintMap() {
  if (!mapApi || !current) return;
  const rs = regionScale();
  mapApi.setRegionColors(Object.fromEntries(regionAreas().map((a) => [a.area_key, rs.colour(a.value)])));
  if (ui.region && currentStates) {
    const ss = stateScale();
    mapApi.setStateColors(Object.fromEntries(currentStates.areas.map((a) => [a.area_key, ss.colour(a.value)])));
  }
}

function renderAll() {
  if (!current) return;
  renderPeriod(current);
  paintMap();
  renderLegend();
  renderTable();
  renderBreadcrumb();
}

function showTooltip(kind, key, point) {
  const tip = $("#tooltip");
  const src = kind === "state" ? currentStates : current;
  const a = src && src.areas.find((x) => x.area_key === key);
  if (!a) { tip.hidden = true; return; }
  const cells = kind === "state" && a.cells !== null ? `<br>${a.cells} grid cell${a.cells === 1 ? "" : "s"}${a.cells <= 3 ? " · coarse estimate" : ""}` : "";
  tip.innerHTML = `<strong>${escapeHtml(a.name)}</strong><br>${src.metric_label}: ${fmtValue(a.value, src.decimals, src.unit)}<br>${a.days} day${a.days === 1 ? "" : "s"}${a.preliminary ? " · preliminary" : ""}${cells}<br><span class="tip-hint">Click to select</span>`;
  tip.style.left = `${point.x + 14}px`;
  tip.style.top = `${point.y + 14}px`;
  tip.hidden = false;
}

// ---------------------------------------------------------------- data flow
async function refreshSummary(t) {
  const area = ui.state || ui.region || "india";
  try {
    const sm = await cached(`api/areas/${area}/summary?metric=${ui.metric}`);
    if (t === token) renderSummary(sm);
  } catch (e) {
    if (t === token) $("#summary").innerHTML = `<div class="summary-error">Could not load the summary (${escapeHtml(e.message)}).</div>`;
  }
}

/** Load everything the current selection needs, then draw it. */
async function update({ animate = true } = {}) {
  const t = ++token;
  updateUrl();
  $("#region-select").value = ui.region || "";
  renderStateSelect();
  try {
    const [values, stateGeo, stateValues] = await Promise.all([
      cached(`api/values?metric=${ui.metric}`),
      ui.region ? cached(`api/geo?level=state&region=${ui.region}`) : null,
      ui.region ? cached(`api/values?metric=${ui.metric}&level=state&region=${ui.region}`) : null,
    ]);
    if (t !== token) return;
    current = values;
    currentStates = stateValues;
    if (mapApi && drawnStatesFor !== ui.region) {
      mapApi.setStates(stateGeo);
      drawnStatesFor = ui.region;
    }
    if (mapApi) mapApi.select(ui.region, ui.state, { animate });
    renderAll();
    $("#map-status").hidden = true;
  } catch (e) {
    if (t !== token) return;
    $("#map-status").textContent = `Could not load values (${e.message}).`;
    $("#map-status").hidden = false;
  }
  await refreshSummary(t);
}

function selectMetric(metric) {
  ui.metric = metric;
  return update({ animate: false });
}

function selectRegion(key, opts) {
  ui.region = REGION_KEYS.includes(key) ? key : null;
  ui.state = null;
  return update(opts);
}

function selectState(key, opts) {
  const meta = stateMeta[key];
  if (!meta) return selectRegion(ui.region, opts); // "All of <region>"
  ui.state = key;
  ui.region = meta.region;
  return update(opts);
}

async function main() {
  document.querySelector(`input[name=metric][value=${ui.metric}]`).checked = true;
  for (const input of document.querySelectorAll("input[name=metric]")) {
    input.addEventListener("change", () => input.checked && selectMetric(input.value));
  }
  $("#region-select").addEventListener("change", (e) => selectRegion(e.target.value || null));
  $("#state-select").addEventListener("change", (e) => selectState(e.target.value || null));
  try {
    const [geo, areas] = await Promise.all([getJSON("api/geo?level=region"), cached("api/areas")]);
    areaList = areas;
    stateMeta = Object.fromEntries(areas.filter((a) => a.level === "state").map((a) => [a.area_key, a]));
    if (ui.state && stateMeta[ui.state]) ui.region = stateMeta[ui.state].region;
    else ui.state = null;
    mapApi = await createMap($("#map"), geo, {
      onHover: showTooltip,
      onLeave: () => { $("#tooltip").hidden = true; },
      onSelect: (kind, key) => (kind === "state" ? selectState(key) : selectRegion(key)),
    });
  } catch (e) {
    $("#map-status").textContent = `Could not load the map (${e.message}).`;
    $("#period").textContent = "";
    return;
  }
  await update({ animate: false });
  window.__map = mapApi.map; // used by the browser smoke test (project lon/lat to pixels)
  window.__mapReady = true;
}

main();
