/* ESP32-S3 MQTT dashboard frontend
 * - /events 로부터 SSE 수신
 * - /api/status 로 브로커 상태 주기 조회
 */
"use strict";

const MAX_ROWS = 300;
const MAX_CARDS = 60;
const STATUS_POLL_MS = 4000;

const els = {
  livePill: document.getElementById("live-pill"),
  liveText: document.getElementById("live-text"),
  subtitle: document.getElementById("subtitle"),
  total: document.getElementById("kpi-total"),
  topics: document.getElementById("kpi-topics"),
  topicsSub: document.getElementById("kpi-topics-sub"),
  broker: document.getElementById("kpi-broker"),
  brokerText: document.getElementById("kpi-broker-text"),
  brokerSub: document.getElementById("kpi-broker-sub"),
  last: document.getElementById("kpi-last"),
  lastSub: document.getElementById("kpi-last-sub"),
  grid: document.getElementById("topic-grid"),
  topicEmpty: document.getElementById("topic-empty"),
  body: document.getElementById("events-body"),
  foot: document.getElementById("foot-info"),
  pauseBtn: document.getElementById("pause-btn"),
  clearBtn: document.getElementById("clear-btn"),
  themeBtn: document.getElementById("theme-btn"),
};

const state = {
  latest: new Map(), // topic -> record
  recent: [],        // 최신순
  seen: new Set(),   // record id (재접속 스냅샷 중복 방지)
  lastEpoch: null,
  total: 0,
  brokerConnected: null,
  topics: [],
  topicKey: "",
  paused: false,
  dirty: false,
};

/* ------------------------------- 포매팅 helpers ------------------------------ */

function fmtTime(epoch) {
  if (!epoch) return "—";
  return new Date(epoch * 1000).toLocaleTimeString("ko-KR", { hour12: false });
}

function formatValue(v) {
  if (v === null) return "null";
  if (typeof v === "number") {
    if (!Number.isFinite(v)) return String(v);
    return v.toLocaleString("ko-KR", { maximumFractionDigits: 3 });
  }
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "string") return v;
  return JSON.stringify(v);
}

function summarize(rec) {
  if (rec.json !== null && rec.json !== undefined) {
    try {
      return typeof rec.json === "string" ? rec.json : JSON.stringify(rec.json);
    } catch {
      return rec.payload;
    }
  }
  return rec.payload;
}

/* --------------------------------- 상태 표시 -------------------------------- */

function setLive(ok) {
  els.livePill.dataset.state = ok ? "good" : "bad";
  els.liveText.textContent = ok ? "실시간 연결됨" : "연결 끊김 (재시도 중)";
}

function setBroker(ok, unknown = false) {
  els.broker.dataset.state = unknown ? "pending" : ok ? "good" : "bad";
  els.brokerText.textContent = unknown ? "확인 중…" : ok ? "연결됨" : "연결 끊김";
}

function renderKpis() {
  els.total.textContent = Number(state.total || 0).toLocaleString("ko-KR");
  els.topics.textContent = state.latest.size.toLocaleString("ko-KR");

  els.last.textContent = state.lastEpoch ? fmtTime(state.lastEpoch) : "—";
  els.lastSub.textContent = "";

  if (state.brokerConnected === null) setBroker(false, true);
  else setBroker(state.brokerConnected);
}

/* ---------------------------------- 카드 ---------------------------------- */

function buildCard(rec) {
  const card = document.createElement("article");
  card.className = "topic-card";

  const head = document.createElement("header");
  const name = document.createElement("h3");
  name.className = "topic-name";
  name.textContent = rec.topic;
  head.append(name);
  card.appendChild(head);

  const body = document.createElement("div");
  const parsed = rec.json;
  const isObject =
    parsed !== null &&
    typeof parsed === "object" &&
    !Array.isArray(parsed);

  if (isObject) {
    const dl = document.createElement("dl");
    dl.className = "fields";
    for (const [key, value] of Object.entries(parsed)) {
      const dt = document.createElement("dt");
      dt.textContent = key;
      const dd = document.createElement("dd");
      dd.textContent = formatValue(value);
      if (typeof value === "number") dd.classList.add("num");
      dl.append(dt, dd);
    }
    body.appendChild(dl);
  } else {
    const pre = document.createElement("pre");
    pre.className = "raw";
    if (parsed !== null && parsed !== undefined) {
      pre.textContent =
        typeof parsed === "string" ? parsed : JSON.stringify(parsed, null, 2);
    } else {
      pre.textContent = rec.payload;
    }
    body.appendChild(pre);
  }
  card.appendChild(body);

  const foot = document.createElement("footer");
  if (isObject) {
    const details = document.createElement("details");
    const summary = document.createElement("summary");
    summary.textContent = "원본 페이로드";
    const pre = document.createElement("pre");
    pre.className = "raw";
    pre.textContent = rec.payload;
    details.append(summary, pre);
    foot.appendChild(details);
  } else {
    foot.appendChild(document.createElement("span"));
  }
  const ts = document.createElement("span");
  ts.className = "topic-ts";
  ts.textContent = fmtTime(rec.ts_epoch);
  foot.appendChild(ts);
  card.appendChild(foot);

  return card;
}

/* ------------------------- 디바이스별 지표 그룹화 -------------------------
 * ESP32가 <device>/temperature, <device>/humidity 처럼 숫자 단일값을
 * 토픽별로 보내는 경우, 같은 디바이스의 지표를 한 카드로 묶어 표시한다.
 */

const METRIC_INFO = {
  temperature: { label: "온도", unit: "°C", order: 0 },
  temp: { label: "온도", unit: "°C", order: 0 },
  humidity: { label: "습도", unit: "%", order: 1 },
  hum: { label: "습도", unit: "%", order: 1 },
  pressure: { label: "기압", unit: "hPa", order: 2 },
  rssi: { label: "신호 세기", unit: "dBm", order: 3 },
  co2: { label: "CO₂", unit: "ppm", order: 4 },
  battery: { label: "배터리", unit: "%", order: 5 },
  voltage: { label: "전압", unit: "V", order: 6 },
};

function fmtMetric(value) {
  return value.toLocaleString("ko-KR", { maximumFractionDigits: 2 });
}

function parseMetric(rec) {
  const topic = rec.topic || "";
  const idx = topic.lastIndexOf("/");
  if (idx <= 0 || idx === topic.length - 1) return null;

  let value = null;
  if (typeof rec.json === "number" && Number.isFinite(rec.json)) {
    value = rec.json;
  } else {
    const text = String(rec.payload ?? "").trim();
    if (text !== "") {
      const n = Number(text);
      if (Number.isFinite(n)) value = n;
    }
  }
  if (value === null) return null;

  return {
    device: topic.slice(0, idx),
    metric: topic.slice(idx + 1),
    value,
  };
}

function groupLatest() {
  const devices = new Map();
  const generics = [];

  for (const [, rec] of state.latest.entries()) {
    const parsed = parseMetric(rec);
    if (!parsed) {
      generics.push(rec);
      continue;
    }
    let metrics = devices.get(parsed.device);
    if (!metrics) {
      metrics = new Map();
      devices.set(parsed.device, metrics);
    }
    metrics.set(parsed.metric, { rec, value: parsed.value });
  }
  return { devices, generics };
}

function buildDeviceCard(device, metrics) {
  const card = document.createElement("article");
  card.className = "topic-card device-card";

  const head = document.createElement("header");
  const name = document.createElement("h3");
  name.className = "device-name";
  name.textContent = device;
  head.append(name);
  card.appendChild(head);

  const grid = document.createElement("div");
  grid.className = "metric-grid";
  const items = [...metrics.entries()].sort((a, b) => {
    const oa = (METRIC_INFO[a[0]] || { order: 99 }).order;
    const ob = (METRIC_INFO[b[0]] || { order: 99 }).order;
    return oa - ob || a[0].localeCompare(b[0]);
  });

  for (const [metric, item] of items) {
    const info = METRIC_INFO[metric] || { label: metric, unit: "" };

    const tile = document.createElement("div");
    tile.className = "metric";

    const label = document.createElement("span");
    label.className = "metric-label";
    label.textContent = info.label;

    const valueEl = document.createElement("span");
    valueEl.className = "metric-value";
    const num = document.createElement("span");
    num.className = "num";
    num.textContent = fmtMetric(item.value);
    valueEl.appendChild(num);
    if (info.unit) {
      const unit = document.createElement("span");
      unit.className = "unit";
      unit.textContent = info.unit;
      valueEl.appendChild(unit);
    }

    const topicEl = document.createElement("span");
    topicEl.className = "metric-topic";
    topicEl.textContent = item.rec.topic;

    tile.append(label, valueEl, topicEl);
    grid.appendChild(tile);
  }
  card.appendChild(grid);

  const foot = document.createElement("footer");
  const summary = document.createElement("span");
  summary.textContent = `토픽 ${metrics.size}개`;
  foot.appendChild(summary);
  card.appendChild(foot);

  return card;
}

function renderCards() {
  const { devices, generics } = groupLatest();
  const total = devices.size + generics.length;

  if (total === 0) {
    els.grid.replaceChildren(els.topicEmpty);
    els.topicEmpty.hidden = false;
    return;
  }

  const frag = document.createDocumentFragment();
  let shown = 0;

  for (const device of [...devices.keys()].sort().slice(0, MAX_CARDS)) {
    frag.appendChild(buildDeviceCard(device, devices.get(device)));
    shown += 1;
  }

  const genericSorted = generics.sort((a, b) => a.topic.localeCompare(b.topic));
  for (const rec of genericSorted.slice(0, MAX_CARDS - shown)) {
    frag.appendChild(buildCard(rec));
    shown += 1;
  }

  els.grid.replaceChildren(frag);

  if (total > shown) {
    const more = document.createElement("p");
    more.className = "empty";
    more.textContent = `외 ${total - shown}개 항목 · 전체는 아래 기록 표에서 확인하세요`;
    els.grid.appendChild(more);
  }
}

/* ---------------------------------- 표 ---------------------------------- */

function buildRow(rec) {
  const tr = document.createElement("tr");

  const tdTime = document.createElement("td");
  tdTime.className = "time";
  tdTime.textContent = fmtTime(rec.ts_epoch);

  const tdTopic = document.createElement("td");
  tdTopic.className = "topic";
  tdTopic.textContent = rec.topic;

  const tdPayload = document.createElement("td");
  tdPayload.className = "payload";
  const full = summarize(rec);
  tdPayload.textContent = full.length > 180 ? `${full.slice(0, 177)}…` : full;
  tdPayload.title = full;

  tr.append(tdTime, tdTopic, tdPayload);
  return tr;
}

function addEventRow(rec) {
  const empty = els.body.querySelector(".empty-row");
  if (empty) empty.remove();

  els.body.prepend(buildRow(rec));
  while (els.body.children.length > MAX_ROWS) {
    els.body.lastElementChild.remove();
  }
}

function rebuildTable() {
  const frag = document.createDocumentFragment();
  if (state.recent.length === 0) {
    const tr = document.createElement("tr");
    tr.className = "empty-row";
    const td = document.createElement("td");
    td.colSpan = 3;
    td.textContent = "수신 대기 중…";
    tr.appendChild(td);
    frag.appendChild(tr);
  } else {
    for (const rec of state.recent.slice(0, MAX_ROWS)) {
      frag.appendChild(buildRow(rec));
    }
  }
  els.body.replaceChildren(frag);
}

/* -------------------------------- 렌더 스케줄 ------------------------------- */

let renderQueued = false;

function scheduleRender() {
  if (renderQueued || state.paused) return;
  renderQueued = true;
  requestAnimationFrame(() => {
    renderQueued = false;
    if (state.paused) return;
    renderCards();
    renderKpis();
  });
}

function renderAll() {
  renderCards();
  renderKpis();
  rebuildTable();
}

/* -------------------------------- SSE 수신 -------------------------------- */

function applyRecord(rec) {
  if (!rec) return;

  // retained 상태값(예: 릴레이): 최신값 카드만 갱신하고 기록 표에는 넣지 않는다.
  if (rec.state_only) {
    const current = state.latest.get(rec.topic);
    if (!current || rec.ts_epoch >= current.ts_epoch) {
      state.latest.set(rec.topic, rec);
    }
    if (!state.paused) scheduleRender();
    return;
  }

  if (rec.id === undefined || rec.id === null) return;

  const isNew = !state.seen.has(rec.id);
  state.seen.add(rec.id);
  state.latest.set(rec.topic, rec);

  if (!state.lastEpoch || rec.ts_epoch > state.lastEpoch) {
    state.lastEpoch = rec.ts_epoch;
  }

  if (!isNew) return;

  state.recent.unshift(rec);
  if (state.recent.length > MAX_ROWS) {
    const dropped = state.recent.pop();
    if (dropped) state.seen.delete(dropped.id);
  }

  if (state.paused) {
    state.dirty = true;
    return;
  }
  addEventRow(rec);
  scheduleRender();
}

/* ------------------------- 저장된 기록 불러오기 ------------------------- */

async function loadHistory() {
  try {
    const res = await fetch(`/api/history?limit=${MAX_ROWS}`, { cache: "no-store" });
    if (!res.ok) return;
    const data = await res.json();
    seedHistory(data.messages || []);
  } catch {
    // 백엔드가 잠시 응답하지 않아도 SSE가 재연결을 시도한다.
  }
}

function seedHistory(records) {
  if (!records.length) return;

  for (const rec of records) {
    if (!rec || rec.id === undefined || rec.id === null) continue;
    state.seen.add(rec.id);
    const current = state.latest.get(rec.topic);
    if (!current || rec.ts_epoch >= current.ts_epoch) {
      state.latest.set(rec.topic, rec);
    }
    if (!state.lastEpoch || rec.ts_epoch > state.lastEpoch) {
      state.lastEpoch = rec.ts_epoch;
    }
  }

  // 라이브/스냅샷과 DB 기록을 id 기준으로 합치고 최신순 정렬
  const byId = new Map();
  for (const rec of state.recent) byId.set(rec.id, rec);
  for (const rec of records) byId.set(rec.id, rec);
  state.recent = [...byId.values()]
    .sort((a, b) => b.ts_epoch - a.ts_epoch || b.id - a.id)
    .slice(0, MAX_ROWS);
  state.seen = new Set(state.recent.map((rec) => rec.id));

  if (!state.paused) {
    rebuildTable();
    renderCards();
    renderKpis();
  }
}

/* -------------------------------- 추이 차트 -------------------------------
 * /api/series가 시간 버킷으로 집계한 avg/min/max를 받아 SVG 라인 + 밴드로 그린다.
 * 온도/습도는 단위가 달라 한 축에 겹치지 않고, 공유 시간축을 쓰는 별도 차트로 표시.
 */

const SVG_NS = "http://www.w3.org/2000/svg";
const CHART_W = 760;
const CHART_H = 280;
const CHART_M = { top: 14, right: 16, bottom: 28, left: 46 };
const CHART_POINTS = 120;
const CHART_REFRESH_MS = 15000;
const CHART_RANGES = [
  { seconds: 3600, label: "1시간" },
  { seconds: 21600, label: "6시간" },
  { seconds: 86400, label: "24시간" },
];
const CHART_METRICS = [
  { key: "temperature", title: "온도", unit: "°C" },
  { key: "humidity", title: "습도", unit: "%" },
];

const chartState = {
  rangeSeconds: CHART_RANGES[0].seconds,
  series: { temperature: [], humidity: [] },
  latest: { temperature: null, humidity: null },
  loading: false,
};

function svgEl(tag, attrs = {}) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) {
    el.setAttribute(key, String(value));
  }
  return el;
}

function fmtClock(epoch) {
  return new Date(epoch * 1000).toLocaleTimeString("ko-KR", {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
  });
}

function fmtAxis(value) {
  if (Math.abs(value) >= 100) return value.toFixed(0);
  return value.toFixed(1).replace(/\.0$/, "");
}

function metricTopics(metric) {
  const topics = state.topics.length ? state.topics : [...state.latest.keys()];
  return topics.filter((topic) => topic.endsWith(`/${metric}`));
}

async function refreshCharts() {
  if (chartState.loading) return;
  chartState.loading = true;

  try {
    const until = Date.now() / 1000;
    const since = until - chartState.rangeSeconds;

    await Promise.all(
      CHART_METRICS.map(async (metric) => {
        const topics = metricTopics(metric.key);
        const results = await Promise.all(
          topics.map(async (topic) => {
            try {
              const params = new URLSearchParams({
                topic,
                since: String(since),
                until: String(until),
                points: String(CHART_POINTS),
              });
              const res = await fetch(`/api/series?${params}`, {
                cache: "no-store",
              });
              if (!res.ok) return null;
              const data = await res.json();
              return {
                topic,
                device: topic.slice(0, topic.length - metric.key.length - 1),
                points: Array.isArray(data.points) ? data.points : [],
              };
            } catch {
              return null;
            }
          })
        );

        const series = results.filter(Boolean);
        chartState.series[metric.key] = series;

        let newest = null;
        for (const s of series) {
          const last = s.points[s.points.length - 1];
          if (last && Number.isFinite(last.avg)) {
            if (!newest || last.t > newest.t) newest = last;
          }
        }
        chartState.latest[metric.key] = newest ? newest.avg : null;

        renderChart(metric, series, since, until);
      })
    );
  } finally {
    chartState.loading = false;
  }
}

function renderChart(metric, series, since, until) {
  const box = document.querySelector(`[data-chart="${metric.key}"]`);
  if (!box) return;

  const latestEl = document.getElementById(`chart-latest-${metric.key}`);
  const latestValue = chartState.latest[metric.key];
  if (latestEl) {
    latestEl.textContent =
      latestValue === null || latestValue === undefined
        ? "—"
        : `${fmtMetric(latestValue)} ${metric.unit}`;
  }

  box.replaceChildren();

  const hasData = series.some((s) =>
    s.points.some((p) => Number.isFinite(p.avg))
  );
  if (!hasData) {
    const empty = document.createElement("p");
    empty.className = "chart-empty";
    empty.textContent = "선택한 범위에 저장된 데이터가 없습니다.";
    box.appendChild(empty);
    return;
  }

  if (series.length > 1) {
    const legend = document.createElement("div");
    legend.className = "chart-legend";
    series.forEach((s, index) => {
      const item = document.createElement("span");
      item.className = "legend-item";
      const swatch = document.createElement("span");
      swatch.className = "legend-swatch";
      swatch.style.background = `var(--series-${index + 1})`;
      const name = document.createElement("span");
      name.textContent = s.device || s.topic;
      item.append(swatch, name);
      legend.appendChild(item);
    });
    box.appendChild(legend);
  }

  let lo = Infinity;
  let hi = -Infinity;
  for (const s of series) {
    for (const p of s.points) {
      for (const v of [p.min, p.avg, p.max]) {
        if (Number.isFinite(v)) {
          lo = Math.min(lo, v);
          hi = Math.max(hi, v);
        }
      }
    }
  }
  if (!Number.isFinite(lo) || !Number.isFinite(hi)) {
    lo = 0;
    hi = 1;
  }
  if (hi - lo < 1e-6) {
    const pad = Math.max(1, Math.abs(hi) * 0.05);
    lo -= pad;
    hi += pad;
  } else {
    const pad = (hi - lo) * 0.12;
    lo -= pad;
    hi += pad;
  }

  const W = CHART_W;
  const H = CHART_H;
  const { top, right, bottom, left } = CHART_M;
  const plotW = W - left - right;
  const plotH = H - top - bottom;
  const span = Math.max(until - since, 1e-6);
  const x = (t) => left + ((t - since) / span) * plotW;
  const y = (v) => top + (1 - (v - lo) / (hi - lo)) * plotH;

  const svg = svgEl("svg", {
    viewBox: `0 0 ${W} ${H}`,
    class: "chart-svg",
    role: "img",
    "aria-label": `${metric.title} 추이 차트`,
  });

  const yTicks = 4;
  for (let i = 0; i <= yTicks; i += 1) {
    const value = lo + ((hi - lo) * i) / yTicks;
    const yy = y(value);
    svg.appendChild(
      svgEl("line", {
        x1: left,
        x2: W - right,
        y1: yy,
        y2: yy,
        class: "chart-grid",
      })
    );
    const label = svgEl("text", {
      x: left - 8,
      y: yy + 3,
      class: "chart-axis",
      "text-anchor": "end",
    });
    label.textContent = fmtAxis(value);
    svg.appendChild(label);
  }

  const xTicks = 4;
  for (let i = 0; i <= xTicks; i += 1) {
    const t = since + (span * i) / xTicks;
    const label = svgEl("text", {
      x: x(t),
      y: H - 8,
      class: "chart-axis",
      "text-anchor": i === 0 ? "start" : i === xTicks ? "end" : "middle",
    });
    label.textContent = fmtClock(t);
    svg.appendChild(label);
  }

  series.forEach((s, index) => {
    const color = `var(--series-${index + 1})`;
    const valid = s.points.filter(
      (p) =>
        Number.isFinite(p.avg) &&
        Number.isFinite(p.min) &&
        Number.isFinite(p.max)
    );
    if (valid.length === 0) return;

    // min/max 밴드
    let band = `M${x(valid[0].t).toFixed(2)},${y(valid[0].max).toFixed(2)}`;
    for (const p of valid) {
      band += `L${x(p.t).toFixed(2)},${y(p.max).toFixed(2)}`;
    }
    for (let i = valid.length - 1; i >= 0; i -= 1) {
      band += `L${x(valid[i].t).toFixed(2)},${y(valid[i].min).toFixed(2)}`;
    }
    band += "Z";
    const bandEl = svgEl("path", { d: band, class: "chart-band" });
    bandEl.style.fill = color;
    svg.appendChild(bandEl);

    // 평균 라인
    let line = `M${x(valid[0].t).toFixed(2)},${y(valid[0].avg).toFixed(2)}`;
    for (let i = 1; i < valid.length; i += 1) {
      line += `L${x(valid[i].t).toFixed(2)},${y(valid[i].avg).toFixed(2)}`;
    }
    const lineEl = svgEl("path", { d: line, class: "chart-line" });
    lineEl.style.stroke = color;
    svg.appendChild(lineEl);

    const last = valid[valid.length - 1];
    const dot = svgEl("circle", {
      cx: x(last.t),
      cy: y(last.avg),
      r: 3,
      class: "chart-dot",
    });
    dot.style.fill = color;
    svg.appendChild(dot);
  });

  const cross = svgEl("line", {
    y1: top,
    y2: top + plotH,
    class: "chart-cross",
    visibility: "hidden",
  });
  svg.appendChild(cross);

  const overlay = svgEl("rect", {
    x: left,
    y: top,
    width: plotW,
    height: plotH,
    class: "chart-overlay",
    fill: "transparent",
  });
  svg.appendChild(overlay);

  const tip = document.createElement("div");
  tip.className = "chart-tip";
  tip.hidden = true;

  const pickNearest = (points, t) => {
    let best = null;
    let bestDiff = Infinity;
    for (const p of points) {
      if (!Number.isFinite(p.avg)) continue;
      const diff = Math.abs(p.t - t);
      if (diff < bestDiff) {
        bestDiff = diff;
        best = p;
      }
    }
    return best;
  };

  overlay.addEventListener("pointermove", (event) => {
    const rect = svg.getBoundingClientRect();
    if (!rect.width) return;
    const px = ((event.clientX - rect.left) / rect.width) * W;
    if (px < left || px > left + plotW) return;

    const t = since + ((px - left) / plotW) * span;
    cross.setAttribute("visibility", "visible");
    cross.setAttribute("x1", String(px));
    cross.setAttribute("x2", String(px));

    tip.replaceChildren();
    const time = document.createElement("div");
    time.className = "tip-time";
    time.textContent = fmtTime(t);
    tip.appendChild(time);

    let rows = 0;
    series.forEach((s, index) => {
      const p = pickNearest(s.points, t);
      if (!p) return;
      const row = document.createElement("div");
      row.className = "tip-row";
      const swatch = document.createElement("span");
      swatch.className = "tip-swatch";
      swatch.style.background = `var(--series-${index + 1})`;
      const text = document.createElement("span");
      text.textContent = `${s.device || s.topic} ${fmtMetric(p.avg)} ${metric.unit}`;
      row.append(swatch, text);
      tip.appendChild(row);
      rows += 1;
    });

    if (rows === 0) {
      tip.hidden = true;
      return;
    }

    tip.hidden = false;
    tip.style.left = `${Math.min(88, Math.max(2, (px / W) * 100))}%`;
  });

  overlay.addEventListener("pointerleave", () => {
    cross.setAttribute("visibility", "hidden");
    tip.hidden = true;
  });

  box.appendChild(svg);
  box.appendChild(tip);
}

document.querySelectorAll(".chip[data-range]").forEach((chip) => {
  chip.addEventListener("click", () => {
    chartState.rangeSeconds = Number(chip.dataset.range);
    document.querySelectorAll(".chip[data-range]").forEach((other) => {
      other.setAttribute("aria-pressed", String(other === chip));
    });
    const range = CHART_RANGES.find(
      (item) => item.seconds === chartState.rangeSeconds
    );
    const label = document.getElementById("range-label");
    if (label && range) label.textContent = range.label;
    refreshCharts();
  });
});

async function loadLatest() {
  try {
    const res = await fetch("/api/messages", { cache: "no-store" });
    if (!res.ok) return;
    const data = await res.json();
    const latest = data.latest || {};
    let changed = false;
    for (const rec of Object.values(latest)) {
      if (!rec || !rec.topic) continue;
      const current = state.latest.get(rec.topic);
      if (!current || rec.ts_epoch >= current.ts_epoch) {
        state.latest.set(rec.topic, rec);
        changed = true;
      }
    }
    if (changed && !state.paused) {
      renderCards();
      renderKpis();
    }
  } catch {
    // 백엔드가 잠시 응답하지 않아도 SSE가 재연결을 시도한다.
  }
}

function connectEvents() {
  const es = new EventSource("/events");

  es.onopen = () => setLive(true);
  es.onerror = () => setLive(false);
  es.onmessage = (event) => {
    let rec;
    try {
      rec = JSON.parse(event.data);
    } catch {
      return;
    }
    applyRecord(rec);
  };
}

/* ------------------------------ 브로커 상태 조회 ----------------------------- */

async function pollStatus() {
  try {
    const res = await fetch("/api/status", { cache: "no-store" });
    if (!res.ok) throw new Error(String(res.status));
    const s = await res.json();

    state.total = s.messages_total ?? state.total;
    state.brokerConnected = Boolean(s.connected);

    els.subtitle.textContent = `브로커 ${s.broker} · 구독 ${s.topic}`;
    els.foot.textContent = `client: ${s.client_id} · broker: ${s.broker} · topic: ${s.topic} · SSE 구독자 ${s.subscribers}명`;

    if (s.connected) {
      els.brokerSub.textContent = "정상 구독 중";
    } else if (s.last_error) {
      els.brokerSub.textContent = s.last_error;
    } else {
      els.brokerSub.textContent = "mosquitto 서비스 확인 필요";
    }

    const topics = s.topics || [];
    const topicKey = topics.join("|");
    if (topicKey !== state.topicKey) {
      state.topicKey = topicKey;
      state.topics = topics;
      refreshCharts();
    }
    els.topicsSub.textContent =
      topics.length === 0
        ? "아직 없음"
        : topics.length <= 3
          ? topics.join(", ")
          : `${topics.slice(0, 2).join(", ")} 외 ${topics.length - 2}개`;
  } catch {
    state.brokerConnected = null;
    els.brokerSub.textContent = "백엔드에 연결할 수 없음";
  }
  renderKpis();
}

/* --------------------------------- 컨트롤 --------------------------------- */

els.pauseBtn.addEventListener("click", () => {
  state.paused = !state.paused;
  els.pauseBtn.setAttribute("aria-pressed", String(state.paused));
  els.pauseBtn.textContent = state.paused ? "재개" : "일시정지";
  if (!state.paused) {
    renderAll();
    state.dirty = false;
  }
});

els.clearBtn.addEventListener("click", () => {
  state.recent = [];
  state.seen.clear();
  rebuildTable();
});

/* ---------------------------------- 테마 ---------------------------------- */

function applyTheme(mode) {
  if (mode === "light" || mode === "dark") {
    document.documentElement.dataset.theme = mode;
  } else {
    delete document.documentElement.dataset.theme;
  }
  els.themeBtn.textContent = mode === "dark" ? "☀" : mode === "light" ? "☾" : "◐";
}

let theme = localStorage.getItem("mqtt-dashboard-theme") || "auto";
applyTheme(theme);

els.themeBtn.addEventListener("click", () => {
  theme =
    theme === "auto" ? "light" : theme === "light" ? "dark" : "auto";
  localStorage.setItem("mqtt-dashboard-theme", theme);
  applyTheme(theme);
});

/* ------------------------------ 상대시간 갱신 ------------------------------- */

/* ---------------------------------- 시작 ---------------------------------- */

connectEvents();
loadHistory();
loadLatest();
pollStatus();
setInterval(pollStatus, STATUS_POLL_MS);
setInterval(() => {
  if (!document.hidden) refreshCharts();
}, CHART_REFRESH_MS);
renderKpis();
refreshCharts();
