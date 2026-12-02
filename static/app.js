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
  if (!rec || rec.id === undefined || rec.id === null) return;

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
pollStatus();
setInterval(pollStatus, STATUS_POLL_MS);
renderKpis();
