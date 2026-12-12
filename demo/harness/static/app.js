'use strict';

// MeshHub demo console.
//
// Every visualized fact comes from a real source:
//   - flight animations and the timeline are triggered by actual records from
//     MeshHub's observability window (GET /v1/observability/events, proxied);
//   - node states come from MeshHub's registry (GET /v1/services…);
//   - the TraceID screen uses MeshHub's own process reconstruction
//     (GET /v1/observability/process/{id}) and raw trace records;
//   - service stop/start act on real processes through the harness;
//   - the Client → Shop flight reflects the real HTTP request the harness
//     issues for the scenario (that leg is outside MeshHub's visibility and
//     is labeled as such).
// Animation speeds are a rendering choice only; every displayed duration,
// status, and timestamp is measured/recorded data.

// --- topology -----------------------------------------------------------------

const NODES = {
  'client':      { x: 95,  y: 105, label: 'Client',      subKey: 'node.client.sub' },
  'shop':        { x: 300, y: 310, label: 'Shop',        subKey: 'node.shop.sub' },
  'hub':         { x: 505, y: 310, label: 'MeshHub',     subKey: 'node.hub.sub' },
  'catalog':     { x: 810, y: 115, label: 'Catalog',     subKey: 'node.catalog.sub' },
  'loyalty':     { x: 850, y: 310, label: 'Loyalty',     subKey: 'node.loyalty.sub' },
  'partner-api': { x: 810, y: 505, label: 'Partner API', subKey: 'node.partner.sub' },
  'payments':    { x: 505, y: 555, label: 'Payments',    subKey: 'node.payments.sub' },
};

const MESH_TARGETS = ['catalog', 'loyalty', 'partner-api', 'payments'];
// Real mesh routes drawn on the map: source → MeshHub → destination. The
// catalog → partner-api route is the chain hop: Catalog itself calls the
// external partner through MeshHub (same TraceID propagated), so a flight can
// start at Catalog, not only at Shop.
const MESH_ROUTES = [
  ['shop', 'catalog'],
  ['shop', 'loyalty'],
  ['shop', 'payments'],
  ['catalog', 'partner-api'],
];
const VB_W = 1000;
const VB_H = 620;
const SVG_NS = 'http://www.w3.org/2000/svg';

// --- state ----------------------------------------------------------------------

let exchangeRecords = [];          // real http.request records with trace_id
const seenKeys = new Set();        // dedupe across polls
let registry = {};                 // service_id -> detail from MeshHub registry
let harnessState = {};             // service id -> process state from harness
let hubConfig = { hub_url: '' };
let hubReady = false;
let flights = [];
let flightCounter = 0;
let clientFlight = null;
let selectedTrace = null;
let scenarioRunning = false;
let lastScenario = null;              // last rendered scenario result (for locale re-render)

// --- helpers ----------------------------------------------------------------------

function el(name, attrs) {
  const e = document.createElementNS(SVG_NS, name);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  return e;
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function fmtTime(ms) {
  const d = new Date(ms);
  const p = (n, w) => String(n).padStart(w || 2, '0');
  return p(d.getHours()) + ':' + p(d.getMinutes()) + ':' + p(d.getSeconds()) + '.' + p(d.getMilliseconds(), 3);
}

// fmtDur renders a microsecond measurement: MeshHub's own records keep whole
// milliseconds (sub-millisecond local exchanges land as 0), so the precise
// durations shown in the scenario card come from Shop's caller-side
// measurement of the full round trip through MeshHub.
function fmtDur(us) {
  if (us == null) return '—';
  const n = Number(us);
  if (!isFinite(n) || n < 0) return '—';
  if (n >= 1000) return (Math.round(n / 100) / 10).toFixed(1) + ' ms';
  return n + ' µs';
}

function statusBadge(status) {
  if (!status) {
    // MeshHub semantics: the clean request path writes the response directly
    // and records no status (0 = omitted); errors carry the real HTTP code.
    return '<span class="badge badge-ok" title="' + escapeHtml(t('status.tooltip')) + '">ok</span>';
  }
  const cls = status >= 200 && status < 400 ? 'badge-ok' : 'badge-fail';
  return '<span class="badge ' + cls + '">' + status + '</span>';
}

function portOf(address) {
  if (!address) return '';
  const m = String(address).match(/:(\d+)(\/|$)/);
  return m ? m[1] : '';
}

async function fetchJson(path, opts) {
  const r = await fetch(path, opts);
  if (!r.ok) throw new Error(path + ' → HTTP ' + r.status);
  return r.json();
}

function polylineLength(pts) {
  let L = 0;
  for (let i = 1; i < pts.length; i++) {
    L += Math.hypot(pts[i][0] - pts[i - 1][0], pts[i][1] - pts[i - 1][1]);
  }
  return L;
}

function pointAlong(pts, d) {
  let acc = 0;
  for (let i = 1; i < pts.length; i++) {
    const seg = Math.hypot(pts[i][0] - pts[i - 1][0], pts[i][1] - pts[i - 1][1]);
    if (acc + seg >= d || i === pts.length - 1) {
      const t = seg === 0 ? 0 : (d - acc) / seg;
      return [
        pts[i - 1][0] + (pts[i][0] - pts[i - 1][0]) * t,
        pts[i - 1][1] + (pts[i][1] - pts[i - 1][1]) * t,
      ];
    }
    acc += seg;
  }
  return pts[pts.length - 1];
}

// --- map: edges -------------------------------------------------------------------

const svg = document.getElementById('map-svg');
const edgeEls = {};

function addEdge(id, pts, cls) {
  const p = el('polyline', {
    id: 'edge-' + id,
    points: pts.map(p => p.join(',')).join(' '),
    class: 'edge ' + cls,
  });
  svg.appendChild(p);
  edgeEls[id] = p;
}

function buildEdges() {
  // Client → Shop: direct HTTP, not through MeshHub.
  addEdge('client-shop',
    [[NODES.client.x, NODES.client.y], [NODES.shop.x, NODES.shop.y]],
    'edge-direct');
  // source → MeshHub → destination: the real mesh path (the record covers the
  // whole exchange; the hub leg is the synchronous push + inline answer).
  for (const [from, to] of MESH_ROUTES) {
    addEdge(from + '-' + to,
      [[NODES[from].x, NODES[from].y], [NODES.hub.x, NODES.hub.y], [NODES[to].x, NODES[to].y]],
      'edge-mesh');
  }
}

// --- map: nodes ---------------------------------------------------------------------

function buildNodes() {
  const wrap = document.getElementById('map-nodes');
  for (const id in NODES) {
    const n = NODES[id];
    const div = document.createElement('div');
    div.className = 'node' + (id === 'hub' ? ' node-hub' : '') + (id === 'client' ? ' node-client' : '');
    div.id = 'node-' + id;
    div.style.left = (n.x / VB_W * 100) + '%';
    div.style.top = (n.y / VB_H * 100) + '%';
    div.innerHTML =
      '<div class="node-label"></div>' +
      '<div class="node-sub"></div>' +
      '<div class="node-state"></div>' +
      '<div class="node-meta"></div>';
    div.querySelector('.node-label').textContent = n.label;
    div.querySelector('.node-sub').textContent = t(n.subKey);
    wrap.appendChild(div);
  }
}

// updateNodeLabels refreshes the localized sub-labels after a language switch
// (buildNodes runs once at load).
function updateNodeLabels() {
  for (const id in NODES) {
    const div = document.getElementById('node-' + id);
    if (div) div.querySelector('.node-sub').textContent = t(NODES[id].subKey);
  }
}

function setNodeState(id, stateLabel, stateCls, meta) {
  const div = document.getElementById('node-' + id);
  if (!div) return;
  const st = div.querySelector('.node-state');
  st.textContent = stateLabel || '';
  st.className = 'node-state chip ' + stateCls;
  div.querySelector('.node-meta').textContent = meta || '';
}

function updateNodes() {
  setNodeState('hub', hubReady ? t('hub.ready') : t('hub.unavailable'), hubReady ? 'st-ready' : 'st-offline', hubReady ? '' : t('hub.logs.hint'));
  setNodeState('client', '', 'st-unknown', t('node.client.meta'));
  for (const id of ['shop'].concat(MESH_TARGETS)) {
    const reg = registry[id];
    const hs = harnessState[id] || {};
    if (reg && reg.instances && reg.instances.length) {
      const inst = reg.instances[0];
      setNodeState(id, inst.state, 'st-' + inst.state,
        'gen ' + inst.generation + (inst.address ? ' · :' + portOf(inst.address) : ' · ' + t('services.no.push')));
    } else if (hs.state === 'stopped') {
      setNodeState(id, 'offline', 'st-offline', t('services.stopped'));
    } else {
      setNodeState(id, t('services.not.registered'), 'st-unknown', '');
    }
  }
}

function pulseNode(id, fail) {
  const div = document.getElementById('node-' + id);
  if (!div) return;
  div.classList.remove('pulse', 'pulse-fail');
  // restart the animation
  void div.offsetWidth;
  div.classList.add(fail ? 'pulse-fail' : 'pulse');
  setTimeout(() => div.classList.remove('pulse', 'pulse-fail'), 700);
}

function flashEdge(edgeId, cls) {
  const edge = edgeEls[edgeId];
  if (!edge) return;
  edge.classList.add(cls);
  setTimeout(() => edge.classList.remove(cls), 750);
}

// --- flights (real events → animation) -----------------------------------------------

function startFlight(rec) {
  const src = rec.source;
  const target = rec.destination;
  if (!NODES[src] || !NODES[target]) return;
  const pts = [
    [NODES[src].x, NODES[src].y],
    [NODES.hub.x, NODES.hub.y],
    [NODES[target].x, NODES[target].y],
  ];
  const f = {
    rec: rec,
    src: src,
    pts: pts,
    totalLen: polylineLength(pts),
    phase: 'out',
    t0: performance.now(),
    offset: (flightCounter++ % 3) * 12,
    dot: el('circle', { r: 7, class: 'flight-dot ' + (rec.status >= 400 ? 'dot-fail' : 'dot-flight') }),
    edgeId: src + '-' + target,
    done: false,
  };
  svg.appendChild(f.dot);
  const edge = edgeEls[f.edgeId];
  if (edge) edge.classList.add('edge-active');
  flights.push(f);
}

function finishFlight(f) {
  f.done = true;
  if (f.dot.parentNode) f.dot.parentNode.removeChild(f.dot);
  const edge = edgeEls[f.edgeId];
  if (edge) setTimeout(() => edge.classList.remove('edge-active'), 800);
}

function updateFlight(f, now) {
  const dur = 480; // visual travel time; displayed durations are the real ones
  const t = Math.min(1, (now - f.t0) / dur);

  if (f.phase === 'out') {
    const pos = pointAlong(f.pts, t * f.totalLen);
    f.dot.setAttribute('cx', pos[0]);
    f.dot.setAttribute('cy', pos[1] - f.offset);
    if (t >= 1) {
      if (f.rec.status >= 400) {
        // 404/503: MeshHub could not route — the request never left the hub.
        // 502/504: the push was made, but the instance did not answer.
        const atHub = f.rec.status === 404 || f.rec.status === 503;
        flashEdge(f.edgeId, 'edge-fail');
        pulseNode(atHub ? 'hub' : f.rec.destination, true);
        f.phase = 'fail';
        f.t0 = now;
      } else {
        pulseNode(f.rec.destination, false);
        f.phase = 'back';
        f.t0 = now;
      }
    }
  } else if (f.phase === 'back') {
    const rev = f.pts.slice().reverse();
    const pos = pointAlong(rev, t * f.totalLen);
    f.dot.setAttribute('cx', pos[0]);
    f.dot.setAttribute('cy', pos[1] - f.offset);
    if (t >= 1) {
      pulseNode(f.src, false);
      finishFlight(f);
    }
  } else if (f.phase === 'fail') {
    if (now - f.t0 > 650) finishFlight(f);
  }
}

function startClientFlight() {
  clientFlight = {
    phase: 'out',
    t0: performance.now(),
    dot: el('circle', { r: 7, class: 'flight-dot dot-flight' }),
    done: false,
  };
  svg.appendChild(clientFlight.dot);
  const edge = edgeEls['client-shop'];
  if (edge) edge.classList.add('edge-active');
}

function endClientFlight(ok) {
  if (!clientFlight || clientFlight.done) return;
  clientFlight.phase = 'back';
  clientFlight.t0 = performance.now();
  clientFlight.dot.setAttribute('class', 'flight-dot ' + (ok ? 'dot-flight' : 'dot-fail'));
}

function updateClientFlight(now) {
  if (!clientFlight || clientFlight.done) return;
  const pts = [[NODES.client.x, NODES.client.y], [NODES.shop.x, NODES.shop.y]];
  const total = polylineLength(pts);
  const dur = 400;
  const t = Math.min(1, (now - clientFlight.t0) / dur);
  let pos;
  if (clientFlight.phase === 'out') {
    pos = pointAlong(pts, t * total);
    if (t >= 1) {
      clientFlight.phase = 'back';
      clientFlight.t0 = now;
    }
  } else {
    pos = pointAlong(pts.slice().reverse(), t * total);
    if (t >= 1) {
      clientFlight.done = true;
      if (clientFlight.dot.parentNode) clientFlight.dot.parentNode.removeChild(clientFlight.dot);
      const edge = edgeEls['client-shop'];
      if (edge) setTimeout(() => edge.classList.remove('edge-active'), 600);
      return;
    }
  }
  clientFlight.dot.setAttribute('cx', pos[0]);
  clientFlight.dot.setAttribute('cy', pos[1]);
}

function tick(now) {
  for (const f of flights) {
    if (!f.done) updateFlight(f, now);
  }
  flights = flights.filter(f => !f.done);
  updateClientFlight(now);
  requestAnimationFrame(tick);
}

// --- polling real sources ---------------------------------------------------------------

function processEvents(records) {
  for (const rec of records) {
    if (rec.event !== 'http.request' || !rec.trace_id) continue;
    const key = rec.timestamp + '|' + rec.source + '|' + rec.destination + '|' + rec.trace_id + '|' + rec.status + '|' + rec.duration_ms;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    exchangeRecords.push(rec);
    // Animate any real exchange between two map nodes — including chain hops
    // whose source is a service (e.g. catalog → partner-api), not just Shop.
    if (NODES[rec.source] && NODES[rec.destination]) startFlight(rec);
  }
}

async function processRegistry(serviceIds) {
  const results = await Promise.all(serviceIds.map(async id => {
    try {
      return [id, await fetchJson('/api/hub/v1/services/' + encodeURIComponent(id))];
    } catch (e) {
      return [id, null]; // 404 — service not registered
    }
  }));
  const next = {};
  for (const [id, detail] of results) {
    if (detail) next[id] = detail;
  }
  registry = next;
}

async function poll() {
  try {
    const [events, services, harness] = await Promise.all([
      fetchJson('/api/hub/v1/observability/events'),
      fetchJson('/api/hub/v1/services'),
      fetchJson('/api/services'),
    ]);
    processEvents(events.records || []);
    await processRegistry(services.services || []);
    for (const s of harness.services || []) harnessState[s.id] = s;
  } catch (e) {
    // MeshHub briefly unreachable — keep the last known state on screen.
  }
  updateNodes();
  renderServicesPanel();
  renderTimeline();
  if (document.getElementById('tab-traces').classList.contains('active')) renderTraceList();
  if (document.getElementById('tab-stats').classList.contains('active')) renderStats();
}

async function pollHubHealth() {
  try {
    const r = await fetch('/api/hub/health/ready');
    hubReady = r.ok;
  } catch (e) {
    hubReady = false;
  }
  const chip = document.getElementById('hub-health');
  chip.textContent = t('hub.health', { state: hubReady ? t('hub.ready') : t('hub.unavailable') });
  chip.className = 'chip ' + (hubReady ? 'st-ready' : 'st-offline');
  updateNodes();
}

async function pollLoop() {
  await poll();
  setTimeout(pollLoop, scenarioRunning ? 150 : 700);
}

// --- rendering: services panel --------------------------------------------------------------

function renderServicesPanel() {
  const list = document.getElementById('services-list');
  const ids = ['shop'].concat(MESH_TARGETS);
  list.innerHTML = ids.map(id => {
    const hs = harnessState[id] || { state: '…' };
    const reg = registry[id];
    let stateLabel = t('services.not.registered');
    let stateCls = 'st-unknown';
    let meta = '';
    if (reg && reg.instances && reg.instances.length) {
      const inst = reg.instances[0];
      stateLabel = inst.state;
      stateCls = 'st-' + inst.state;
      meta = 'gen ' + inst.generation + ' · ' + (inst.address || t('services.no.push')) + ' · ' + (inst.methods || []).join(',');
    } else if (hs.state === 'stopped') {
      stateLabel = 'offline';
      stateCls = 'st-offline';
      meta = hs.last_exit ? t('services.last.exit', { exit: hs.last_exit }) : t('services.stopped');
    } else if (hs.state === 'running') {
      stateLabel = 'pid ' + (hs.pid || '?');
      stateCls = 'st-registered';
    }
    const running = hs.state === 'running';
    const btn = running
      ? '<button class="btn btn-sm btn-danger" data-action="stop" data-id="' + id + '">' + escapeHtml(t('services.btn.stop')) + '</button>'
      : '<button class="btn btn-sm" data-action="start" data-id="' + id + '">' + escapeHtml(t('services.btn.start')) + '</button>';
    return '<div class="svc-row">' +
      '<span class="svc-name">' + id + '</span>' +
      '<span class="chip ' + stateCls + '">' + stateLabel + '</span>' +
      '<span class="svc-meta">' + escapeHtml(meta) + '</span>' +
      btn +
      '</div>';
  }).join('');
}

document.getElementById('services-list').addEventListener('click', async ev => {
  const btn = ev.target.closest('button[data-action]');
  if (!btn) return;
  btn.disabled = true;
  try {
    await fetchJson('/api/services/' + btn.dataset.id + '/' + btn.dataset.action, { method: 'POST' });
    await poll();
  } catch (e) {
    // surfaced by the next poll; the button re-enables regardless
  }
  btn.disabled = false;
});

// --- rendering: scenario ---------------------------------------------------------------------

async function runScenario() {
  if (scenarioRunning) return;
  scenarioRunning = true;
  const btn = document.getElementById('run-scenario');
  btn.disabled = true;
  btn.textContent = t('scenario.running');
  const resultEl = document.getElementById('scenario-result');
  resultEl.innerHTML = '<p class="hint">' + escapeHtml(t('scenario.pending')) + '</p>';
  startClientFlight();
  try {
    const resp = await fetch('/api/scenario/run', { method: 'POST' });
    const durUs = resp.headers.get('X-Harness-Duration-Us');
    const text = await resp.text();
    let body;
    try { body = JSON.parse(text); } catch (e) { body = { raw: text }; }
    endClientFlight(resp.ok);
    renderScenarioResult(resp.status, durUs, body);
    await poll(); // pick up the new records immediately
  } catch (e) {
    endClientFlight(false);
    resultEl.innerHTML = '<div class="result-card fail"><div>' +
      escapeHtml(t('scenario.failed', { error: e.message })) + '</div></div>';
  } finally {
    btn.disabled = false;
    btn.textContent = t('scenario.run');
    scenarioRunning = false;
  }
}

// The scenario card renders the legs as a vertical list, not a table: the
// side panel is narrow (360px) and a six-column table's minimum content
// width overflows the card (the layout break this replaces). Rows wrap
// naturally in any locale, German headers included.
function renderScenarioResult(status, durUs, body) {
  lastScenario = { status: status, durUs: durUs, body: body };
  const el = document.getElementById('scenario-result');
  const cls = status >= 200 && status < 300 ? 'ok' : (status >= 400 ? 'fail' : '');
  const legs = (body.legs || []).map(l => {
    const detail = l.ok
      ? (l.summary ? escapeHtml(l.summary) : '')
      : escapeHtml((l.http_status ? 'HTTP ' + l.http_status + ' ' : '') +
                  (l.error_code || '') +
                  (l.error_msg ? ': ' + l.error_msg : ''));
    return '<div class="leg-row' + (l.ok ? '' : ' fail') + '">' +
      '<div class="leg-head">' +
      (l.ok ? '<span class="badge badge-ok">ok</span>'
            : '<span class="badge badge-fail">' + escapeHtml(t('scenario.leg.fail')) + '</span>') +
      '<span class="leg-route"><span class="route">' + escapeHtml(l.service) + '</span> · <span class="mono-dim">' + escapeHtml(l.method) + '</span></span>' +
      '<span class="leg-dur" title="' + escapeHtml(t('scenario.dur.title')) + '">' + fmtDur(l.duration_us) + '</span>' +
      '</div>' +
      (detail ? '<div class="leg-detail">' + detail + '</div>' : '') +
      '</div>';
  }).join('');
  el.innerHTML =
    '<div class="result-card ' + cls + '">' +
    '<div class="result-head">' +
    statusBadge(status) +
    (durUs != null ? '<span class="mono-dim">' + escapeHtml(t('scenario.total', { dur: fmtDur(durUs) })) + '</span>' : '') +
    (body.trace_id ? '<a href="#" class="trace-link" data-trace="' + escapeHtml(body.trace_id) + '">' +
      escapeHtml(t('scenario.open.trace', { id: String(body.trace_id).slice(0, 14) })) + '</a>' : '') +
    '</div>' +
    (body.error ? '<div class="result-error">' + escapeHtml(body.error) + '</div>' : '') +
    (legs ? '<div class="legs-list">' + legs + '</div>' : '') +
    (body.raw ? '<pre>' + escapeHtml(body.raw) + '</pre>' :
      '<details><summary>' + escapeHtml(t('scenario.full.response')) + '</summary><pre>' + escapeHtml(JSON.stringify(body, null, 2)) + '</pre></details>') +
    '</div>';
  const link = el.querySelector('.trace-link');
  if (link) {
    link.addEventListener('click', ev => {
      ev.preventDefault();
      switchTab('traces');
      selectTrace(link.dataset.trace);
    });
  }
}

document.getElementById('run-scenario').addEventListener('click', runScenario);

// --- rendering: timeline ----------------------------------------------------------------------

function renderTimeline() {
  const tbody = document.querySelector('#timeline-table tbody');
  const recs = exchangeRecords.slice(-60).reverse();
  tbody.innerHTML = recs.map(rec =>
    '<tr data-trace="' + escapeHtml(rec.trace_id) + '">' +
    '<td>' + fmtTime(rec.timestamp) + '</td>' +
    '<td><span class="route">' + escapeHtml(rec.source) + '</span> → <span class="route">' + escapeHtml(rec.destination) + '</span></td>' +
    '<td class="mono-dim" title="' + escapeHtml(rec.trace_id) + '">' + escapeHtml(rec.trace_id.slice(0, 14)) + '…</td>' +
    '<td>' + statusBadge(rec.status) + '</td>' +
    '<td>' + (rec.duration_ms || 0) + ' ms</td>' +
    '</tr>').join('');
  document.getElementById('timeline-empty').style.display = exchangeRecords.length ? 'none' : 'block';
}

document.querySelector('#timeline-table tbody').addEventListener('click', ev => {
  const tr = ev.target.closest('tr[data-trace]');
  if (!tr) return;
  switchTab('traces');
  selectTrace(tr.dataset.trace);
});

// --- rendering: traces ---------------------------------------------------------------------------

function tracesIndex() {
  const byTrace = new Map();
  for (const rec of exchangeRecords) {
    let t = byTrace.get(rec.trace_id);
    if (!t) {
      t = { id: rec.trace_id, count: 0, first: rec.timestamp, last: rec.timestamp, failed: 0 };
      byTrace.set(rec.trace_id, t);
    }
    t.count++;
    t.first = Math.min(t.first, rec.timestamp);
    t.last = Math.max(t.last, rec.timestamp);
    if (rec.status >= 400) t.failed++;
  }
  return Array.from(byTrace.values()).sort((a, b) => b.last - a.last);
}

function renderTraceList() {
  const list = document.getElementById('trace-list');
  const traces = tracesIndex();
  list.innerHTML = traces.map(tr =>
    '<div class="trace-item' + (tr.id === selectedTrace ? ' active' : '') + '" data-trace="' + escapeHtml(tr.id) + '">' +
    '<div class="mono-dim">' + escapeHtml(tr.id.slice(0, 20)) + '…</div>' +
    '<div class="trace-item-meta"><span>' + escapeHtml(tp('trace.exchanges', tr.count)) + ' · ' + fmtTime(tr.first) + '</span>' +
    (tr.failed ? '<span class="badge badge-fail">' + escapeHtml(tp('trace.failures', tr.failed)) + '</span>' : '') +
    '</div></div>').join('') || '<p class="hint">' + escapeHtml(t('trace.none')) + '</p>';
}

document.getElementById('trace-list').addEventListener('click', ev => {
  const item = ev.target.closest('[data-trace]');
  if (item) selectTrace(item.dataset.trace);
});

async function selectTrace(traceId) {
  selectedTrace = traceId;
  renderTraceList();
  const detail = document.getElementById('trace-detail');
  detail.innerHTML = '<p class="hint">' + escapeHtml(t('trace.loading')) + '</p>';
  try {
    const [proc, raw] = await Promise.all([
      fetchJson('/api/hub/v1/observability/process/' + encodeURIComponent(traceId)),
      fetchJson('/api/hub/v1/observability/trace/' + encodeURIComponent(traceId)),
    ]);
    renderTraceDetail(proc, raw.records || []);
  } catch (e) {
    detail.innerHTML = '<p class="hint">' + escapeHtml(t('trace.load.failed', { error: e.message })) + '</p>';
  }
}

function renderTraceDetail(proc, records) {
  const detail = document.getElementById('trace-detail');
  const exRows = (proc.exchanges || []).map((ex, i) =>
    '<tr>' +
    '<td>' + (i + 1) + '</td>' +
    '<td><span class="route">' + escapeHtml(ex.from) + '</span> → <span class="route">MeshHub</span> → <span class="route">' + escapeHtml(ex.to) + '</span></td>' +
    '<td>' + (ex.timestamp ? fmtTime(ex.timestamp) : '—') + '</td>' +
    '<td>' + statusBadge(ex.status) + '</td>' +
    '<td>' + (ex.duration_ms ? ex.duration_ms + ' ms' : '—') + '</td>' +
    '<td>' + (ex.interval_ms_from_prev ? '+' + ex.interval_ms_from_prev + ' ms' : '—') + '</td>' +
    '</tr>').join('');
  const branches = (proc.branches || []).map(b =>
    '<span class="chip">' + escapeHtml(b.from) + ' → ' + escapeHtml(b.to) + ': ' + b.exchanges + '</span>').join(' ');
  const gaps = (proc.gaps || []).map(g =>
    '<div class="mono-dim">' + escapeHtml(t('trace.gap', {
      pair: g.before_from + '→' + g.before_to + ' … ' + g.after_from + '→' + g.after_to,
      n: g.duration_ms,
    })) + '</div>').join('');
  const rawRows = records.map(rec =>
    '<tr>' +
    '<td>' + fmtTime(rec.timestamp) + '</td>' +
    '<td>' + escapeHtml(rec.event || '') + '</td>' +
    '<td>' + (rec.source ? escapeHtml(rec.source) + ' → ' + escapeHtml(rec.destination || '') : '') + '</td>' +
    '<td>' + statusBadge(rec.status) + '</td>' +
    '<td>' + (rec.duration_ms != null ? rec.duration_ms + ' ms' : '') + '</td>' +
    '<td class="mono-dim">' + escapeHtml(rec.error || rec.message || '') + '</td>' +
    '</tr>').join('');

  detail.innerHTML =
    '<h3>TraceID: <span class="mono-dim">' + escapeHtml(proc.trace_id) + '</span></h3>' +
    '<p class="hint">' + escapeHtml(t('trace.hint')) + '</p>' +
    '<p class="hint">' + escapeHtml(t('trace.chain.hint')) + '</p>' +
    '<div class="chips">' + branches + '</div>' +
    '<p>' + escapeHtml(t('trace.span')) + ' <b>' + proc.span_ms + ' ms</b> · ' + escapeHtml(t('trace.maxgap')) + ' <b>' + proc.max_gap_ms + ' ms</b>' +
    (gaps ? '</p>' + gaps : '') +
    '<h4>' + escapeHtml(t('trace.seq.title')) + '</h4>' +
    '<table class="data-table"><thead><tr><th>#</th><th>' + escapeHtml(t('timeline.th.route')) + '</th><th>' + escapeHtml(t('timeline.th.time')) + '</th><th>' + escapeHtml(t('timeline.th.status')) + '</th><th title="' + escapeHtml(t('timeline.th.duration.title')) + '">' + escapeHtml(t('timeline.th.duration')) + '</th><th>' + escapeHtml(t('trace.th.interval')) + '</th></tr></thead><tbody>' +
    exRows + '</tbody></table>' +
    '<p class="hint">' + escapeHtml(t('trace.return.note')) + '</p>' +
    '<h4>' + escapeHtml(t('trace.raw.title')) + ' <span class="hint">(' + records.length + ')</span></h4>' +
    '<table class="data-table"><thead><tr><th>' + escapeHtml(t('timeline.th.time')) + '</th><th>' + escapeHtml(t('trace.th.event')) + '</th><th>' + escapeHtml(t('trace.th.srcdst')) + '</th><th>' + escapeHtml(t('timeline.th.status')) + '</th><th title="' + escapeHtml(t('timeline.th.duration.title')) + '">' + escapeHtml(t('timeline.th.duration')) + '</th><th></th></tr></thead><tbody>' +
    rawRows + '</tbody></table>';
}

// --- rendering: stats ------------------------------------------------------------------------------

function renderStats() {
  const content = document.getElementById('stats-content');
  const recs = exchangeRecords;
  const total = recs.length;
  // MeshHub records no status on the clean request path (the field is omitted
  // entirely — 0 is dropped by omitempty); errors carry the real HTTP code.
  // So "ok" is an absent status or any 2xx/3xx — same rule as statusBadge().
  const isOk = r => !r.status || (r.status >= 200 && r.status < 400);
  const ok = recs.filter(isOk).length;
  const fail = total - ok;

  const byDest = new Map();
  const byRoute = new Map();
  for (const r of recs) {
    let d = byDest.get(r.destination);
    if (!d) {
      d = { count: 0, ok: 0, fail: 0, sum: 0 };
      byDest.set(r.destination, d);
    }
    d.count++;
    // The hub omits duration_ms when it rounds to 0 (sub-millisecond local
    // exchanges) — treat an absent value as 0, the recorded value.
    d.sum += (r.duration_ms || 0);
    if (isOk(r)) d.ok++; else d.fail++;
    const route = r.source + ' → ' + r.destination;
    byRoute.set(route, (byRoute.get(route) || 0) + 1);
  }

  const maxCount = Math.max(1, ...Array.from(byDest.values(), d => d.count));
  const destRows = Array.from(byDest.entries())
    .sort((a, b) => b[1].count - a[1].count)
    .map(([dest, d]) =>
      '<tr><td>' + escapeHtml(dest) + '</td><td>' + d.count + '</td><td>' + d.ok + '</td><td>' + d.fail + '</td>' +
      '<td>' + Math.round(d.sum / d.count) + ' ms</td>' +
      '<td style="width:30%"><div class="bar" style="width:' + Math.round(d.count / maxCount * 100) + '%"></div></td></tr>').join('');
  const routeRows = Array.from(byRoute.entries())
    .sort((a, b) => b[1] - a[1])
    .map(([route, n]) => '<tr><td>' + escapeHtml(route) + '</td><td>' + n + '</td></tr>').join('');

  content.innerHTML =
    '<div class="stats-grid">' +
    '<div class="stat-card"><div class="stat-value">' + total + '</div><div class="stat-label">' + escapeHtml(t('stats.exchanges')) + '</div></div>' +
    '<div class="stat-card"><div class="stat-value ok">' + ok + '</div><div class="stat-label">' + escapeHtml(t('stats.successful')) + '</div></div>' +
    '<div class="stat-card"><div class="stat-value fail">' + fail + '</div><div class="stat-label">' + escapeHtml(t('stats.failed')) + '</div></div>' +
    '</div>' +
    '<div class="stats-cols">' +
    '<div><h4>' + escapeHtml(t('stats.by.dest')) + '</h4><table class="data-table"><thead><tr><th>' + escapeHtml(t('stats.th.service')) + '</th><th>' + escapeHtml(t('stats.th.requests')) + '</th><th>' + escapeHtml(t('stats.th.ok')) + '</th><th>' + escapeHtml(t('stats.th.fail')) + '</th><th>' + escapeHtml(t('stats.th.avgdur')) + '</th><th></th></tr></thead><tbody>' +
    destRows + '</tbody></table></div>' +
    '<div><h4>' + escapeHtml(t('stats.routes')) + '</h4><table class="data-table"><thead><tr><th>' + escapeHtml(t('stats.th.route')) + '</th><th>' + escapeHtml(t('stats.th.count')) + '</th></tr></thead><tbody>' +
    routeRows + '</tbody></table></div>' +
    '</div>' +
    '<p class="hint">' + escapeHtml(t('stats.note') + ' ' + t('stats.note.dur')) + '</p>';
}

// --- locale switching -------------------------------------------------------------------------

// onLocaleChanged is called by i18n.js setLocale after the static markup is
// translated; it re-renders every dynamic part with the new locale.
function onLocaleChanged() {
  updateNodeLabels();
  updateNodes();
  renderServicesPanel();
  renderTimeline();
  if (document.getElementById('tab-traces').classList.contains('active')) renderTraceList();
  if (document.getElementById('tab-stats').classList.contains('active')) renderStats();
  const chip = document.getElementById('hub-health');
  chip.textContent = t('hub.health', { state: hubReady ? t('hub.ready') : t('hub.unavailable') });
  if (!scenarioRunning) {
    document.getElementById('run-scenario').textContent = t('scenario.run');
  }
  if (lastScenario) renderScenarioResult(lastScenario.status, lastScenario.durUs, lastScenario.body);
  if (selectedTrace) selectTrace(selectedTrace);
}

// --- tabs --------------------------------------------------------------------------------------

function switchTab(name) {
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.toggle('active', b.dataset.tab === name));
  document.querySelectorAll('.tab').forEach(t => t.classList.toggle('active', t.id === 'tab-' + name));
  if (name === 'traces') renderTraceList();
  if (name === 'stats') renderStats();
}

document.querySelectorAll('.tab-btn').forEach(b => {
  b.addEventListener('click', () => switchTab(b.dataset.tab));
});

// --- init ------------------------------------------------------------------------------------------

buildEdges();
buildNodes();

fetchJson('/api/config').then(cfg => {
  hubConfig = cfg;
  const link = document.getElementById('hub-ui-link');
  if (cfg.hub_url) link.href = cfg.hub_url + '/v1/observability/ui';
}).catch(() => {});

pollHubHealth();
setInterval(pollHubHealth, 3000);
pollLoop();
requestAnimationFrame(tick);