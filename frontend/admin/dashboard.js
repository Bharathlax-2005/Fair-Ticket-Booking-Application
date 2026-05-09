/* ─────────────────────────────────────────────────────
   GOLDEN PASS — ADMIN DASHBOARD JAVASCRIPT
   Handles: WebSocket, live charts, simulator, bookings
   ───────────────────────────────────────────────────── */

const API = 'http://localhost:8000';
const WS_BASE = 'ws://localhost:8000';

// ─── State ───────────────────────────────────────────
let ws = null;
let statsHistory = [];
let prevArrivals = 0;
let prevProcessed = 0;
let lastStatsTime = Date.now();
let currentSection = 'overview';
let queueChart = null;
let throughputChart = null;
let bookingLogFull = [];
let logLines = [];
const MAX_LOG = 200;
const MAX_HISTORY = 60;

// ─── Section Switching ────────────────────────────────
function switchSection(name, el) {
  currentSection = name;
  document.querySelectorAll('.section').forEach(s => s.classList.remove('active'));
  document.querySelectorAll('.nav-item').forEach(n => n.classList.remove('active'));
  const sec = document.getElementById('section' + name.charAt(0).toUpperCase() + name.slice(1));
  if (sec) sec.classList.add('active');
  if (el) el.classList.add('active');
  const titles = { overview: 'System Overview', queues: 'Queue Stages', bookings: 'Live Bookings', simulator: 'Load Simulator' };
  document.getElementById('sectionTitle').textContent = titles[name] || name;
  if (name === 'bookings') fetchBookings();
  return false;
}

// ─── WebSocket ────────────────────────────────────────
function connectWS() {
  if (ws) ws.close();
  ws = new WebSocket(`${WS_BASE}/ws/admin`);

  ws.onopen = () => setConnected(true);
  ws.onclose = () => { setConnected(false); setTimeout(connectWS, 3000); };
  ws.onerror = () => setConnected(false);

  ws.onmessage = (e) => {
    try {
      const msg = JSON.parse(e.data);
      if (msg.event === 'stats') handleStats(msg.data);
      else if (msg.event === 'booking_event') handleBookingEvent(msg.data);
      else if (msg.event === 'ping') ws.send(JSON.stringify({ event: 'pong' }));
    } catch {}
  };
}

function setConnected(ok) {
  const dot = document.getElementById('sidebarDot');
  const txt = document.getElementById('sidebarConnText');
  dot.className = 'conn-dot ' + (ok ? 'connected' : 'error');
  txt.textContent = ok ? 'Connected' : 'Reconnecting…';
}

// ─── Stats Handler ────────────────────────────────────
function handleStats(stats) {
  if (!stats) return;
  const now = Date.now();
  const dt = (now - lastStatsTime) / 1000;
  lastStatsTime = now;

  const arrivals = stats.total_arrivals || 0;
  const processed = stats.throughput?.total_processed || 0;
  const arrRate = dt > 0 ? Math.round((arrivals - prevArrivals) / dt) : 0;
  const procRate = dt > 0 ? Math.round((processed - prevProcessed) / dt) : 0;
  prevArrivals = arrivals;
  prevProcessed = processed;

  const b = stats.booking || {};
  const qs = stats.queue_sizes || {};
  const tp = stats.throughput || {};

  const issued = b.tickets_issued || 0;
  const remaining = b.tickets_remaining ?? 1000;
  const totalQ = (qs.incoming || 0) + (qs.stage1 || 0) + (qs.stage2 || 0) + (qs.stage3 || 0);

  // KPI cards
  setText('kpiTicketsLeft', remaining.toLocaleString());
  setText('kpiTicketsIssued', `${issued.toLocaleString()} issued`);
  const pct = (issued / 1000) * 100;
  setStyle('kpiTicketsFill', 'width', `${pct}%`);
  setText('kpiArrivals', arrivals.toLocaleString());
  setText('kpiArrivalRate', arrRate > 0 ? `${arrRate.toLocaleString()}/s` : '—/s');
  setText('kpiProcessed', processed.toLocaleString());
  setText('kpiProcessRate', procRate > 0 ? `${procRate.toLocaleString()}/s` : '—/s');
  setText('kpiQueued', totalQ.toLocaleString());
  setText('kpiStatus', b.is_sold_out ? 'SOLD OUT' : 'Active');
  document.getElementById('kpiStatus').className = 'kpi-tag ' + (b.is_sold_out ? 'red' : 'green');

  // Pipeline
  const maxCap = [200000, 100000, 50000, 20000, 1000];
  setText('pipeIn', (qs.incoming || 0).toLocaleString());
  setText('pipeS1', (qs.stage1 || 0).toLocaleString());
  setText('pipeS2', (qs.stage2 || 0).toLocaleString());
  setText('pipeS3', (qs.stage3 || 0).toLocaleString());
  setText('pipeBook', issued.toLocaleString());
  setStyle('pipeBarIn', 'width', `${Math.min(100, ((qs.incoming || 0) / maxCap[0]) * 100)}%`);
  setStyle('pipeBarS1', 'width', `${Math.min(100, ((qs.stage1 || 0) / maxCap[1]) * 100)}%`);
  setStyle('pipeBarS2', 'width', `${Math.min(100, ((qs.stage2 || 0) / maxCap[2]) * 100)}%`);
  setStyle('pipeBarS3', 'width', `${Math.min(100, ((qs.stage3 || 0) / maxCap[3]) * 100)}%`);
  setStyle('pipeBarBook', 'width', `${Math.min(100, (issued / maxCap[4]) * 100)}%`);

  // Queue stages section
  setText('sdIncoming', (qs.incoming || 0).toLocaleString());
  setText('sdS1', (qs.stage1 || 0).toLocaleString());
  setText('sdS2', (qs.stage2 || 0).toLocaleString());
  setText('sdS3', (qs.stage3 || 0).toLocaleString());
  setText('sdBooked', issued.toLocaleString());
  setText('sdTotalIn', arrivals.toLocaleString());
  setText('sdS1Proc', (tp.stage1_processed || 0).toLocaleString());
  setText('sdS2Proc', (tp.stage2_processed || 0).toLocaleString());
  setText('sdS3Proc', (tp.stage3_processed || 0).toLocaleString());
  setText('sdIssued', issued.toLocaleString());
  setText('sdRemaining', remaining.toLocaleString());
  setStyle('fillIn', 'width', `${Math.min(100, ((qs.incoming || 0) / 200000) * 100)}%`);
  setStyle('fillS1', 'width', `${Math.min(100, ((qs.stage1 || 0) / 100000) * 100)}%`);
  setStyle('fillS2', 'width', `${Math.min(100, ((qs.stage2 || 0) / 50000) * 100)}%`);
  setStyle('fillS3', 'width', `${Math.min(100, ((qs.stage3 || 0) / 20000) * 100)}%`);
  setStyle('fillBook', 'width', `${pct}%`);

  // Bookings section minis
  setText('bmIssued', issued.toLocaleString());
  setText('bmRemaining', remaining.toLocaleString());
  setText('bmArrivals', arrivals.toLocaleString());
  if (b.is_sold_out && document.getElementById('bmSoldOut').textContent === '—') {
    setText('bmSoldOut', new Date().toLocaleTimeString());
  }

  // Gauge
  drawGauge(issued, 1000);

  // Server time
  document.getElementById('serverTime').textContent = new Date().toLocaleTimeString();

  // History for charts
  statsHistory.push({ t: now, qs, issued, s1p: tp.stage1_processed || 0, s2p: tp.stage2_processed || 0, s3p: tp.stage3_processed || 0 });
  if (statsHistory.length > MAX_HISTORY) statsHistory.shift();
  updateCharts();

  // Simulator log stats
  appendLog(`📊 Stats: Arrivals=${arrivals.toLocaleString()} | Q1=${(qs.stage1||0).toLocaleString()} Q2=${(qs.stage2||0).toLocaleString()} Q3=${(qs.stage3||0).toLocaleString()} | Issued=${issued}`);
}

// ─── Booking Event ────────────────────────────────────
function handleBookingEvent(data) {
  if (!data) return;
  showToast(data);
  if (currentSection === 'bookings') {
    prependBookingRow(data);
  }
}

function showToast(data) {
  const container = document.getElementById('toastContainer');
  const toast = document.createElement('div');
  const isBooked = data.status === 'booked';
  toast.className = `toast ${isBooked ? 'toast-success' : 'toast-fail'}`;
  toast.innerHTML = `
    <span class="toast-icon">${isBooked ? '✅' : '❌'}</span>
    <span class="toast-msg">${isBooked ? `Ticket #${data.ticket_number} → ${data.user_id}` : `${data.user_id} — SOLD OUT`}</span>
  `;
  container.appendChild(toast);
  setTimeout(() => toast.classList.add('toast-show'), 10);
  setTimeout(() => { toast.classList.remove('toast-show'); setTimeout(() => toast.remove(), 400); }, 3500);
  // Cap toasts
  while (container.children.length > 5) container.removeChild(container.firstChild);
}

// ─── Charts ───────────────────────────────────────────
function initCharts() {
  // Queue Depth Chart (simple canvas)
  const qc = document.getElementById('queueDepthChart');
  const tc = document.getElementById('throughputChart');
  qc._ctx = qc.getContext('2d');
  tc._ctx = tc.getContext('2d');
}

function updateCharts() {
  drawLineChart('queueDepthChart', statsHistory, [
    { key: d => d.qs.stage1 || 0, color: '#4F8EF7' },
    { key: d => d.qs.stage2 || 0, color: '#F59E0B' },
    { key: d => d.qs.stage3 || 0, color: '#F97316' },
    { key: d => d.issued || 0, color: '#10B981' },
  ], 'Queue Depth');

  if (statsHistory.length > 1) {
    const tpData = statsHistory.map((d, i) => {
      if (i === 0) return { s1: 0, s2: 0, s3: 0 };
      const prev = statsHistory[i - 1];
      return {
        s1: Math.max(0, d.s1p - prev.s1p),
        s2: Math.max(0, d.s2p - prev.s2p),
        s3: Math.max(0, d.s3p - prev.s3p),
      };
    });
    drawLineChart('throughputChart', tpData, [
      { key: d => d.s1, color: '#4F8EF7' },
      { key: d => d.s2, color: '#F59E0B' },
      { key: d => d.s3, color: '#F97316' },
    ], 'Throughput');
  }
}

function drawLineChart(canvasId, data, series, label) {
  const canvas = document.getElementById(canvasId);
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const W = canvas.clientWidth || canvas.offsetWidth || 600;
  const H = canvas.height || 200;
  canvas.width = W;

  ctx.clearRect(0, 0, W, H);

  // Background
  ctx.fillStyle = 'rgba(0,0,0,0)';
  ctx.fillRect(0, 0, W, H);

  if (data.length < 2) return;

  // Grid lines
  ctx.strokeStyle = 'rgba(255,255,255,0.05)';
  ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = (H - 24) * (i / 4) + 8;
    ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(W, y); ctx.stroke();
  }

  const allVals = series.flatMap(s => data.map(d => s.key(d)));
  const maxVal = Math.max(...allVals, 1);

  const px = (i) => (i / (data.length - 1)) * (W - 20) + 10;
  const py = (v) => H - 24 - ((v / maxVal) * (H - 36));

  series.forEach(({ key, color }) => {
    ctx.beginPath();
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.shadowBlur = 8;
    ctx.shadowColor = color;
    data.forEach((d, i) => {
      const x = px(i), y = py(key(d));
      i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
    });
    ctx.stroke();
    ctx.shadowBlur = 0;
  });
}

function drawGauge(issued, total) {
  const canvas = document.getElementById('gaugeCanvas');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  const W = 200, H = 200, cx = 100, cy = 110, r = 80;
  canvas.width = W; canvas.height = H;
  ctx.clearRect(0, 0, W, H);

  const startA = Math.PI * 0.75;
  const endA = Math.PI * 2.25;
  const fillA = startA + (issued / total) * (endA - startA);

  // Track
  ctx.beginPath();
  ctx.arc(cx, cy, r, startA, endA);
  ctx.strokeStyle = 'rgba(255,255,255,0.08)';
  ctx.lineWidth = 14;
  ctx.lineCap = 'round';
  ctx.stroke();

  // Fill
  if (issued > 0) {
    const grad = ctx.createLinearGradient(cx - r, cy, cx + r, cy);
    grad.addColorStop(0, '#10B981');
    grad.addColorStop(1, '#F59E0B');
    ctx.beginPath();
    ctx.arc(cx, cy, r, startA, fillA);
    ctx.strokeStyle = grad;
    ctx.lineWidth = 14;
    ctx.lineCap = 'round';
    ctx.stroke();
  }

  // Center text
  const pct = Math.round((issued / total) * 100);
  setText('gaugeVal', issued.toLocaleString());
  setText('gaugeIssuedPct', `${pct}%`);
  setText('gaugeRemPct', `${100 - pct}%`);
}

// ─── Bookings Table ───────────────────────────────────
async function fetchBookings() {
  try {
    const resp = await fetch(`${API}/api/bookings?limit=100`);
    const data = await resp.json();
    const tbody = document.getElementById('bookingTableBody');
    if (!data.bookings || data.bookings.length === 0) {
      tbody.innerHTML = '<tr><td colspan="6" class="table-empty">No bookings yet — run the simulator to start!</td></tr>';
      return;
    }
    tbody.innerHTML = data.bookings.map((b, i) => `
      <tr class="table-row" style="animation-delay:${i * 20}ms">
        <td>${i + 1}</td>
        <td><span class="ticket-badge">#${b.ticket}</span></td>
        <td class="mono">${b.user_id}</td>
        <td>#${(b.global_position || '—').toLocaleString()}</td>
        <td><span class="status-badge booked">✓ Booked</span></td>
        <td class="mono">${b.time ? new Date(b.time * 1000).toLocaleTimeString() : '—'}</td>
      </tr>
    `).join('');
  } catch (err) {
    console.error('fetchBookings error:', err);
  }
}

function prependBookingRow(data) {
  const tbody = document.getElementById('bookingTableBody');
  const empty = tbody.querySelector('.table-empty');
  if (empty) tbody.innerHTML = '';
  if (data.status !== 'booked') return;

  const tr = document.createElement('tr');
  tr.className = 'table-row new-row';
  const rows = tbody.querySelectorAll('tr').length;
  tr.innerHTML = `
    <td>${rows + 1}</td>
    <td><span class="ticket-badge">#${data.ticket_number}</span></td>
    <td class="mono">${data.user_id}</td>
    <td>#${(data.global_position || '').toLocaleString()}</td>
    <td><span class="status-badge booked">✓ Booked</span></td>
    <td class="mono">${new Date().toLocaleTimeString()}</td>
  `;
  tbody.insertBefore(tr, tbody.firstChild);
  if (tbody.children.length > 100) tbody.removeChild(tbody.lastChild);
}

// ─── Simulator Controls ───────────────────────────────
function syncSimCount(val) {
  document.getElementById('simCount').value = val;
}
function syncSimRange(val) {
  document.getElementById('simRange').value = val;
}
function setSimCount(n) {
  document.getElementById('simCount').value = n;
  document.getElementById('simRange').value = n;
}

async function startSimulation() {
  const count = parseInt(document.getElementById('simCount').value) || 50000;
  const btn = document.getElementById('btnSimStart');
  btn.disabled = true;
  document.getElementById('simBtnLabel').textContent = 'Launching…';
  clearLog();
  appendLog(`🚀 Starting simulation: ${count.toLocaleString()} virtual users`);

  try {
    const resp = await fetch(`${API}/api/simulate?count=${count}`, { method: 'POST' });
    const data = await resp.json();
    appendLog(`✅ ${data.message}`);
    appendLog(`⏳ Processing in waves — watch queue depths update live…`);
  } catch (err) {
    appendLog(`❌ Error: ${err.message}`);
  } finally {
    btn.disabled = false;
    document.getElementById('simBtnLabel').textContent = 'Launch Simulation';
  }
}

// ─── Reset all DOM values immediately to zero/defaults ────────────────────────
function resetAllDisplayValues() {
  // KPI Cards
  setText('kpiTicketsLeft',  '1,000');
  setText('kpiTicketsIssued','0 issued');
  setStyle('kpiTicketsFill', 'width', '0%');
  setText('kpiArrivals',     '0');
  setText('kpiArrivalRate',  '—/s');
  setText('kpiProcessed',    '0');
  setText('kpiProcessRate',  '—/s');
  setText('kpiQueued',       '0');
  setText('kpiStatus',       'Active');
  const tag = document.getElementById('kpiStatus');
  if (tag) tag.className = 'kpi-tag green';

  // Pipeline bars & counts
  ['In','S1','S2','S3'].forEach(s => {
    setText('pipe' + s, '0');
    setStyle('pipeBar' + s, 'width', '0%');
  });
  setText('pipeBook', '0');
  setStyle('pipeBarBook', 'width', '0%');

  // Queue Stages section
  ['sdIncoming','sdS1','sdS2','sdS3','sdBooked','sdTotalIn',
   'sdS1Proc','sdS2Proc','sdS3Proc','sdIssued'].forEach(id => setText(id, '0'));
  setText('sdRemaining', '1,000');
  ['fillIn','fillS1','fillS2','fillS3','fillBook'].forEach(id => setStyle(id, 'width', '0%'));

  // Bookings mini stats
  setText('bmIssued',    '0');
  setText('bmRemaining', '1,000');
  setText('bmArrivals',  '0');
  setText('bmSoldOut',   '—');

  // Gauge — draw empty arc
  drawGauge(0, 1000);

  // Booking table
  document.getElementById('bookingTableBody').innerHTML =
    '<tr><td colspan="6" class="table-empty">No bookings yet — run the simulator to start!</td></tr>';

  // Clear charts canvas
  ['queueDepthChart','throughputChart'].forEach(id => {
    const c = document.getElementById(id);
    if (c) c.getContext('2d').clearRect(0, 0, c.width, c.height);
  });
}

async function resetSystem() {
  if (!confirm('Reset the entire system? All queue data and tickets will be cleared.')) return;

  // ① Zero the DOM immediately — user sees reset right away
  statsHistory    = [];
  prevArrivals    = 0;
  prevProcessed   = 0;
  lastStatsTime   = Date.now();
  bookingLogFull  = [];
  resetAllDisplayValues();
  clearLog();
  appendLog('[RESET] Clearing all queues and resetting ticket counter…');

  // ② Close WebSocket so stale stat pushes stop arriving
  if (ws) { try { ws.close(); } catch(e) {} ws = null; }
  setConnected(false);

  try {
    // ③ Call backend reset
    const resp = await fetch(`${API}/api/reset`, { method: 'POST' });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    appendLog('[RESET] ' + data.message);

    // ④ Force-fetch fresh zero stats from REST endpoint (no WebSocket needed)
    const statsResp = await fetch(`${API}/api/stats`);
    const freshStats = await statsResp.json();
    handleStats(freshStats);

    appendLog('[READY] System clean — 1,000 tickets restored. Launch a new simulation.');

    // ⑤ Reconnect WebSocket for live updates going forward
    setTimeout(connectWS, 500);

  } catch (err) {
    appendLog('[ERROR] Reset failed: ' + err.message);
    // Reconnect WS even on failure
    setTimeout(connectWS, 1000);
  }
}

// ─── Log ──────────────────────────────────────────────
function appendLog(msg) {
  const log = document.getElementById('simLog');
  const placeholder = log.querySelector('.log-placeholder');
  if (placeholder) placeholder.remove();

  logLines.push(msg);
  if (logLines.length > MAX_LOG) logLines.shift();

  const line = document.createElement('div');
  line.className = 'log-line';
  line.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  log.appendChild(line);
  log.scrollTop = log.scrollHeight;

  while (log.children.length > MAX_LOG) log.removeChild(log.firstChild);
}

function clearLog() {
  const log = document.getElementById('simLog');
  log.innerHTML = '<div class="log-placeholder">Launch a simulation to see live events here…</div>';
  logLines = [];
}

// ─── Helpers ──────────────────────────────────────────
function setText(id, val) {
  const el = document.getElementById(id);
  if (el) el.textContent = val;
}
function setStyle(id, prop, val) {
  const el = document.getElementById(id);
  if (el) el.style[prop] = val;
}

// ─── Init ─────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
  initCharts();
  connectWS();
  setInterval(fetchBookings, 5000);
  // Initial stats poll fallback
  fetch(`${API}/api/stats`).then(r => r.json()).then(handleStats).catch(() => {});
});
