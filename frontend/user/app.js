/* ─────────────────────────────────────────────────────
   GOLDEN PASS — USER APP JAVASCRIPT
   Handles: session management, REST join, WebSocket,
            real-time status updates, view transitions,
            particle canvas, confetti
   ───────────────────────────────────────────────────── */

const API = 'http://localhost:8000';
const WS_BASE = 'ws://localhost:8000';

// ─── State ───────────────────────────────────────────
let sessionId = localStorage.getItem('gp_session') || null;
let ws = null;
let pollInterval = null;
let userRecord = null;
let ticketsRemaining = 1000;
let totalInQueue = 0;
let bookingFeedCount = 0;
const MAX_FEED_ITEMS = 30;

// ─── Views ───────────────────────────────────────────
const views = {
  landing: document.getElementById('viewLanding'),
  queue:   document.getElementById('viewQueue'),
  success: document.getElementById('viewSuccess'),
  soldOut: document.getElementById('viewSoldOut'),
};

function showView(name) {
  Object.values(views).forEach(v => v.classList.add('hidden'));
  views[name]?.classList.remove('hidden');
}

// ─── Join Queue ───────────────────────────────────────
async function joinQueue() {
  const btn = document.getElementById('btnBook');
  btn.classList.add('loading');
  btn.querySelector('.btn-label').textContent = 'Joining Queue…';
  btn.disabled = true;

  try {
    // Generate a new session id if none
    if (!sessionId) {
      sessionId = crypto.randomUUID();
      localStorage.setItem('gp_session', sessionId);
    }

    const resp = await fetch(`${API}/api/join?session_id=${sessionId}`, { method: 'POST' });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();

    userRecord = data.user;
    updateQueueView(userRecord);
    showView('queue');
    connectWebSocket();
    startLiveStats();

  } catch (err) {
    console.error('Join failed:', err);
    btn.classList.remove('loading');
    btn.querySelector('.btn-label').textContent = 'Book Now — It\'s Free';
    btn.disabled = false;
    alert('Could not connect to server. Please ensure the backend is running.');
  }
}

// ─── WebSocket ────────────────────────────────────────
function connectWebSocket() {
  if (ws) ws.close();

  ws = new WebSocket(`${WS_BASE}/ws/user/${sessionId}`);

  ws.onopen = () => setConnStatus(true);
  ws.onclose = () => {
    setConnStatus(false);
    // Reconnect after 3s unless we're done
    if (userRecord && !['booked','sold_out'].includes(userRecord.status)) {
      setTimeout(connectWebSocket, 3000);
    }
  };
  ws.onerror = () => setConnStatus(false);

  ws.onmessage = (e) => {
    try {
      const msg = JSON.parse(e.data);
      if (msg.event === 'status_update' || msg.event === 'booking_event') {
        const d = msg.data;
        if (d.session_id === sessionId || d.user_id === userRecord?.user_id) {
          userRecord = d;
          handleStatusChange(d);
        }
        // Also update live feed for booking events
        if (msg.event === 'booking_event') {
          addFeedItem(d);
        }
      } else if (msg.event === 'stats') {
        handleStats(msg.data);
      }
    } catch {}
  };
}

function setConnStatus(connected) {
  const dot = document.querySelector('.conn-dot');
  const txt = document.getElementById('connText');
  if (connected) {
    dot.className = 'conn-dot connected';
    txt.textContent = 'Connected — receiving live updates';
  } else {
    dot.className = 'conn-dot error';
    txt.textContent = 'Reconnecting…';
  }
}

// ─── Status Handling ──────────────────────────────────
function handleStatusChange(record) {
  updateQueueView(record);

  if (record.status === 'booked') {
    setTimeout(() => {
      showSuccessView(record);
    }, 600);
  } else if (record.status === 'sold_out') {
    setTimeout(() => {
      showSoldOutView(record);
    }, 600);
  }
}

function updateQueueView(record) {
  if (!record) return;

  // User ID
  document.getElementById('queueUserId').textContent = `User ID: ${record.user_id}`;
  document.getElementById('metaGlobal').textContent = `#${record.global_position.toLocaleString()}`;
  document.getElementById('metaWait').textContent = `${record.wait_time}s`;
  document.getElementById('metaTickets').textContent = ticketsRemaining.toLocaleString();

  // Stage-specific position display
  const { status } = record;
  let displayPos = '—';
  let stageLabel = '';

  if (status === 'waiting_stage1') {
    displayPos = record.stage1_position.toLocaleString();
    stageLabel = '🔵 Stage 1 — Traffic Buffer';
    setProgressStep(1);
  } else if (status === 'waiting_stage2') {
    displayPos = record.stage2_position.toLocaleString();
    stageLabel = '🟡 Stage 2 — Validation Room';
    setProgressStep(2);
  } else if (status === 'waiting_stage3') {
    displayPos = record.stage3_position.toLocaleString();
    stageLabel = '🟠 Stage 3 — Pre-Booking';
    setProgressStep(3);
  } else if (status === 'booking') {
    displayPos = '⚡';
    stageLabel = '🎟️ Booking Engine — Processing…';
    setProgressStep(4);
  }

  document.getElementById('statusPosition').textContent = displayPos;
  document.getElementById('statusStageLabel').textContent = stageLabel;
}

function setProgressStep(active) {
  const steps = ['step1','step2','step3','stepBook'];
  const lines = ['line12','line23','line3b'];

  steps.forEach((id, i) => {
    const el = document.getElementById(id);
    el.classList.remove('active','done');
    if (i + 1 < active) el.classList.add('done');
    else if (i + 1 === active) el.classList.add('active');
  });
  lines.forEach((id, i) => {
    const el = document.getElementById(id);
    el.classList.toggle('done', i + 1 < active);
  });
}

// ─── Live Feed ────────────────────────────────────────
function addFeedItem(record) {
  const feed = document.getElementById('liveFeed');
  const placeholder = feed.querySelector('.feed-placeholder');
  if (placeholder) placeholder.remove();

  const isBooked = record.status === 'booked';
  const div = document.createElement('div');
  div.className = `feed-item ${record.status}`;
  div.innerHTML = `
    <span class="feed-icon">${isBooked ? '✅' : '❌'}</span>
    <span class="feed-text">
      ${isBooked
        ? `<span class="feed-ticket">Ticket #${record.ticket_number}</span> issued to ${record.user_id}`
        : `${record.user_id} — SOLD OUT`
      }
    </span>
    <span class="feed-time">${new Date().toLocaleTimeString()}</span>
  `;

  feed.insertBefore(div, feed.firstChild);
  bookingFeedCount++;
  if (bookingFeedCount > MAX_FEED_ITEMS) {
    feed.removeChild(feed.lastChild);
  }
}

// ─── Stats Polling ────────────────────────────────────
function startLiveStats() {
  if (pollInterval) clearInterval(pollInterval);
  pollInterval = setInterval(fetchStats, 3000);
  fetchStats();
}

async function fetchStats() {
  try {
    const resp = await fetch(`${API}/api/stats`);
    const stats = await resp.json();
    handleStats(stats);
  } catch {}
}

function handleStats(stats) {
  if (!stats?.booking) return;
  ticketsRemaining = stats.booking.tickets_remaining;

  document.getElementById('stripTickets').textContent = ticketsRemaining.toLocaleString();
  document.getElementById('metaTickets').textContent = ticketsRemaining.toLocaleString();

  const qs = stats.queue_sizes || {};
  const total = (qs.incoming||0) + (qs.stage1||0) + (qs.stage2||0) + (qs.stage3||0);
  document.getElementById('stripQueue').textContent = total.toLocaleString();
  totalInQueue = total;
}

// ─── Success View ─────────────────────────────────────
function showSuccessView(record) {
  document.getElementById('ticketNumber').textContent = `#${record.ticket_number}`;
  document.getElementById('ticketUserId').textContent = record.user_id;
  document.getElementById('ticketPosition').textContent = `Global #${record.global_position.toLocaleString()}`;
  showView('success');
  launchConfetti();
  if (pollInterval) clearInterval(pollInterval);
}

function showSoldOutView(record) {
  document.getElementById('soGlobalPos').textContent = `#${record.global_position.toLocaleString()}`;
  document.getElementById('soWait').textContent = `${record.wait_time}s`;
  showView('soldOut');
  if (pollInterval) clearInterval(pollInterval);
}

// ─── Reset ────────────────────────────────────────────
function resetAndGoHome() {
  sessionId = null;
  userRecord = null;
  localStorage.removeItem('gp_session');
  if (ws) { ws.close(); ws = null; }
  if (pollInterval) { clearInterval(pollInterval); pollInterval = null; }
  bookingFeedCount = 0;
  document.getElementById('liveFeed').innerHTML = '<div class="feed-placeholder">Waiting for booking activity…</div>';
  document.getElementById('btnBook').classList.remove('loading');
  document.getElementById('btnBook').querySelector('.btn-label').textContent = 'Book Now — It\'s Free';
  document.getElementById('btnBook').disabled = false;
  showView('landing');
  fetchStats(); // refresh strip
}

// ─── Confetti ─────────────────────────────────────────
function launchConfetti() {
  const container = document.getElementById('confettiBurst');
  container.innerHTML = '';
  const colors = ['#FFD700','#FFA500','#10B981','#4F8EF7','#8B5CF6','#FF6B6B'];
  for (let i = 0; i < 80; i++) {
    const c = document.createElement('div');
    const color = colors[Math.floor(Math.random() * colors.length)];
    c.style.cssText = `
      position:absolute;
      width:${4+Math.random()*6}px;
      height:${4+Math.random()*6}px;
      background:${color};
      border-radius:${Math.random()>0.5?'50%':'2px'};
      left:${Math.random()*100}%;
      top:0;
      opacity:1;
      animation: confettiFall ${1.5+Math.random()*2}s ease-in forwards;
      animation-delay:${Math.random()*0.8}s;
    `;
    container.appendChild(c);
  }
}

// Inject confetti animation
const confettiStyle = document.createElement('style');
confettiStyle.textContent = `
  @keyframes confettiFall {
    0% { transform: translateY(0) rotate(0deg); opacity: 1; }
    100% { transform: translateY(${window.innerHeight}px) rotate(${360+Math.random()*360}deg); opacity: 0; }
  }
`;
document.head.appendChild(confettiStyle);

// ─── Particle Canvas ──────────────────────────────────
(function initParticles() {
  const canvas = document.getElementById('particleCanvas');
  const ctx = canvas.getContext('2d');
  let particles = [];

  function resize() {
    canvas.width = window.innerWidth;
    canvas.height = window.innerHeight;
  }
  resize();
  window.addEventListener('resize', resize);

  class Particle {
    constructor() { this.reset(); }
    reset() {
      this.x = Math.random() * canvas.width;
      this.y = Math.random() * canvas.height;
      this.vx = (Math.random() - 0.5) * 0.3;
      this.vy = (Math.random() - 0.5) * 0.3;
      this.size = Math.random() * 1.5 + 0.5;
      this.alpha = Math.random() * 0.4 + 0.1;
      this.color = Math.random() > 0.7 ? '#FFD700' : '#4F8EF7';
    }
    update() {
      this.x += this.vx; this.y += this.vy;
      if (this.x < 0 || this.x > canvas.width || this.y < 0 || this.y > canvas.height) this.reset();
    }
    draw() {
      ctx.beginPath();
      ctx.arc(this.x, this.y, this.size, 0, Math.PI * 2);
      ctx.fillStyle = this.color;
      ctx.globalAlpha = this.alpha;
      ctx.fill();
    }
  }

  for (let i = 0; i < 120; i++) particles.push(new Particle());

  function animate() {
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.globalAlpha = 1;
    particles.forEach(p => { p.update(); p.draw(); });
    requestAnimationFrame(animate);
  }
  animate();
})();

// ─── Init ─────────────────────────────────────────────
document.addEventListener('DOMContentLoaded', () => {
  fetchStats(); // Load live ticket count on landing

  // If user has an existing session, check their status
  if (sessionId) {
    fetch(`${API}/api/status?session_id=${sessionId}`)
      .then(r => r.ok ? r.json() : null)
      .then(data => {
        if (data) {
          userRecord = data;
          if (data.status === 'booked') {
            showSuccessView(data);
          } else if (data.status === 'sold_out') {
            showSoldOutView(data);
          } else {
            updateQueueView(data);
            showView('queue');
            connectWebSocket();
            startLiveStats();
          }
        } else {
          sessionId = null;
          localStorage.removeItem('gp_session');
        }
      })
      .catch(() => {});
  }
});
