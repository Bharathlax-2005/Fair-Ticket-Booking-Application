# Golden Pass — Multi-Stage FIFO Ticket Booking System

> **50,000+ concurrent users. 1,000 tickets. Zero overselling. Strict FIFO.**

A production-grade, Python-based multi-stage waiting room system that handles massive concurrent traffic while maintaining absolute fairness in ticket allocation.

---

## 🏗️ Architecture

```
50,000+ Users
    │  HTTP POST /api/join
    ▼
┌─────────────────┐
│ Incoming Topic  │  capacity: 200,000  (asyncio deque)
└────────┬────────┘
         │ instant drain
         ▼
┌─────────────────┐
│    Stage 1      │  capacity: 100,000  throughput: 500/s
│ Traffic Buffer  │  Absorbs the initial traffic spike
└────────┬────────┘
         │ 500/s
         ▼
┌─────────────────┐
│    Stage 2      │  capacity: 50,000   throughput: 300/s
│ Validation Room │  Deduplicates, validates requests
└────────┬────────┘
         │ 300/s
         ▼
┌─────────────────┐
│    Stage 3      │  capacity: 20,000   throughput: 100/s
│  Pre-Booking    │  Final controlled buffer
└────────┬────────┘
         │ 100/s
         ▼
┌─────────────────┐
│ Booking Engine  │  asyncio.Lock — atomic ticket counter
│  1,000 Tickets  │  First 1,000 → BOOKED | Rest → SOLD OUT
└─────────────────┘
         │
         ▼
    WebSocket Push  (real-time updates to users + admin)
```

---

## 🚀 Quick Start

### Prerequisites
- Python 3.11+
- pip

### Run (Windows)
```batch
start.bat
```

### Run (Manual)
```bash
pip install -r requirements.txt
cd backend
uvicorn server:app --host 0.0.0.0 --port 8000 --reload
```

### Access
| URL | Description |
|-----|-------------|
| http://localhost:8000 | **User Booking App** |
| http://localhost:8000/admin | **Admin Dashboard** |
| http://localhost:8000/docs | **API Documentation** |

---

## 📁 Project Structure

```
Project_tcg/
├── backend/
│   ├── queue_engine.py   # Core FIFO pipeline + Kafka topic simulator
│   ├── server.py         # FastAPI app (REST + WebSocket)
│   └── simulator.py      # Load simulator (standalone script)
├── frontend/
│   ├── user/
│   │   ├── index.html    # User booking app
│   │   ├── app.js        # Session management, WebSocket, UI
│   │   └── style.css     # Dark glassmorphism design
│   └── admin/
│       ├── index.html    # Admin dashboard
│       ├── dashboard.js  # Live charts, stats, simulator controls
│       └── style.css     # Admin panel design
├── scripts/
├── requirements.txt
├── start.bat
└── README.md
```

---

## 🔌 API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/join` | User enters queue (assigns FIFO position) |
| `GET`  | `/api/status?session_id=` | Poll user queue status |
| `GET`  | `/api/stats` | System-wide stats |
| `GET`  | `/api/bookings` | Recent booking log |
| `POST` | `/api/simulate?count=50000` | Trigger load simulation |
| `POST` | `/api/reset` | Full system reset |
| `WS`   | `/ws/user/{session_id}` | Per-user real-time updates |
| `WS`   | `/ws/admin` | Admin broadcast channel |

---

## ⚙️ Core Design Decisions

### Why No Real Kafka?
The system uses `KafkaTopicSimulator` — an `asyncio.Lock`-protected `collections.deque` — that mirrors Kafka's FIFO semantics without the infrastructure overhead. For production scale, replace with Apache Kafka + aiokafka consumers.

### Concurrency Safety
- **No race conditions**: `asyncio.Lock` in `TicketBookingEngine.attempt_booking()` ensures atomic ticket assignment
- **No overselling**: tickets counter decremented inside the lock before returning
- **No queue jumping**: `deque.popleft()` preserves strict insertion order

### FIFO Guarantee
1. Global position assigned atomically (`asyncio.Lock` + monotonic counter)
2. Position never changes — it's immutable from arrival
3. All stage transitions use `deque.popleft()` — O(1), order-preserving
4. Booking engine processes batch in deque order

### Throughput Cascade (Back-Pressure)
```
Incoming → Stage1 → Stage2 → Stage3 → Booking
 ∞/s       500/s    300/s    100/s    atomic
```
Each stage is slower than the previous, creating a natural funnel that protects the booking engine from overload.

---

## 🔒 Constraints Met

- ✅ No payment integration
- ✅ No database (pure in-memory)
- ✅ No authentication
- ✅ No VIP / bias logic
- ✅ One ticket per session
- ✅ 50,000+ concurrent arrivals supported

---

## 🧪 Running the Load Simulator

**Via Admin Dashboard** (recommended):
1. Open http://localhost:8000/admin
2. Go to **Simulator** tab
3. Set user count (default: 50,000)
4. Click **Launch Simulation**
5. Watch queue depths update live in **Overview** and **Queue Stages**

**Via CLI:**
```bash
cd backend
python simulator.py 50000    # 50,000 users
python simulator.py 10000    # 10,000 users
```
