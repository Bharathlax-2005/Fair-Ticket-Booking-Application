"""
FastAPI Server — Multi-Stage FIFO Ticket Booking System
========================================================
Exposes REST + WebSocket endpoints for:
  - User App (booking interface)
  - Admin Dashboard (real-time monitoring + simulator)

Endpoints:
  POST /api/join          - User enters queue
  GET  /api/status        - Poll user status
  GET  /api/stats         - Admin system stats
  GET  /api/bookings      - Booking log
  POST /api/simulate      - Trigger load simulation
  POST /api/reset         - Full system reset
  WS   /ws/user/{session} - Per-user real-time updates
  WS   /ws/admin          - Admin broadcast channel
  GET  /                  - User App
  GET  /admin             - Admin Dashboard
"""

import asyncio
import json
import time
import uuid
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
import os

from queue_engine import queue_system, UserStatus


# ─────────────────────────────────────────────────────────────────────────────
#  WebSocket Connection Manager
# ─────────────────────────────────────────────────────────────────────────────

class ConnectionManager:
    """
    Manages all active WebSocket connections.
    - user_connections: per-session websockets for individual status updates
    - admin_connections: set of admin dashboard websockets (receive all events)
    """

    def __init__(self):
        self.user_connections: dict[str, WebSocket] = {}  # session_id → ws
        self.admin_connections: set[WebSocket] = set()

    async def connect_user(self, session_id: str, ws: WebSocket):
        await ws.accept()
        self.user_connections[session_id] = ws

    async def connect_admin(self, ws: WebSocket):
        await ws.accept()
        self.admin_connections.add(ws)

    def disconnect_user(self, session_id: str):
        self.user_connections.pop(session_id, None)

    def disconnect_admin(self, ws: WebSocket):
        self.admin_connections.discard(ws)

    async def send_to_user(self, session_id: str, data: dict):
        ws = self.user_connections.get(session_id)
        if ws:
            try:
                await ws.send_text(json.dumps(data))
            except Exception:
                self.disconnect_user(session_id)

    async def broadcast_all(self, event: str, payload: dict):
        """
        Broadcast to all admin connections.
        For booking_event: also push to the specific user's connection.
        """
        msg = json.dumps({"event": event, "data": payload})

        # Admin broadcast
        dead = set()
        for ws in self.admin_connections:
            try:
                await ws.send_text(msg)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.admin_connections.discard(ws)

        # Per-user push for booking results
        if event == "booking_event":
            session_id = payload.get("session_id")
            if session_id:
                user_ws = self.user_connections.get(session_id)
                if user_ws:
                    try:
                        await user_ws.send_text(msg)
                    except Exception:
                        self.disconnect_user(session_id)


manager = ConnectionManager()


# ─────────────────────────────────────────────────────────────────────────────
#  Lifespan: Start queue pipeline on server startup
# ─────────────────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Wire the broadcast callback into the queue engine
    queue_system.broadcast_callback = manager.broadcast_all
    await queue_system.start()
    yield
    await queue_system.stop()


# ─────────────────────────────────────────────────────────────────────────────
#  FastAPI App
# ─────────────────────────────────────────────────────────────────────────────

app = FastAPI(
    title="Golden Pass — Multi-Stage FIFO Ticket Booking System",
    description="50,000 concurrent users | 1,000 tickets | Strict FIFO | No overselling",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

FRONTEND_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "frontend"))


# ─────────────────────────────────────────────────────────────────────────────
#  Background Task: Push user status updates every 2s
# ─────────────────────────────────────────────────────────────────────────────

async def push_user_statuses():
    """Periodically push queue position updates to all connected users."""
    while True:
        for session_id, ws in list(manager.user_connections.items()):
            record = queue_system.get_user_by_session(session_id)
            if record:
                try:
                    await ws.send_text(json.dumps({
                        "event": "status_update",
                        "data": record.to_dict()
                    }))
                except Exception:
                    manager.disconnect_user(session_id)
        await asyncio.sleep(2.0)


@app.on_event("startup")
async def start_background_tasks():
    asyncio.create_task(push_user_statuses())


# ─────────────────────────────────────────────────────────────────────────────
#  REST Endpoints
# ─────────────────────────────────────────────────────────────────────────────

@app.get("/api/health")
async def health():
    """Health check endpoint."""
    return {"status": "ok", "time": time.time(), "version": "1.0.0"}


@app.post("/api/join")
async def join_queue(session_id: Optional[str] = Query(default=None)):
    """
    User clicks 'Book Now' — enters the FIFO queue.

    - Generates session_id if not provided
    - Prevents duplicate joins (same session_id returns existing position)
    - Assigns immutable global FIFO position immediately
    - Returns current queue status
    """
    if not session_id:
        session_id = str(uuid.uuid4())

    # Deduplication: if session already exists, return current state
    existing = queue_system.get_user_by_session(session_id)
    if existing:
        return {
            "session_id": session_id,
            "user": existing.to_dict(),
            "rejoined": True,
            "message": "Already in queue — your position is preserved.",
        }

    record = await queue_system.register_user(session_id)
    return {
        "session_id": session_id,
        "user": record.to_dict(),
        "rejoined": False,
        "message": "You have joined the queue. Your FIFO position is locked. Stay on this page.",
    }


@app.get("/api/status")
async def get_status(session_id: str = Query(...)):
    """Poll current user status and queue position."""
    record = queue_system.get_user_by_session(session_id)
    if not record:
        raise HTTPException(status_code=404, detail="Session not found. You may need to rejoin.")
    return record.to_dict()


@app.get("/api/stats")
async def get_stats():
    """System-wide stats for admin dashboard and user landing page."""
    stats = await queue_system.get_system_stats()
    stats["metrics_history"] = queue_system.metrics_history[-60:]
    return stats


@app.post("/api/simulate")
async def trigger_simulation(count: int = Query(default=50000, ge=100, le=100000)):
    """
    Admin: trigger a wave of simulated users joining the queue.
    Processes in batches of 500 with 50ms delay = ~10,000 users/sec ingestion.
    This mimics 50,000 users clicking Book Now simultaneously.
    """
    async def _simulate(n: int):
        batch_size = 500
        delay_between_batches = 0.05  # 50ms → ~10k users/sec

        for start in range(0, n, batch_size):
            batch = min(batch_size, n - start)
            tasks = []
            for _ in range(batch):
                sid = str(uuid.uuid4())
                tasks.append(queue_system.register_user(sid))
            await asyncio.gather(*tasks)
            await asyncio.sleep(delay_between_batches)

    asyncio.create_task(_simulate(count))
    return {
        "message": f"Simulation started: {count:,} users arriving in waves of 500 every 50ms",
        "count": count,
        "estimated_ingestion_time_s": round(count / 10000, 1),
    }


@app.post("/api/reset")
async def reset_system():
    """Admin: full system reset — cancels all tasks, clears queues and tickets."""
    await queue_system.reset()
    await queue_system.start()
    queue_system.broadcast_callback = manager.broadcast_all

    # Immediately push zero-state stats to all connected admin WebSockets
    # so the dashboard updates RIGHT NOW without waiting for next 2s heartbeat
    zero_stats = await queue_system.get_system_stats()
    await manager.broadcast_all("stats", zero_stats)

    return {"message": "System reset complete. All queues cleared. 1,000 tickets restored."}


@app.get("/api/bookings")
async def get_bookings(limit: int = Query(default=100, ge=1, le=1000)):
    """Recent booking log in reverse chronological order (newest first)."""
    log = queue_system.booking_engine.booking_log[-limit:]
    return {
        "bookings": list(reversed(log)),
        "total": queue_system.booking_engine.tickets_issued,
    }


# ─────────────────────────────────────────────────────────────────────────────
#  WebSocket Endpoints
# ─────────────────────────────────────────────────────────────────────────────

@app.websocket("/ws/user/{session_id}")
async def user_websocket(websocket: WebSocket, session_id: str):
    """
    Per-user WebSocket — receives real-time position/status updates.
    Server pushes proactively every 2s via push_user_statuses().
    Booking result is pushed immediately when it happens.
    """
    await manager.connect_user(session_id, websocket)
    try:
        # Push immediate current state on connect
        record = queue_system.get_user_by_session(session_id)
        if record:
            await websocket.send_text(json.dumps({
                "event": "status_update",
                "data": record.to_dict()
            }))
        while True:
            # Keep alive — server pushes updates proactively
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=30)
            except asyncio.TimeoutError:
                await websocket.send_text(json.dumps({"event": "ping"}))
    except WebSocketDisconnect:
        manager.disconnect_user(session_id)


@app.websocket("/ws/admin")
async def admin_websocket(websocket: WebSocket):
    """
    Admin WebSocket — receives all events (stats snapshots + booking events).
    Stats pushed every 2s. Booking events pushed immediately on ticket issue.
    """
    await manager.connect_admin(websocket)
    # Send initial stats immediately on connect
    stats = await queue_system.get_system_stats()
    await websocket.send_text(json.dumps({"event": "stats", "data": stats}))
    try:
        while True:
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=30)
            except asyncio.TimeoutError:
                await websocket.send_text(json.dumps({"event": "ping"}))
    except WebSocketDisconnect:
        manager.disconnect_admin(websocket)


# ─────────────────────────────────────────────────────────────────────────────
#  Static File Serving — HTML pages + all assets (no-cache to prevent stale JS)
# ─────────────────────────────────────────────────────────────────────────────

from fastapi.responses import Response

NO_CACHE = {"Cache-Control": "no-cache, no-store, must-revalidate", "Pragma": "no-cache"}


def _f(path: str) -> FileResponse:
    return FileResponse(path, headers=NO_CACHE)


# ── User App ────────────────────────────────────────────────────────────────────────────
@app.get("/")
async def serve_user_app():
    return _f(os.path.join(FRONTEND_DIR, "user", "index.html"))

@app.get("/style.css")
async def user_css():
    return _f(os.path.join(FRONTEND_DIR, "user", "style.css"))

@app.get("/app.js")
async def user_js():
    return _f(os.path.join(FRONTEND_DIR, "user", "app.js"))


# ── Admin Dashboard ──────────────────────────────────────────────────────────────────
@app.get("/admin")
async def serve_admin_dashboard():
    return _f(os.path.join(FRONTEND_DIR, "admin", "index.html"))

@app.get("/admin/style.css")
async def admin_css():
    return _f(os.path.join(FRONTEND_DIR, "admin", "style.css"))

@app.get("/admin/dashboard.js")
async def admin_js():
    return _f(os.path.join(FRONTEND_DIR, "admin", "dashboard.js"))


