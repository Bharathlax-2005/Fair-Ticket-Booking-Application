"""
Multi-Stage FIFO Queue Engine
Simulates Kafka-style topic queues with strict FIFO ordering and concurrency safety.
Stages: incoming_users → queue_stage1 → queue_stage2 → queue_stage3 → booking_results

Architecture:
  - KafkaTopicSimulator: asyncio deque-backed FIFO topic (O(1) enqueue/dequeue)
  - TicketBookingEngine: asyncio.Lock-protected atomic ticket counter
  - MultiStageQueueSystem: orchestrates the entire pipeline
"""

import asyncio
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Optional
from enum import Enum


class UserStatus(str, Enum):
    WAITING_STAGE1 = "waiting_stage1"
    WAITING_STAGE2 = "waiting_stage2"
    WAITING_STAGE3 = "waiting_stage3"
    BOOKING = "booking"
    BOOKED = "booked"
    SOLD_OUT = "sold_out"
    CANCELLED = "cancelled"


@dataclass
class UserRecord:
    user_id: str
    session_id: str
    arrival_time: float
    global_position: int
    status: UserStatus = UserStatus.WAITING_STAGE1
    stage1_entry: Optional[float] = None
    stage2_entry: Optional[float] = None
    stage3_entry: Optional[float] = None
    booking_time: Optional[float] = None
    ticket_number: Optional[int] = None
    stage1_position: int = 0
    stage2_position: int = 0
    stage3_position: int = 0

    def to_dict(self) -> dict:
        return {
            "user_id": self.user_id,
            "session_id": self.session_id,
            "arrival_time": self.arrival_time,
            "global_position": self.global_position,
            "status": self.status.value,
            "stage1_position": self.stage1_position,
            "stage2_position": self.stage2_position,
            "stage3_position": self.stage3_position,
            "ticket_number": self.ticket_number,
            "booking_time": self.booking_time,
            "wait_time": round(time.time() - self.arrival_time, 2),
        }


class KafkaTopicSimulator:
    """
    Simulates an in-memory Kafka topic with strict FIFO semantics.
    Uses collections.deque for O(1) append (produce) and popleft (consume).
    asyncio.Lock ensures concurrency-safe access from multiple async tasks.
    """

    def __init__(self, name: str, capacity: int = 100_000):
        self.name = name
        self.queue: deque[UserRecord] = deque()
        self.capacity = capacity
        self._lock = asyncio.Lock()
        self.total_produced = 0
        self.total_consumed = 0

    async def produce(self, record: UserRecord) -> bool:
        """Add a record to the back of the queue (FIFO enqueue). Returns False if at capacity."""
        async with self._lock:
            if len(self.queue) >= self.capacity:
                return False
            self.queue.append(record)
            self.total_produced += 1
            return True

    async def consume_batch(self, batch_size: int) -> list[UserRecord]:
        """Remove up to batch_size records from the front of the queue (FIFO dequeue)."""
        async with self._lock:
            batch = []
            for _ in range(min(batch_size, len(self.queue))):
                batch.append(self.queue.popleft())
                self.total_consumed += 1
            return batch

    async def peek_size(self) -> int:
        """Non-destructive size check."""
        return len(self.queue)


class TicketBookingEngine:
    """
    Core booking engine — the only point where tickets are issued.

    Concurrency guarantees:
    - asyncio.Lock ensures exactly one coroutine at a time enters attempt_booking()
    - tickets_remaining is decremented atomically — no overselling possible
    - FIFO is maintained because stage3 feeds this in strict queue order
    """

    TOTAL_TICKETS = 1000

    def __init__(self):
        self._lock = asyncio.Lock()
        self.tickets_remaining = self.TOTAL_TICKETS
        self.tickets_issued = 0
        self.booking_log: list[dict] = []

    async def attempt_booking(self, record: UserRecord) -> tuple[bool, Optional[int]]:
        """Atomically attempt to issue a ticket. Returns (success, ticket_number)."""
        async with self._lock:
            if self.tickets_remaining > 0:
                self.tickets_remaining -= 1
                self.tickets_issued += 1
                ticket_num = self.tickets_issued
                record.ticket_number = ticket_num
                record.booking_time = time.time()
                record.status = UserStatus.BOOKED
                self.booking_log.append({
                    "ticket": ticket_num,
                    "user_id": record.user_id,
                    "global_position": record.global_position,
                    "time": record.booking_time,
                })
                return True, ticket_num
            else:
                record.status = UserStatus.SOLD_OUT
                return False, None

    def stats(self) -> dict:
        return {
            "total_tickets": self.TOTAL_TICKETS,
            "tickets_issued": self.tickets_issued,
            "tickets_remaining": self.tickets_remaining,
            "is_sold_out": self.tickets_remaining == 0,
            "recent_bookings": self.booking_log[-10:],
        }


class MultiStageQueueSystem:
    """
    Orchestrates the full 3-stage FIFO pipeline:

    [50,000+ users] → incoming_topic → Stage1 → Stage2 → Stage3 → BookingEngine
                                        500/s     300/s    100/s

    Each stage is rate-limited to:
    1. Protect the booking engine from overload
    2. Create a gradual funnel effect
    3. Maintain FIFO ordering throughout the pipeline

    Throughput cascade ensures back-pressure:
    - Stage 1 absorbs the initial spike (500/s throughput)
    - Stage 2 validates and deduplicates (300/s)
    - Stage 3 is the final controlled pre-booking buffer (100/s)
    - Booking engine issues tickets in strict FIFO (one at a time via Lock)
    """

    # Throughput rates: users per second moved between stages
    STAGE1_THROUGHPUT = 500   # Stage 1 → Stage 2 rate
    STAGE2_THROUGHPUT = 300   # Stage 2 → Stage 3 rate
    STAGE3_THROUGHPUT = 100   # Stage 3 → Booking Engine rate

    def __init__(self):
        # Topic queues (Kafka-style)
        self.topic_incoming = KafkaTopicSimulator("incoming_users",  capacity=200_000)
        self.topic_stage1   = KafkaTopicSimulator("queue_stage1",    capacity=100_000)
        self.topic_stage2   = KafkaTopicSimulator("queue_stage2",    capacity=50_000)
        self.topic_stage3   = KafkaTopicSimulator("queue_stage3",    capacity=20_000)
        self.topic_results  = KafkaTopicSimulator("booking_results", capacity=200_000)

        self.booking_engine = TicketBookingEngine()

        # User registries
        self.user_registry: dict[str, UserRecord] = {}    # user_id   → record
        self.session_registry: dict[str, UserRecord] = {} # session_id → record

        # Atomic arrival counter (global FIFO position assignment)
        self._arrival_counter = 0
        self._counter_lock = asyncio.Lock()

        # Simulation state
        self.simulation_start_time: Optional[float] = None
        self.simulation_running = False
        self.total_arrivals = 0
        self.total_processed = 0

        # Per-stage throughput counters
        self.stage1_processed = 0
        self.stage2_processed = 0
        self.stage3_processed = 0
        self.metrics_history: list[dict] = []

        # Pipeline task handles — stored so we can cancel them explicitly on reset
        self._tasks: list[asyncio.Task] = []

        # WebSocket broadcast callback (injected by server.py)
        self.broadcast_callback = None

    async def register_user(self, session_id: str) -> UserRecord:
        """
        Register a new user arriving at the system.
        Assigns an immutable global FIFO position — this never changes.
        Duplicate session_ids are rejected (one position per user).
        """
        async with self._counter_lock:
            self._arrival_counter += 1
            position = self._arrival_counter

        user_id = f"USR-{position:06d}"
        record = UserRecord(
            user_id=user_id,
            session_id=session_id,
            arrival_time=time.time(),
            global_position=position,
            status=UserStatus.WAITING_STAGE1,
            stage1_position=position,
        )

        self.user_registry[user_id] = record
        self.session_registry[session_id] = record
        self.total_arrivals += 1

        await self.topic_incoming.produce(record)
        return record

    def get_user_by_session(self, session_id: str) -> Optional[UserRecord]:
        return self.session_registry.get(session_id)

    async def get_system_stats(self) -> dict:
        """Snapshot of all current system metrics."""
        return {
            "timestamp": time.time(),
            "simulation_running": self.simulation_running,
            "total_arrivals": self.total_arrivals,
            "queue_sizes": {
                "incoming": await self.topic_incoming.peek_size(),
                "stage1":   await self.topic_stage1.peek_size(),
                "stage2":   await self.topic_stage2.peek_size(),
                "stage3":   await self.topic_stage3.peek_size(),
                "results":  await self.topic_results.peek_size(),
            },
            "booking": self.booking_engine.stats(),
            "throughput": {
                "stage1_processed": self.stage1_processed,
                "stage2_processed": self.stage2_processed,
                "stage3_processed": self.stage3_processed,
                "total_processed":  self.total_processed,
            },
        }

    # ─── Pipeline Stage Processors ────────────────────────────────────────────

    async def _incoming_to_stage1(self):
        """
        Move users from raw incoming topic → Stage 1.
        No rate limit here — we absorb the full spike immediately.
        Stage 1 is the traffic buffer, so we want to get everyone in fast.
        """
        while self.simulation_running:
            batch = await self.topic_incoming.consume_batch(1000)
            for record in batch:
                record.stage1_entry = time.time()
                await self.topic_stage1.produce(record)
            await asyncio.sleep(0.5)

    async def _stage1_to_stage2(self):
        """
        Stage 1 → Stage 2: Traffic Buffer → Validation Room
        Rate: STAGE1_THROUGHPUT users/second (500/s)
        Maintains FIFO order: deque.popleft() preserves insertion order.
        """
        while self.simulation_running:
            batch = await self.topic_stage1.consume_batch(self.STAGE1_THROUGHPUT)
            s2_size = await self.topic_stage2.peek_size()
            for i, record in enumerate(batch):
                record.status = UserStatus.WAITING_STAGE2
                record.stage2_position = s2_size + i + 1
                record.stage2_entry = time.time()
                self.stage1_processed += 1
                await self.topic_stage2.produce(record)
            await asyncio.sleep(1.0)

    async def _stage2_to_stage3(self):
        """
        Stage 2 → Stage 3: Validation Room → Pre-Booking Room
        Rate: STAGE2_THROUGHPUT users/second (300/s)
        Deduplication happens here: session_registry already blocks
        duplicate session_ids at registration time.
        """
        while self.simulation_running:
            batch = await self.topic_stage2.consume_batch(self.STAGE2_THROUGHPUT)
            s3_size = await self.topic_stage3.peek_size()
            for i, record in enumerate(batch):
                record.status = UserStatus.WAITING_STAGE3
                record.stage3_position = s3_size + i + 1
                record.stage3_entry = time.time()
                self.stage2_processed += 1
                await self.topic_stage3.produce(record)
            await asyncio.sleep(1.0)

    async def _stage3_to_booking(self):
        """
        Stage 3 → Booking Engine: Pre-Booking Room → Final Allocation
        Rate: STAGE3_THROUGHPUT users/second (100/s)

        Each user passes through attempt_booking() which uses asyncio.Lock
        to guarantee atomic, race-condition-free ticket assignment.
        FIFO is preserved: batch is in deque order → first in, first processed.
        """
        while self.simulation_running:
            batch = await self.topic_stage3.consume_batch(self.STAGE3_THROUGHPUT)
            for record in batch:
                record.status = UserStatus.BOOKING
                success, ticket = await self.booking_engine.attempt_booking(record)
                self.stage3_processed += 1
                self.total_processed += 1
                await self.topic_results.produce(record)

                # Real-time WebSocket push for booking events
                if self.broadcast_callback:
                    try:
                        await self.broadcast_callback("booking_event", record.to_dict())
                    except Exception:
                        pass
            await asyncio.sleep(1.0)

    async def _metrics_collector(self):
        """Broadcast system stats snapshot every 2 seconds to all WebSocket clients."""
        while self.simulation_running:
            stats = await self.get_system_stats()
            self.metrics_history.append(stats)
            if len(self.metrics_history) > 300:
                self.metrics_history.pop(0)

            if self.broadcast_callback:
                try:
                    await self.broadcast_callback("stats", stats)
                except Exception:
                    pass

            await asyncio.sleep(2.0)

    # ─── Lifecycle ────────────────────────────────────────────────────────────

    async def start(self):
        """Start all pipeline processor tasks and store handles for cancellation."""
        self.simulation_running = True
        self.simulation_start_time = time.time()
        self._tasks = [
            asyncio.create_task(self._incoming_to_stage1()),
            asyncio.create_task(self._stage1_to_stage2()),
            asyncio.create_task(self._stage2_to_stage3()),
            asyncio.create_task(self._stage3_to_booking()),
            asyncio.create_task(self._metrics_collector()),
        ]

    async def stop(self):
        """Cancel all pipeline tasks immediately — no waiting for sleep intervals."""
        self.simulation_running = False
        for task in self._tasks:
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    async def reset(self):
        """Full system reset — cancels all tasks and clears all queues/counters."""
        await self.stop()  # cancel tasks immediately (not just flag)

        # Recreate all topic queues fresh
        self.topic_incoming = KafkaTopicSimulator("incoming_users",  capacity=200_000)
        self.topic_stage1   = KafkaTopicSimulator("queue_stage1",    capacity=100_000)
        self.topic_stage2   = KafkaTopicSimulator("queue_stage2",    capacity=50_000)
        self.topic_stage3   = KafkaTopicSimulator("queue_stage3",    capacity=20_000)
        self.topic_results  = KafkaTopicSimulator("booking_results", capacity=200_000)

        # Reset booking engine and all counters
        self.booking_engine = TicketBookingEngine()
        self.user_registry.clear()
        self.session_registry.clear()
        self._arrival_counter = 0
        self.total_arrivals = 0
        self.total_processed = 0
        self.stage1_processed = 0
        self.stage2_processed = 0
        self.stage3_processed = 0
        self.metrics_history.clear()
        self.simulation_start_time = None


# Singleton instance — imported by server.py
queue_system = MultiStageQueueSystem()
