"""
Load Simulator — Golden Pass FIFO Booking System
=================================================
Standalone script that generates 50,000 concurrent user arrivals.
Can be run independently OR triggered via the Admin Dashboard.

Usage:
    python simulator.py              # 50,000 users (default)
    python simulator.py 10000        # 10,000 users
    python simulator.py 1000 500 5   # 1000 users, 500 concurrency, 5ms delay

Architecture Note:
    - Sends HTTP POST /api/join in async batches
    - Each user gets a unique session_id (UUID4)
    - Batches simulate simultaneous clicks within a 50ms window
    - Uses httpx.AsyncClient with connection pooling for efficiency
"""

import asyncio
import httpx
import time
import uuid
import sys
import json
from dataclasses import dataclass
from typing import Optional


BASE_URL = "http://localhost:8000"


@dataclass
class SimResult:
    session_id: str
    success: bool
    status_code: int
    response_ms: float
    error: Optional[str] = None


async def join_queue(client: httpx.AsyncClient, session_id: str) -> SimResult:
    """Send a single user join request."""
    start = time.monotonic()
    try:
        resp = await client.post(
            f"{BASE_URL}/api/join",
            params={"session_id": session_id},
            timeout=10.0,
        )
        elapsed = (time.monotonic() - start) * 1000
        return SimResult(
            session_id=session_id,
            success=resp.status_code == 200,
            status_code=resp.status_code,
            response_ms=round(elapsed, 2),
        )
    except Exception as e:
        elapsed = (time.monotonic() - start) * 1000
        return SimResult(
            session_id=session_id,
            success=False,
            status_code=0,
            response_ms=round(elapsed, 2),
            error=str(e),
        )


async def run_simulation(
    total_users: int = 50_000,
    concurrency: int = 1000,
    burst_delay_ms: int = 10,
):
    """
    Simulate a massive concurrent ticket booking traffic spike.

    Args:
        total_users:     Total number of virtual users
        concurrency:     Simultaneous connections per wave
        burst_delay_ms:  Delay between waves (ms) — simulates near-simultaneous clicks
    """
    print(f"\n{'='*65}")
    print(f"  GOLDEN PASS — MULTI-STAGE FIFO BOOKING SYSTEM")
    print(f"  Load Simulator")
    print(f"{'='*65}")
    print(f"  Total Users  : {total_users:>10,}")
    print(f"  Concurrency  : {concurrency:>10,} users/wave")
    print(f"  Burst Delay  : {burst_delay_ms:>10}ms between waves")
    print(f"  Target URL   : {BASE_URL}")
    print(f"{'='*65}\n")

    session_ids = [str(uuid.uuid4()) for _ in range(total_users)]
    results: list[SimResult] = []

    sim_start = time.monotonic()

    limits = httpx.Limits(max_connections=500, max_keepalive_connections=200)
    async with httpx.AsyncClient(limits=limits) as client:
        for wave_start in range(0, total_users, concurrency):
            wave_ids = session_ids[wave_start: wave_start + concurrency]
            wave_num = wave_start // concurrency + 1
            total_waves = (total_users + concurrency - 1) // concurrency

            tasks = [join_queue(client, sid) for sid in wave_ids]
            wave_results = await asyncio.gather(*tasks)
            results.extend(wave_results)

            successes = sum(1 for r in wave_results if r.success)
            avg_ms = sum(r.response_ms for r in wave_results) / len(wave_results)
            elapsed = time.monotonic() - sim_start

            print(
                f"  Wave {wave_num:4d}/{total_waves} | "
                f"Users: {wave_start + len(wave_ids):7,}/{total_users:,} | "
                f"✓ {successes:4d}/{len(wave_ids)} | "
                f"Avg: {avg_ms:6.1f}ms | "
                f"Elapsed: {elapsed:5.1f}s"
            )

            if burst_delay_ms > 0:
                await asyncio.sleep(burst_delay_ms / 1000)

    # ── Summary ──────────────────────────────────────────────────────────────
    total_elapsed = time.monotonic() - sim_start
    successes = sum(1 for r in results if r.success)
    failures = len(results) - successes
    avg_ms = sum(r.response_ms for r in results) / len(results)
    max_ms = max(r.response_ms for r in results)
    p95_ms = sorted(r.response_ms for r in results)[int(len(results) * 0.95)]
    p99_ms = sorted(r.response_ms for r in results)[int(len(results) * 0.99)]

    print(f"\n{'='*65}")
    print(f"  SIMULATION COMPLETE")
    print(f"{'='*65}")
    print(f"  Total Time     : {total_elapsed:.2f}s")
    print(f"  Throughput     : {total_users / total_elapsed:,.0f} req/s")
    print(f"  Successes      : {successes:,} ({successes/len(results)*100:.1f}%)")
    print(f"  Failures       : {failures:,}")
    print(f"  Avg Latency    : {avg_ms:.1f}ms")
    print(f"  P95 Latency    : {p95_ms:.1f}ms")
    print(f"  P99 Latency    : {p99_ms:.1f}ms")
    print(f"  Max Latency    : {max_ms:.1f}ms")
    print(f"{'='*65}")
    print(f"\n  → Open Admin Dashboard: http://localhost:8000/admin")
    print(f"  → Open User App:        http://localhost:8000/\n")

    return results


if __name__ == "__main__":
    users = int(sys.argv[1]) if len(sys.argv) > 1 else 50_000
    concurrency = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
    delay_ms = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    asyncio.run(run_simulation(
        total_users=users,
        concurrency=concurrency,
        burst_delay_ms=delay_ms,
    ))
