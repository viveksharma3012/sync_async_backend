# loadgen.py
import asyncio
import time
import random
from typing import List, Dict

import httpx
from fastapi import FastAPI
import uvicorn

API_BASE = "http://localhost:8000"
CALLBACK_HOST = "0.0.0.0"
CALLBACK_PORT = 9001
CALLBACK_URL = f"http://127.0.0.1:{CALLBACK_PORT}/callback"

# Callback receiver
cb_app = FastAPI()
received: Dict[str, float] = {}  # id -> received_time

@cb_app.post("/callback")
async def callback(body: dict):
    received[body["id"]] = time.time()
    return {"ok": True}

def pct(sorted_vals: List[float], p: float) -> float:
    if not sorted_vals:
        return float("nan")
    idx = int(p * (len(sorted_vals) - 1))
    return sorted_vals[idx]

def summarize_ms(vals: List[float]) -> dict:
    s = sorted(vals)
    return {"p50": pct(s, 0.50), "p95": pct(s, 0.95), "p99": pct(s, 0.99)}

async def start_callback_server():
    config = uvicorn.Config(cb_app, host=CALLBACK_HOST, port=CALLBACK_PORT, log_level="warning")
    server = uvicorn.Server(config)
    await server.serve()

async def run_sync(client: httpx.AsyncClient, n: int, concurrency: int) -> List[float]:
    sem = asyncio.Semaphore(concurrency)
    lat_ms: List[float] = []
    ok = 0
    fail = 0

    async def one():
        nonlocal ok, fail
        async with sem:
            v = random.randint(1, 50_000)
            t0 = time.time()
            try:
                r = await client.post(f"{API_BASE}/sync", json={"value": v})
                r.raise_for_status()
                ok += 1
                lat_ms.append((time.time() - t0) * 1000)
            except Exception:
                fail += 1

    await asyncio.gather(*(one() for _ in range(n)))
    print(f"[sync] sent={n} ok={ok} fail={fail} latency_ms={summarize_ms(lat_ms)}")
    return lat_ms

async def run_async(client: httpx.AsyncClient, n: int, concurrency: int) -> List[float]:
    sem = asyncio.Semaphore(concurrency)
    ids: List[str] = []
    sent_at: Dict[str, float] = {}
    ok = 0
    fail = 0

    async def one():
        nonlocal ok, fail
        async with sem:
            v = random.randint(1, 50_000)
            try:
                t0 = time.time()
                r = await client.post(f"{API_BASE}/async", json={"value": v, "callback_url": CALLBACK_URL})
                r.raise_for_status()
                req_id = r.json()["id"]
                ids.append(req_id)
                sent_at[req_id] = t0
                ok += 1
            except Exception:
                fail += 1

    await asyncio.gather(*(one() for _ in range(n)))
    print(f"[async] sent={n} ok={ok} fail={fail} waiting_for_callbacks...")

    # wait for callbacks
    deadline = time.time() + 60
    while time.time() < deadline and len(received) < len(ids):
        await asyncio.sleep(0.05)

    ttc_ms: List[float] = []
    missed = 0
    for req_id in ids:
        if req_id in received:
            ttc_ms.append((received[req_id] - sent_at[req_id]) * 1000)
        else:
            missed += 1

    # Show time-to-callback stats (no percentiles)
    if ttc_ms:
        avg_ttc = sum(ttc_ms) / len(ttc_ms)
        min_ttc = min(ttc_ms)
        max_ttc = max(ttc_ms)
        print(f"[async] callbacks_received={len(ttc_ms)}/{len(ids)} missed={missed} avg_ttc_ms={avg_ttc:.2f} min_ttc_ms={min_ttc:.2f} max_ttc_ms={max_ttc:.2f}")
    else:
        print(f"[async] callbacks_received={len(ttc_ms)}/{len(ids)} missed={missed} (no callbacks received)")
    
    return ttc_ms

async def main():
    cb_task = asyncio.create_task(start_callback_server())
    await asyncio.sleep(0.3)  # give callback server time

    async with httpx.AsyncClient(timeout=10.0) as client:
        await run_sync(client, n=100, concurrency=50)
        await run_async(client, n=100, concurrency=50)

    cb_task.cancel()

if __name__ == "__main__":
    asyncio.run(main())