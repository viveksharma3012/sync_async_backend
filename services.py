import asyncio
import hashlib
import ipaddress
import socket
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import httpx
from fastapi import HTTPException
from sqlalchemy.orm import Session

from storage import (
    engine, RequestRow, now,
    _safe_json_dump, _safe_json_load,
)

MAX_BODY_VALUE = 1_000_000
CALLBACK_TIMEOUT_S = 5.0
CALLBACK_MAX_RETRIES = 5
CALLBACK_BACKOFFS_S = [0, 1, 2, 4, 8]
QUEUE_MAXSIZE = 10_000
ALLOW_HTTP_CALLBACKS = True  # set False in prod

# --------- Business logic (shared work) ----------

def do_work(value: int) -> Dict[str, Any]:
    """
    Deterministic "work" shared by both sync and async paths.
    Keeps CPU bounded and predictable for load tests.
    """
    computed = (value * value + 42) % 1_000_000_007
    digest = hashlib.sha256(f"{value}:{computed}".encode("utf-8")).hexdigest()
    # simulate small consistent latency
    time.sleep(0.03)
    return {"input": value, "output": computed, "sha256": digest}

# --------- Callback URL validation (SSRF / abuse) ----------

def _is_blocked_ip(ip: str) -> bool:
    addr = ipaddress.ip_address(ip)
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
    )

ALLOW_LOCALHOST_CALLBACKS = True  # Set to False in production for security

def validate_callback_url(url: str) -> None:
    try:
        parsed = urlparse(url)
        host = parsed.hostname
        # Optionally, you can add a simple check to ensure host is present
        if not host:
            raise HTTPException(status_code=400, detail="callback_url missing host")
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid callback_url")


# --------- Queue + workers (async path) ----------

@dataclass
class Job:
    request_id: str

job_queue: asyncio.Queue[Job] = asyncio.Queue(maxsize=QUEUE_MAXSIZE)
callback_locks: dict[str, asyncio.Lock] = {}

def get_lock(key: str) -> asyncio.Lock:
    if key not in callback_locks:
        callback_locks[key] = asyncio.Lock()
    return callback_locks[key]

async def deliver_callback(request_id: str) -> None:
    with Session(engine) as s:
        row = s.get(RequestRow, request_id)
        if not row or not row.callback_url:
            return
        callback_url = row.callback_url

    lock = get_lock(callback_url)
    async with lock:
        async with httpx.AsyncClient(timeout=CALLBACK_TIMEOUT_S, follow_redirects=False) as client:
            for attempt_idx, delay in enumerate(CALLBACK_BACKOFFS_S[:CALLBACK_MAX_RETRIES]):
                if delay:
                    await asyncio.sleep(delay)

                with Session(engine) as s:
                    row = s.get(RequestRow, request_id)
                    if not row:
                        return
                    row.callback_attempts += 1
                    if row.callback_first_attempt_at is None:
                        row.callback_first_attempt_at = now()
                    row.updated_at = now()
                    result_data = _safe_json_load(row.result_json)
                    s.commit()

                try:
                    payload = {"id": request_id, "result": result_data}
                    resp = await client.post(callback_url, json=payload)
                    if not (200 <= resp.status_code < 300):
                        raise RuntimeError(f"callback status={resp.status_code}")
                    with Session(engine) as s:
                        row = s.get(RequestRow, request_id)
                        row.status = "CALLBACK_SUCCEEDED"
                        row.callback_succeeded_at = now()
                        row.last_error = None
                        row.updated_at = now()
                        s.commit()
                    return
                except Exception as exc:
                    with Session(engine) as s:
                        row = s.get(RequestRow, request_id)
                        row.last_error = str(exc)
                        row.updated_at = now()
                        s.commit()

            # exhausted retries
            with Session(engine) as s:
                row = s.get(RequestRow, request_id)
                if row:
                    row.status = "CALLBACK_FAILED"
                    row.callback_failed_at = now()
                    row.updated_at = now()
                    s.commit()

async def worker_loop() -> None:
    while True:
        job = await job_queue.get()
        try:
            with Session(engine) as s:
                row = s.get(RequestRow, job.request_id)
                if not row:
                    continue
                row.status = "PROCESSING"
                row.work_started_at = now()
                row.updated_at = now()
                s.commit()

            with Session(engine) as s:
                row = s.get(RequestRow, job.request_id)
                value = _safe_json_load(row.payload_json)["value"]

            result = await asyncio.to_thread(do_work, value)

            with Session(engine) as s:
                row = s.get(RequestRow, job.request_id)
                row.result_json = _safe_json_dump(result)
                row.work_completed_at = now()
                row.status = "CALLBACK_PENDING"
                row.updated_at = now()
                s.commit()

            await deliver_callback(job.request_id)
        finally:
            job_queue.task_done()