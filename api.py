import uuid
import asyncio
from typing import Any, Dict, List, Optional, Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, AnyHttpUrl
from sqlalchemy.orm import Session

from storage import (
    engine, RequestRow, now,
    _safe_json_dump, row_to_view, list_recent_requests,
)
from services import (
    MAX_BODY_VALUE, job_queue, Job,
    validate_callback_url, do_work,
)

router = APIRouter()

class WorkInput(BaseModel):
    value: int = Field(..., ge=0, le=MAX_BODY_VALUE)

class AsyncInput(WorkInput):
    callback_url: AnyHttpUrl

class SyncResponse(BaseModel):
    id: str
    result: Dict[str, Any]
    latency_ms: float

class AsyncAck(BaseModel):
    id: str
    status: str

class RequestView(BaseModel):
    id: str
    mode: Literal["sync", "async"]
    status: str
    created_at: float
    updated_at: float
    payload: Dict[str, Any]
    result: Optional[Dict[str, Any]] = None
    callback_url: Optional[str] = None
    callback_attempts: int
    last_error: Optional[str] = None
    work_started_at: Optional[float] = None
    work_completed_at: Optional[float] = None
    callback_first_attempt_at: Optional[float] = None
    callback_succeeded_at: Optional[float] = None
    callback_failed_at: Optional[float] = None

@router.get("/healthz")
def healthz():
    return {"status": "ok", "queue_depth": job_queue.qsize()}

@router.post("/sync", response_model=SyncResponse)
def sync_endpoint(payload: WorkInput):
    start = now()
    result = do_work(payload.value)
    req_id = str(uuid.uuid4())
    row = RequestRow(
        id=req_id,
        mode="sync",
        status="COMPLETED",
        created_at=start,
        updated_at=now(),
        payload_json=_safe_json_dump(payload.model_dump()),
        result_json=_safe_json_dump(result),
        work_started_at=start,
        work_completed_at=now(),
    )
    with Session(engine) as s:
        s.add(row)
        s.commit()
    latency_ms = (now() - start) * 1000
    return {"id": req_id, "result": result, "latency_ms": latency_ms}

@router.post("/async", response_model=AsyncAck, status_code=202)
async def async_endpoint(body: AsyncInput):
    validate_callback_url(str(body.callback_url))
    req_id = str(uuid.uuid4())
    t = now()
    row = RequestRow(
        id=req_id,
        mode="async",
        status="RECEIVED",
        created_at=t,
        updated_at=t,
        payload_json=_safe_json_dump({"value": body.value}),
        result_json=None,
        callback_url=str(body.callback_url),
        callback_attempts=0,
    )
    with Session(engine) as s:
        s.add(row)
        s.commit()
    try:
        job_queue.put_nowait(Job(request_id=req_id))
    except asyncio.QueueFull:
        with Session(engine) as s:
            row = s.get(RequestRow, req_id)
            row.status = "FAILED_QUEUE_FULL"
            row.updated_at = now()
            row.last_error = "queue full"
            s.commit()
        raise HTTPException(status_code=503, detail="server busy; try again")
    return {"id": req_id, "status": "accepted"}

@router.get("/requests", response_model=List[RequestView])
def list_requests(
    mode: Optional[Literal["sync", "async"]] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
):
    rows = list_recent_requests(limit)
    if mode:
        rows = [r for r in rows if r.mode == mode]
    return [RequestView(**row_to_view(r)) for r in rows]

@router.get("/requests/{req_id}", response_model=RequestView)
def get_request(req_id: str):
    with Session(engine) as s:
        row = s.get(RequestRow, req_id)
    if not row:
        raise HTTPException(status_code=404, detail="not found")
    return RequestView(**row_to_view(row))