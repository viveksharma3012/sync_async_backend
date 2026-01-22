# storage.py
import time
from typing import Any, Dict, Optional

from sqlalchemy import create_engine, String, Integer, Float, Text, select, desc
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session

DB_URL = "sqlite:///./requests.db"

class Base(DeclarativeBase):
    pass

class RequestRow(Base):
    __tablename__ = "requests"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), index=True)  # sync|async
    status: Mapped[str] = mapped_column(String(32), index=True)

    created_at: Mapped[float] = mapped_column(Float, index=True)
    updated_at: Mapped[float] = mapped_column(Float, index=True)

    payload_json: Mapped[str] = mapped_column(Text)
    result_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    callback_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    callback_attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    work_started_at: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    work_completed_at: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    callback_first_attempt_at: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    callback_succeeded_at: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    callback_failed_at: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

engine = create_engine(DB_URL, future=True)
Base.metadata.create_all(engine)

def now() -> float:
    return time.time()

def _safe_json_dump(d: Dict[str, Any]) -> str:
    import json
    return json.dumps(d, separators=(",", ":"), sort_keys=True)

def _safe_json_load(s: Optional[str]) -> Optional[Dict[str, Any]]:
    if s is None:
        return None
    import json
    return json.loads(s)

def row_to_view(r: RequestRow) -> Dict[str, Any]:
    return {
        "id": r.id,
        "mode": r.mode,
        "status": r.status,
        "created_at": r.created_at,
        "updated_at": r.updated_at,
        "payload": _safe_json_load(r.payload_json),
        "result": _safe_json_load(r.result_json),
        "callback_url": r.callback_url,
        "callback_attempts": r.callback_attempts,
        "last_error": r.last_error,
        "work_started_at": r.work_started_at,
        "work_completed_at": r.work_completed_at,
        "callback_first_attempt_at": r.callback_first_attempt_at,
        "callback_succeeded_at": r.callback_succeeded_at,
        "callback_failed_at": r.callback_failed_at,
    }

def list_recent_requests(limit: int) -> list[RequestRow]:
    with Session(engine) as s:
        stmt = select(RequestRow).order_by(desc(RequestRow.created_at)).limit(limit)
        rows = list(s.execute(stmt).scalars())
        for row in rows:
            s.expunge(row)
        return rows