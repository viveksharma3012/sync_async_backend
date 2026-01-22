import asyncio
from fastapi import FastAPI

from api import router as api_router
from services import worker_loop

app = FastAPI()

@app.on_event("startup")
async def startup():
    # Start a small pool of workers
    for _ in range(8):
        asyncio.create_task(worker_loop())

app.include_router(api_router)

# Run with: uvicorn main:app --host 0.0.0.0 --port 8000