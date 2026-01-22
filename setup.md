# Setup & Installation Guide (Windows)

This guide will help you clone, install, and run the Payment Backend project on Windows.

---

## Prerequisites

- **Python 3.10 or higher** installed on your system  
- **Git** installed  
- **PowerShell** or **Command Prompt**  
- **Internet connection** (for downloading dependencies)

---

## 1. Clone the Project

```sh
git clone https://github.com/viveksharma3012/sync_async_backend.git
cd payment-backend
```

---

## 2. Install Python Dependencies

```sh
pip install -r requirements.txt
```

---

## 3. Start the Server

```sh
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

The server will:
- Start on [http://localhost:8000](http://localhost:8000)
- Initialize the SQLite database (`requests.db`)
- Launch 8 background workers for async processing
- Provide API docs at [http://localhost:8000/docs](http://localhost:8000/docs)

---

## 4. Health check 

Check server status:
```sh
curl http://localhost:8000/healthz
```
Expected Response:
```json
{"status": "ok", "queue_depth": 0}
```

---

## 5. Synchronous Endpoint Call

Make a sync request:
```sh
curl -X POST http://localhost:8000/sync -H "Content-Type: application/json" -d "{\"value\": 12345}"
```
Expected Response:
```json
{
  "id": "uuid-here",
  "result": {
    "input": 12345,
    "output": 152402007,
    "sha256": "hash-here"
  },
  "latency_ms": 35.2
}
```

---

## 6. Asynchronous Endpoint Demo

You'll need a callback URL. Options:


**Option 1:** Use the load generator's callback server  
Or use `http://localhost:9001/callback` if you run the load generator's callback server.

**Option 2:** Quick callback server (separate terminal)

Run a simple callback receiver:
```sh
python -c "from fastapi import FastAPI; app = FastAPI(); @app.post('/callback') async def callback(body: dict): print(f'Received callback: {body}'); return {'ok': True}; import uvicorn; uvicorn.run(app, host='0.0.0.0', port=9001)"
```

Then make an async request:
```sh
curl -X POST http://localhost:8000/async -H "Content-Type: application/json" -d "{\"value\": 67890, \"callback_url\": \"http://localhost:9001/callback\"}"
```
Expected Response:
```json
{
  "id": "uuid-here",
  "status": "accepted"
}
```

---

### 7. Query Requests

List all recent requests:
```sh
curl http://localhost:8000/requests?limit=5
```

Filter by mode:
```sh
curl http://localhost:8000/requests?mode=sync&limit=5
curl http://localhost:8000/requests?mode=async&limit=5
```