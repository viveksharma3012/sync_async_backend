# Payment Backend

A FastAPI-based backend for processing synchronous and asynchronous "payment" requests, supporting background job processing and callback delivery.

---

## Project Overview

- **Sync Endpoint:** Processes requests immediately and returns the result in the HTTP response.
- **Async Endpoint:** Accepts requests, queues them for background processing, and delivers results to a specified callback URL.
- **Background Workers:** Multiple worker tasks process queued jobs asynchronously.
- **Callback Delivery:** Results of async jobs are POSTed to the provided callback URL, with retries and status tracking.
- **Persistence:** All requests and results are stored in a local SQLite database.
- **Monitoring:** Health check and request query endpoints for observability.
- **API Documentation:** Interactive Swagger UI available at `/docs`.

---

## File Structure

- **main.py**  
  Application entry point. Initializes FastAPI app, starts worker pool, and includes API routes.

- **api.py**  
  Defines all API endpoints: synchronous, asynchronous, health check, and request queries.

- **services.py**  
  Contains business logic, job queue management, worker loop, and callback delivery logic.

- **loadgen.py**  
  Load generator and callback receiver for benchmarking and testing async processing.

- **requirements.txt**  
  Lists all Python dependencies required for the project.

---

## Functionality Summary

- Handles both immediate and background processing of requests.
- Supports robust async job handling with callback delivery and retry logic.
- Provides endpoints for health checks and querying request history.
- Designed for benchmarking, observability, and extensibility.