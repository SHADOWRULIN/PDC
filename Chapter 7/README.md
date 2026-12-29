# Parallel & Distributed Computing – Assignment (Chapter 7)
**Topic:** Cloud Computing & Containerization (Docker-Ready Python Microservice)  
**Implementation:** Containerized Parallel Compute REST API with Health/Readiness Probes & Metrics

---

## 1. Overview
This project is an academic submission for the **Parallel & Distributed Computing (PDC)** course, adapted from the **`how to containerize a Python application`** section in **Chapter 7** of the *Python Parallel Programming Cookbook (Second Edition)* by Packt Publishing.

Cloud deployments package parallel services inside lightweight, reproducible containers configured via environment variables and monitored via HTTP probes. This implementation upgrades a simple containerized Python script into a standard-library **parallel compute microservice** supporting both `ProcessPoolExecutor` and `ThreadPoolExecutor`, paired with a hardened non-root `Dockerfile` and `.dockerignore`.

---

## 2. Key Modifications & Enhancements
1. **Cloud-Native HTTP Endpoints (`ThreadingHTTPServer`)**
   - `GET /health` — liveness probe reporting container hostname and PID.
   - `GET /ready` — readiness probe confirming worker pools are initialized (flips to `503` on shutdown).
   - `GET /metrics` — `Lock`-protected counters (`total_requests`, `succeeded`, `failed`, `compute_calls`, `active_requests`, `uptime_s`).
   - `GET /compute?n=200000&workers=4&mode=process|thread` — splits `1..n` into balanced contiguous ranges via `divmod` and computes parallel sum-of-squares.
2. **Reusable Worker Pools & Validation**
   - Shares persistent `ProcessPoolExecutor` and `ThreadPoolExecutor` instances across HTTP requests rather than spawning new pools per request.
   - Validates query parameters (`1 <= n <= 2,000,000`, `1 <= workers <= 8`, valid `mode`) and returns structured `400`/`404` JSON responses.
3. **Production-Style Containerization (`Dockerfile` + `.dockerignore`)**
   - Uses `python:3.12-slim`, `PYTHONUNBUFFERED=1`, `PYTHONDONTWRITEBYTECODE=1`, and a non-root `appuser`.
   - Implements a built-in Python `HEALTHCHECK` (no extra `curl`/`wget` package required).
   - Registers a non-deadlocking `SIGTERM` handler so `docker stop` drains and exits cleanly.
4. **Zero External Packages & Built-In Self-Test**
   - Runs completely offline using Python's standard library only; `--mode self-test` verifies all endpoints, error codes, metrics, and exact closed-form math automatically.

---

## 3. Comparison vs. Basic Containerized Python Demo

| Feature | Basic Containerized Script | Modified Implementation |
| :--- | :--- | :--- |
| Service model | One-shot script or plain text echo | Multi-threaded JSON REST API (`ThreadingHTTPServer`) |
| Configuration | Hardcoded constants | Env-configurable (`HOST`, `PORT`, `MAX_WORKERS`) |
| Parallel engine | None / sequential | Reusable `ProcessPoolExecutor` & `ThreadPoolExecutor` |
| Cloud probes | None | `/health`, `/ready`, `/metrics`, Docker `HEALTHCHECK` |
| Container security | Runs as `root` | Non-root `appuser` + minimal `.dockerignore` context |
| Shutdown & testing | Abrupt kill, manual checks | Graceful `SIGTERM` handler + automated `--mode self-test` |

---

## 4. How to Run

### Option A — Offline Self-Test (Zero Dependencies, No Docker Required)
Run from the `Chapter 7` folder (Windows PowerShell):
```powershell
python cloud_parallel_microservice.py --mode self-test
```

**Expected verified output highlights:**
- `health        | HTTP 200 | ok`
- `ready         | HTTP 200 | ready=True`
- `compute_proc  | HTTP 200 | result=2666686666700000 (... ms)`
- `compute_thrd  | HTTP 200 | result=2666686666700000 (... ms)`
- `bad_n         | HTTP 400 | n must be between 1 and 2,000,000`
- `bad_mode      | HTTP 400 | mode must be 'process' or 'thread'`
- `not_found     | HTTP 404 | Route not found...`
- `metrics       | HTTP 200 | total=7 ok=4 failed=3 compute=2`
- `Status : All cloud microservice endpoints, probes, and metrics verified.`

### Option B — Live Local HTTP Server
```powershell
python cloud_parallel_microservice.py --mode serve --port 8080
```
Open in browser:
- `http://127.0.0.1:8080/health`
- `http://127.0.0.1:8080/compute?n=200000&workers=4&mode=process`
- `http://127.0.0.1:8080/metrics`

### Option C — Build & Run with Docker (When Docker Is Available)
```powershell
docker build -t pdc-ch07-api .
docker run --rm -p 8080:8080 -e MAX_WORKERS=4 --name pdc-ch07 pdc-ch07-api
```

---

## 5. Author & Source Credit
- **Author:** Muhammad Fahaz Khan (`24SP-047-CS`), UIT University
- **Original Source:** *Python Parallel Programming Cookbook (Second Edition)* — Packt Publishing (MIT License)