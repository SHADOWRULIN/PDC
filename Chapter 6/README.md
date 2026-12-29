# Parallel & Distributed Computing – Assignment (Chapter 6)
**Topic:** Distributed Python (Sockets & Remote Task Dispatch)  
**Implementation:** Multi-Threaded TCP Task Server & Concurrent Client (Custom JSON Protocol)

---

## 1. Overview
This project is an academic submission for the **Parallel & Distributed Computing (PDC)** course, adapted from the distributed Python concepts (socket communication and remote worker task execution) in the *Python Parallel Programming Cookbook (Second Edition)* by Packt Publishing.

In distributed computing, clients and worker nodes communicate over a network rather than sharing local memory. This implementation replaces raw single-client byte echoing with a structured, **custom newline-delimited JSON task protocol** server and a concurrent client dispatcher using Python's standard library only (no external broker such as Redis or RabbitMQ required).

---

## 2. Key Modifications & Enhancements
1. **Custom Newline-Delimited JSON Task Protocol**
   - Supports four task types over TCP: `ping`, `square_sum`, `stats`, and `server_metrics`, using newline-delimited UTF-8 JSON framing.
   - Correlates responses with `request_id`, `handled_by` worker thread name, and `server_pid`.
2. **Multi-Threaded Server with Thread-Safe Metrics**
   - Spawns an independent worker thread (`Worker-1`, `Worker-2`, ...) for each incoming client socket so parallel requests never block one another.
   - Tracks `total_requests`, `succeeded`, `failed`, `active_connections`, and `uptime_s` inside a `Lock`-protected `ServerMetrics` dataclass.
3. **Validation & Graceful Error Handling**
   - Validates JSON shape, numeric types (rejecting booleans), and range limits (`0 <= n <= 2,000,000`).
   - Returns structured error JSON (`{"ok": false, "error": "..."}`) on invalid requests such as `unknown_op` without crashing the server.
4. **Concurrent Client & Latency Telemetry**
   - Dispatches parallel task requests via `ThreadPoolExecutor(max_workers=4)`, measures round-trip latency in milliseconds, and asserts exact expected outputs (including closed-form sum-of-squares verification).
5. **Flexible Run Modes (`demo`, `server`, `client`)**
   - `--mode demo` launches the server on an OS-assigned free port and executes the full verified test batch in one command.
   - `--mode server` and `--mode client` run separately across two terminals or across two machines on the same LAN (`--host 0.0.0.0`).

---

## 3. Comparison vs. Basic Socket Examples

| Feature | Basic TCP Socket Demo | Modified Implementation |
| :--- | :--- | :--- |
| Concurrency | Handles 1 client sequentially | Multi-threaded server + `ThreadPoolExecutor` client |
| Message format | Raw text / byte echo | Custom newline-delimited JSON task protocol with task routing & IDs |
| Error handling | Crashes on bad input | Validation + structured JSON error replies |
| Observability | Minimal print output | Thread names, PIDs, RTT latency (ms), shared metrics |
| Verification | Manual inspection | Automated `assert` checks + closed-form math check |
| Setup cost | Broker needed for Celery/Pyro4 | Zero external dependencies (stdlib only, works offline) |

---

## 4. How to Run
No external packages or internet access are required. Run from the `Chapter 6` folder (Windows PowerShell):

### Option A — Single-Command Demo (Recommended for Quick Test)
```powershell
python distributed_socket_task_server.py
```

### Option B — Two-Terminal Client/Server Demo
Terminal 1 (Server):
```powershell
python distributed_socket_task_server.py --mode server --host 127.0.0.1 --port 65432
```

Terminal 2 (Client):
```powershell
python distributed_socket_task_server.py --mode client --host 127.0.0.1 --port 65432
```

**Expected verified output highlights:**
- `ID 1 | ping       | OK  | ... | pong`
- `ID 2 | square_sum | OK  | ... | 2666686666700000`
- `ID 3 | stats      | OK  | ... | mean=38.6667`
- `ID 4 | square_sum | OK  | ... | 41666791666750000`
- `ID 5 | unknown_op | ERR | ... | Unknown task: unknown_op`
- `ID 6 | metrics    | OK  | ... | total=5 ok=4 failed=1`
- `Status : All distributed task responses and server metrics verified.`

---

## 5. Author & Source Credit
- **Author:** Muhammad Fahaz Khan (`24SP-047-CS`), UIT University
- **Original Source:** *Python Parallel Programming Cookbook (Second Edition)* — Packt Publishing (MIT License)