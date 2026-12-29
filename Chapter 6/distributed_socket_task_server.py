"""
Parallel & Distributed Computing (PDC) - Chapter 6 Assignment
Student: Muhammad Fahaz Khan (24SP-047-CS)
Topic: Distributed Python - Multi-Threaded TCP Task Server & Concurrent Client
Adapted from: Socket-based communication and distributed task concepts in
              Python Parallel Programming Cookbook (2nd Edition - Packt)

Key Modifications over basic single-client socket echo examples:
1. Custom newline-delimited JSON task protocol for structured tasks:
   ping, square_sum, stats, and server_metrics.
2. Multi-threaded server spawning one worker thread per incoming connection
   with bounded connection limits, socket timeouts, and Lock-protected shared
   metrics (requests served, succeeded, failed, active connections, uptime).
3. Strict input validation (rejecting booleans, floats for integer fields,
   NaN, and Infinity) and structured error responses so malformed requests
   never crash worker threads or the listener loop.
4. Concurrent client using ThreadPoolExecutor to dispatch parallel requests
   and report worker thread names, server PID, and round-trip latency (ms).
5. Three run modes:
   - demo   (default): runs server + client together on a free local port.
   - server: listens continuously on --host:--port (supports Ctrl+C shutdown).
   - client: connects to a running server instance across terminals or LAN.

Zero external packages required (Python standard library only).
"""

from __future__ import annotations

import argparse
import concurrent.futures
from dataclasses import dataclass, field
import json
import math
import os
import socket
import sys
import threading
import time

CLIENT_SOCKET_TIMEOUT_S = 30.0
MAX_ACTIVE_CONNECTIONS = 16
MAX_SQUARE_SUM_N = 2_000_000
MAX_CLIENT_WORKERS = 4
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 65432


@dataclass
class ServerMetrics:
    """Thread-safe metrics shared across all server worker threads."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    total_requests: int = 0
    succeeded: int = 0
    failed: int = 0
    active_connections: int = 0
    start_monotonic: float = field(default_factory=time.monotonic)

    def change_connections(self, delta: int) -> None:
        with self.lock:
            self.active_connections += delta

    def record_result(self, ok: bool) -> None:
        with self.lock:
            self.total_requests += 1
            if ok:
                self.succeeded += 1
            else:
                self.failed += 1

    def snapshot(self) -> dict[str, int | float]:
        with self.lock:
            return {
                "total_requests": self.total_requests,
                "succeeded": self.succeeded,
                "failed": self.failed,
                "active_connections": self.active_connections,
                "uptime_s": round(time.monotonic() - self.start_monotonic, 2),
            }


def expected_square_sum(n: int) -> int:
    """Closed-form check for 1^2 + 2^2 + ... + n^2."""
    return n * (n + 1) * (2 * n + 1) // 6


def process_task(payload: dict, metrics: ServerMetrics) -> dict:
    """Execute one validated task payload and return a JSON-serializable reply."""
    task = payload.get("task")

    if task == "ping":
        return {"ok": True, "reply": "pong"}

    if task == "square_sum":
        raw_n = payload["n"]
        if isinstance(raw_n, bool) or not isinstance(raw_n, int):
            raise ValueError("n must be an integer (not a float or boolean)")
        if not (0 <= raw_n <= MAX_SQUARE_SUM_N):
            raise ValueError(f"n must be between 0 and {MAX_SQUARE_SUM_N:,}")
        result = sum(i * i for i in range(1, raw_n + 1))
        return {"ok": True, "n": raw_n, "result": result}

    if task == "stats":
        raw_nums = payload["numbers"]
        if not isinstance(raw_nums, list) or not raw_nums:
            raise ValueError("numbers must be a non-empty list")
        nums: list[float] = []
        for x in raw_nums:
            if isinstance(x, bool):
                raise ValueError("numbers cannot contain booleans")
            val = float(x)
            if not math.isfinite(val):
                raise ValueError("numbers must be finite values (no NaN or Infinity)")
            nums.append(val)
        total = sum(nums)
        return {
            "ok": True,
            "count": len(nums),
            "min": min(nums),
            "max": max(nums),
            "sum": round(total, 4),
            "mean": round(total / len(nums), 4),
        }

    if task == "server_metrics":
        # Returns counts of requests completed prior to this metrics query.
        return {"ok": True, **metrics.snapshot()}

    return {"ok": False, "error": f"Unknown task: {task}"}


def handle_client(
    conn: socket.socket,
    addr: tuple[str, int],
    metrics: ServerMetrics,
    conn_slots: threading.BoundedSemaphore,
    verbose: bool = True,
) -> None:
    """Serve newline-delimited JSON requests for one connected client."""
    thread_name = threading.current_thread().name
    conn.settimeout(CLIENT_SOCKET_TIMEOUT_S)
    metrics.change_connections(1)
    try:
        with conn, conn.makefile("r", encoding="utf-8", newline="\n") as reader:
            for line in reader:
                line = line.strip()
                if not line:
                    continue

                req_id = None
                try:
                    req = json.loads(line)
                    if not isinstance(req, dict):
                        raise ValueError("Request JSON must be an object")
                    req_id = req.get("id")
                    resp = process_task(req, metrics)
                except (json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
                    resp = {"ok": False, "error": str(exc)}

                metrics.record_result(bool(resp.get("ok")))
                resp["handled_by"] = thread_name
                resp["server_pid"] = os.getpid()
                if req_id is not None:
                    resp["request_id"] = req_id

                conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
    except OSError as exc:
        if verbose:
            print(f"[Server] socket error with {addr}: {exc}")
    finally:
        metrics.change_connections(-1)
        conn_slots.release()
        if verbose:
            print(f"[Server] disconnected {addr}")


def run_server(
    host: str,
    port: int,
    stop_event: threading.Event | None = None,
    ready_event: threading.Event | None = None,
    bound_port: list[int] | None = None,
    verbose: bool = True,
) -> None:
    """Listen for TCP clients and dispatch each socket to a worker thread."""
    metrics = ServerMetrics()
    conn_slots = threading.BoundedSemaphore(MAX_ACTIVE_CONNECTIONS)
    worker_threads: list[threading.Thread] = []
    worker_seq = 0

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((host, port))
        srv.listen(16)
        srv.settimeout(0.25)

        actual_port = srv.getsockname()[1]
        if bound_port is not None:
            bound_port.append(actual_port)
        if ready_event is not None:
            ready_event.set()

        print(f"[Server | PID {os.getpid()}] listening on {host}:{actual_port}")
        if stop_event is None:
            print("[Server] press Ctrl+C to stop cleanly.")

        try:
            while stop_event is None or not stop_event.is_set():
                try:
                    conn, addr = srv.accept()
                except TimeoutError:
                    continue

                if not conn_slots.acquire(blocking=False):
                    try:
                        conn.sendall(
                            b'{"ok": false, "error": "Server busy: max connections reached"}\n'
                        )
                    except OSError:
                        pass
                    finally:
                        conn.close()
                    continue

                worker_threads = [t for t in worker_threads if t.is_alive()]
                worker_seq += 1
                if verbose:
                    print(f"[Server] connected {addr} -> Worker-{worker_seq}")
                t = threading.Thread(
                    target=handle_client,
                    args=(conn, addr, metrics, conn_slots, verbose),
                    name=f"Worker-{worker_seq}",
                    daemon=True,
                )
                worker_threads.append(t)
                try:
                    t.start()
                except RuntimeError:
                    conn_slots.release()
                    conn.close()
        except KeyboardInterrupt:
            print("\n[Server] shutdown requested (Ctrl+C).")
        finally:
            for t in worker_threads:
                if t.is_alive():
                    t.join(timeout=0.5)
            snap = metrics.snapshot()
            print(
                f"[Server] stopped | total={snap['total_requests']} "
                f"ok={snap['succeeded']} failed={snap['failed']}"
            )


def send_task(
    host: str,
    port: int,
    payload: dict,
    timeout_s: float = 5.0,
) -> tuple[dict, float]:
    """Send one JSON task over TCP and measure round-trip latency in ms."""
    t0 = time.perf_counter()
    with socket.create_connection((host, port), timeout=timeout_s) as sock:
        sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))
        with sock.makefile("r", encoding="utf-8", newline="\n") as reader:
            line = reader.readline()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    if not line:
        raise ConnectionError("Server closed connection without sending a reply.")
    return json.loads(line), elapsed_ms


def run_client(host: str, port: int, strict_metrics: bool = False) -> None:
    """Dispatch a concurrent batch of JSON tasks and verify every response."""
    tasks = [
        {"id": 1, "task": "ping"},
        {"id": 2, "task": "square_sum", "n": 200_000},
        {"id": 3, "task": "stats", "numbers": [12, 45, 7, 89, 23, 56]},
        {"id": 4, "task": "square_sum", "n": 500_000},
        {"id": 5, "task": "unknown_op"},  # Intentional invalid task check
    ]

    print(
        f"[Client] dispatching {len(tasks)} tasks to {host}:{port} "
        f"(workers={MAX_CLIENT_WORKERS})"
    )
    results_by_id: dict[int, tuple[dict, float]] = {}

    try:
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=MAX_CLIENT_WORKERS
        ) as pool:
            future_map = {
                pool.submit(send_task, host, port, task): task for task in tasks
            }
            for future in concurrent.futures.as_completed(future_map):
                task = future_map[future]
                resp, ms = future.result()
                results_by_id[task["id"]] = (resp, ms)

        metrics_resp, metrics_ms = send_task(
            host, port, {"id": 6, "task": "server_metrics"}
        )
    except OSError as exc:
        print(f"[Client] could not reach server at {host}:{port} ({exc}).")
        print("[Client] Start the server first (--mode server) or run --mode demo.")
        sys.exit(1)

    print("-" * 74)
    for task in tasks:
        resp, ms = results_by_id[task["id"]]
        status = "OK " if resp.get("ok") else "ERR"
        summary = (
            resp.get("reply")
            or resp.get("result")
            or (f"mean={resp['mean']}" if "mean" in resp else resp.get("error"))
        )
        print(
            f"ID {task['id']} | {task['task']:<10} | {status} | "
            f"{ms:6.2f} ms | {resp.get('handled_by'):<8} | {summary}"
        )
    print(
        f"ID 6 | {'metrics':<10} | OK  | {metrics_ms:6.2f} ms | "
        f"{metrics_resp.get('handled_by'):<8} | "
        f"total={metrics_resp['total_requests']} "
        f"ok={metrics_resp['succeeded']} failed={metrics_resp['failed']}"
    )
    print("-" * 74)

    # Automated verification of every task response.
    assert results_by_id[1][0]["reply"] == "pong"
    assert results_by_id[2][0]["result"] == expected_square_sum(200_000)
    assert results_by_id[3][0]["count"] == 6
    assert results_by_id[3][0]["min"] == 7.0
    assert results_by_id[3][0]["max"] == 89.0
    assert results_by_id[4][0]["result"] == expected_square_sum(500_000)
    assert results_by_id[5][0]["ok"] is False
    assert "Unknown task" in results_by_id[5][0]["error"]

    if strict_metrics:
        assert metrics_resp["total_requests"] == 5
        assert metrics_resp["succeeded"] == 4
        assert metrics_resp["failed"] == 1
    else:
        assert metrics_resp["total_requests"] >= 5
        assert metrics_resp["succeeded"] >= 4
        assert metrics_resp["failed"] >= 1

    print("Status : All distributed task responses and server metrics verified.")


def run_demo(host: str) -> None:
    """Run server and concurrent client together in one command using a free port."""
    stop_event = threading.Event()
    ready_event = threading.Event()
    bound_port: list[int] = []

    server_thread = threading.Thread(
        target=run_server,
        args=(host, 0, stop_event, ready_event, bound_port, False),
        name="ServerListener",
        daemon=True,
    )
    server_thread.start()
    if not ready_event.wait(timeout=2.0) or not bound_port:
        raise RuntimeError("Demo server failed to start in time.")

    try:
        run_client(host, bound_port[0], strict_metrics=True)
    finally:
        stop_event.set()
        server_thread.join(timeout=3.0)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Distributed TCP JSON Task Server & Client (PDC Chapter 6)"
    )
    parser.add_argument(
        "--mode",
        choices=["demo", "server", "client"],
        default="demo",
        help="Run self-contained demo (default), standalone server, or client.",
    )
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()

    if args.mode == "demo":
        run_demo(args.host)
    elif args.mode == "server":
        run_server(args.host, args.port)
    else:
        run_client(args.host, args.port)


if __name__ == "__main__":
    main()