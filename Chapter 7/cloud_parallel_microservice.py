"""
Parallel & Distributed Computing (PDC) - Chapter 7 Assignment
Student: Muhammad Fahaz Khan (24SP-047-CS)
Topic: Cloud Computing - Container-Ready Parallel Compute Microservice
Adapted from: Chapter07/codes/how to containerize a Python application
              (Python Parallel Programming Cookbook, 2nd Edition - Packt)

Key Modifications over a basic containerized "Hello World" Python script:
1. Turns a static script into a multi-threaded HTTP microservice
   (ThreadingHTTPServer) configurable entirely via environment variables
   (HOST, PORT, MAX_WORKERS) following twelve-factor cloud conventions.
2. Exposes cloud-native observability and orchestration endpoints:
   - GET /health   (liveness probe)
   - GET /ready    (readiness probe confirming worker pools are active)
   - GET /metrics  (Lock-protected request counters, hostname, PID, uptime)
   - GET /compute?n=200000&workers=4&mode=process|thread
3. Reuses persistent ProcessPoolExecutor and ThreadPoolExecutor instances
   across requests instead of spawning new worker pools per HTTP call,
   and splits arbitrary ranges evenly via divmod().
4. Handles SIGINT/SIGTERM gracefully (non-deadlocking shutdown thread for
   `docker stop`) and returns structured 400/404 JSON error responses.
5. Supports two run modes:
   - serve     (default): runs continuously for Docker / local browser testing.
   - self-test: boots on an ephemeral free port, tests every endpoint and error
                case via urllib, verifies math results, and exits cleanly.

Zero external packages required (Python standard library only, Python 3.14 safe).
"""

from __future__ import annotations

import argparse
import concurrent.futures
from dataclasses import dataclass, field
import json
import os
import signal
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse
from urllib.request import urlopen

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MAX_ALLOWED_N = 2_000_000
MAX_ALLOWED_WORKERS = 8


def expected_square_sum(n: int) -> int:
    """Closed-form check for 1^2 + 2^2 + ... + n^2."""
    return n * (n + 1) * (2 * n + 1) // 6


def compute_square_sum_range(bounds: tuple[int, int]) -> int:
    """Top-level picklable worker computing sum(i^2) across [start, end]."""
    start, end = bounds
    return sum(i * i for i in range(start, end + 1))


def split_range(n: int, parts: int) -> list[tuple[int, int]]:
    """Split 1..n into up to `parts` contiguous non-empty inclusive ranges."""
    actual_parts = min(parts, n)
    base, remainder = divmod(n, actual_parts)
    ranges: list[tuple[int, int]] = []
    current = 1
    for idx in range(actual_parts):
        size = base + (1 if idx < remainder else 0)
        end = current + size - 1
        ranges.append((current, end))
        current = end + 1
    return ranges


@dataclass
class ServiceMetrics:
    """Thread-safe metrics shared across concurrent HTTP handler threads."""

    lock: threading.Lock = field(default_factory=threading.Lock)
    total_requests: int = 0
    succeeded: int = 0
    failed: int = 0
    compute_calls: int = 0
    active_requests: int = 0
    start_monotonic: float = field(default_factory=time.monotonic)

    def enter_request(self) -> None:
        with self.lock:
            self.active_requests += 1

    def leave_request(self) -> None:
        with self.lock:
            self.active_requests -= 1

    def record_response(self, ok: bool, is_compute: bool = False) -> None:
        with self.lock:
            self.total_requests += 1
            if ok:
                self.succeeded += 1
                if is_compute:
                    self.compute_calls += 1
            else:
                self.failed += 1

    def snapshot(self) -> dict[str, int | float]:
        with self.lock:
            return {
                "total_requests": self.total_requests,
                "succeeded": self.succeeded,
                "failed": self.failed,
                "compute_calls": self.compute_calls,
                "active_requests": self.active_requests,
                "uptime_s": round(time.monotonic() - self.start_monotonic, 2),
            }


class ParallelCloudServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying shared metrics and reusable worker pools."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: type[BaseHTTPRequestHandler],
        pool_workers: int,
        thread_pool: concurrent.futures.ThreadPoolExecutor,
        process_pool: concurrent.futures.ProcessPoolExecutor,
        verbose: bool = True,
    ) -> None:
        self.metrics = ServiceMetrics()
        self.pool_workers = pool_workers
        self.thread_pool = thread_pool
        self.process_pool = process_pool
        self.hostname = socket.gethostname()
        self.verbose = verbose
        self.ready = True
        super().__init__(server_address, handler_cls)


class CloudAPIHandler(BaseHTTPRequestHandler):
    """HTTP request handler exposing health, readiness, metrics, and compute."""

    protocol_version = "HTTP/1.1"

    def _app_server(self) -> ParallelCloudServer:
        return self.server  # type: ignore[return-value]

    def _send_json(self, code: int, body: dict, is_compute: bool = False) -> None:
        srv = self._app_server()
        raw = json.dumps(body, indent=2).encode("utf-8")
        srv.metrics.record_response(ok=(200 <= code < 400), is_compute=is_compute)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _handle_compute(self, query: str) -> None:
        srv = self._app_server()
        qs = parse_qs(query)
        try:
            n = int(qs.get("n", ["200000"])[0])
            workers = int(qs.get("workers", [str(srv.pool_workers)])[0])
            mode = qs.get("mode", ["process"])[0].lower()
            if not (1 <= n <= MAX_ALLOWED_N):
                raise ValueError(f"n must be between 1 and {MAX_ALLOWED_N:,}")
            if not (1 <= workers <= MAX_ALLOWED_WORKERS):
                raise ValueError(f"workers must be between 1 and {MAX_ALLOWED_WORKERS}")
            if mode not in {"process", "thread"}:
                raise ValueError("mode must be 'process' or 'thread'")
        except ValueError as exc:
            self._send_json(400, {"error": str(exc)})
            return

        ranges = split_range(n, workers)
        pool = srv.process_pool if mode == "process" else srv.thread_pool

        t0 = time.perf_counter()
        try:
            partials = list(pool.map(compute_square_sum_range, ranges))
        except Exception as exc:
            self._send_json(500, {"error": f"Parallel execution failed: {exc}"})
            return
        total = sum(partials)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        self._send_json(
            200,
            {
                "status": "ok",
                "mode": mode,
                "n": n,
                "requested_workers": workers,
                "pool_max_workers": srv.pool_workers,
                "chunks": len(ranges),
                "result": total,
                "elapsed_ms": round(elapsed_ms, 2),
                "served_by": srv.hostname,
                "server_pid": os.getpid(),
            },
            is_compute=True,
        )

    def do_GET(self) -> None:
        srv = self._app_server()
        srv.metrics.enter_request()
        try:
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "hostname": srv.hostname,
                        "pid": os.getpid(),
                    },
                )
            elif parsed.path == "/ready":
                code = 200 if srv.ready else 503
                self._send_json(
                    code,
                    {
                        "ready": srv.ready,
                        "pool_max_workers": srv.pool_workers,
                    },
                )
            elif parsed.path == "/metrics":
                # Reports totals completed prior to finishing this /metrics call.
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "hostname": srv.hostname,
                        "pid": os.getpid(),
                        "pool_max_workers": srv.pool_workers,
                        **srv.metrics.snapshot(),
                    },
                )
            elif parsed.path == "/compute":
                self._handle_compute(parsed.query)
            else:
                self._send_json(
                    404,
                    {
                        "error": (
                            "Route not found. Use /health, /ready, /metrics, "
                            "or /compute?n=200000&workers=4&mode=process|thread"
                        )
                    },
                )
        finally:
            srv.metrics.leave_request()

    def log_message(self, format: str, *args) -> None:
        if self._app_server().verbose:
            print(f"[HTTP] {self.address_string()} - {format % args}")


def get_env_int(name: str, default: int, min_val: int, max_val: int) -> int:
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer.") from exc
    if not (min_val <= value <= max_val):
        raise ValueError(f"{name} must be between {min_val} and {max_val}.")
    return value


def run_server(host: str, port: int, pool_workers: int) -> None:
    """Start the containerized HTTP service with graceful signal shutdown."""
    with (
        concurrent.futures.ThreadPoolExecutor(max_workers=pool_workers) as thread_pool,
        concurrent.futures.ProcessPoolExecutor(max_workers=pool_workers) as proc_pool,
    ):
        server = ParallelCloudServer(
            (host, port),
            CloudAPIHandler,
            pool_workers=pool_workers,
            thread_pool=thread_pool,
            process_pool=proc_pool,
            verbose=True,
        )

        def _handle_sigterm(_signum: int, _frame: object) -> None:
            # Run shutdown() on a helper thread so serve_forever() never deadlocks.
            print("\n[Cloud API] SIGTERM received -> shutting down gracefully.")
            server.ready = False
            threading.Thread(target=server.shutdown, daemon=True).start()

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, _handle_sigterm)

        print(
            f"[Cloud API | PID {os.getpid()}] serving on http://{host}:{port} "
            f"(pool_workers={pool_workers}, Ctrl+C to stop)"
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\n[Cloud API] stopped cleanly (Ctrl+C).")
            server.ready = False
        finally:
            server.server_close()


def _http_get_json(url: str) -> tuple[int, dict]:
    try:
        with urlopen(url, timeout=10.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def run_self_test(pool_workers: int) -> None:
    """Run an offline end-to-end test against an ephemeral local port."""
    with (
        concurrent.futures.ThreadPoolExecutor(max_workers=pool_workers) as thread_pool,
        concurrent.futures.ProcessPoolExecutor(max_workers=pool_workers) as proc_pool,
    ):
        server = ParallelCloudServer(
            ("127.0.0.1", 0),
            CloudAPIHandler,
            pool_workers=pool_workers,
            thread_pool=thread_pool,
            process_pool=proc_pool,
            verbose=False,
        )
        port = server.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        srv_thread = threading.Thread(
            target=server.serve_forever,
            name="CloudSelfTestServer",
            daemon=True,
        )
        srv_thread.start()

        print(f"[Self-Test] Temporary microservice live at {base_url} (pool={pool_workers})")
        print("-" * 74)
        try:
            checks = [
                ("health", "/health", 200),
                ("ready", "/ready", 200),
                ("compute_proc", "/compute?n=200000&workers=4&mode=process", 200),
                ("compute_thrd", "/compute?n=200000&workers=4&mode=thread", 200),
                ("bad_n", "/compute?n=0&workers=4", 400),
                ("bad_mode", "/compute?n=100&workers=2&mode=invalid", 400),
                ("not_found", "/unknown-route", 404),
                ("metrics", "/metrics", 200),
            ]
            responses: dict[str, dict] = {}
            for label, path, expected_code in checks:
                code, body = _http_get_json(base_url + path)
                responses[label] = body
                assert code == expected_code, f"{label}: expected {expected_code}, got {code}"
                detail = (
                    f"result={body['result']} ({body['elapsed_ms']} ms)"
                    if "result" in body
                    else (
                        f"total={body['total_requests']} ok={body['succeeded']} "
                        f"failed={body['failed']} compute={body['compute_calls']}"
                        if label == "metrics"
                        else body.get("status")
                        or (f"ready={body['ready']}" if "ready" in body else body.get("error"))
                    )
                )
                print(f"{label:<13} | HTTP {code} | {detail}")

            expected_sum = expected_square_sum(200_000)
            assert responses["health"]["status"] == "ok"
            assert responses["ready"]["ready"] is True
            assert responses["compute_proc"]["result"] == expected_sum
            assert responses["compute_proc"]["chunks"] == 4
            assert responses["compute_thrd"]["result"] == expected_sum
            assert responses["compute_thrd"]["chunks"] == 4
            assert responses["metrics"]["total_requests"] == 7
            assert responses["metrics"]["succeeded"] == 4
            assert responses["metrics"]["failed"] == 3
            assert responses["metrics"]["compute_calls"] == 2
        finally:
            server.ready = False
            server.shutdown()
            srv_thread.join(timeout=3.0)
            server.server_close()

        print("-" * 74)
        print("Status : All cloud microservice endpoints, probes, and metrics verified.")


def main() -> None:
    default_workers = min(4, max(1, os.cpu_count() or 2))
    parser = argparse.ArgumentParser(
        description="Container-Ready Parallel Compute Microservice (PDC Chapter 7)"
    )
    parser.add_argument(
        "--mode",
        choices=["serve", "self-test"],
        default="serve",
        help="Run HTTP server continuously (default) or execute offline self-test.",
    )
    parser.add_argument("--host", default=os.environ.get("HOST", DEFAULT_HOST))
    parser.add_argument(
        "--port",
        type=int,
        default=get_env_int("PORT", DEFAULT_PORT, 1, 65535),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=get_env_int("MAX_WORKERS", default_workers, 1, MAX_ALLOWED_WORKERS),
    )
    args = parser.parse_args()

    if args.mode == "self-test":
        run_self_test(args.workers)
    else:
        run_server(args.host, args.port, args.workers)


if __name__ == "__main__":
    main()