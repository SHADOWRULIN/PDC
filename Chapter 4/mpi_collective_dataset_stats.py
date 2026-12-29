"""
Parallel & Distributed Computing (PDC) - Chapter 4 Assignment
Student: Muhammad Fahaz Khan (24SP-047-CS)
Topic: Message Passing & Collective Communications (mpi4py)
Adapted from: Collective communication recipes (scatter, bcast, reduce, gather)
              in Python Parallel Programming Cookbook (2nd Edition - Packt)

Key Modifications over basic single-operation MPI examples:
1. Combines four collective operations in one cohesive pipeline:
   bcast -> scatter -> reduce (SUM/MIN/MAX) -> bcast -> reduce -> gather.
2. Uses balanced dynamic chunking (divmod) so the script works accurately
   with ANY process count (-n 1, -n 2, -n 3, -n 4, etc.), not just divisors.
3. Computes exact population standard deviation via a two-pass distributed
   reduction (broadcasting global mean back to all ranks for squared diffs).
4. Tracks per-rank OS PIDs, local item counts, and pure local compute time
   using MPI.Wtime() synchronized with MPI Barrier.
5. Verifies every distributed metric on Rank 0 against sequential Python
   using exact assertions and math.isclose().

Run (4 processes):
    mpiexec -n 4 python mpi_collective_dataset_stats.py
"""

from __future__ import annotations

import math
import os
import statistics
import time

from mpi4py import MPI

ROOT_RANK = 0
DATASET_SIZE = 100_000


def split_evenly(data: list[int], parts: int) -> list[list[int]]:
    """Split a sequence into `parts` contiguous chunks differing by at most 1."""
    base, remainder = divmod(len(data), parts)
    chunks: list[list[int]] = []
    start = 0
    for idx in range(parts):
        end = start + base + (1 if idx < remainder else 0)
        chunks.append(data[start:end])
        start = end
    return chunks


def main() -> None:
    comm = MPI.COMM_WORLD
    rank = comm.Get_rank()
    size = comm.Get_size()

    dataset: list[int] | None = None
    chunks: list[list[int]] | None = None
    config: dict | None = None

    if rank == ROOT_RANK:
        dataset = list(range(1, DATASET_SIZE + 1))
        chunks = split_evenly(dataset, size)
        config = {"dataset_size": len(dataset), "num_ranks": size}
        print(
            f"[Root | PID {os.getpid()}] Prepared {len(dataset):,} records "
            f"across {size} MPI rank(s)."
        )

    # Synchronize all ranks before starting collective timing.
    comm.Barrier()
    t_parallel_start = MPI.Wtime()

    # 1. Broadcast shared run configuration from root to every rank.
    config = comm.bcast(config, root=ROOT_RANK)

    # 2. Scatter balanced dataset chunks across all ranks.
    local_chunk = comm.scatter(chunks, root=ROOT_RANK)

    # Pass 1: Local count, sum, min, and max (time pure local compute only).
    t_compute_1 = MPI.Wtime()
    local_count = len(local_chunk)
    local_sum = sum(local_chunk)
    local_min = min(local_chunk) if local_chunk else float("inf")
    local_max = max(local_chunk) if local_chunk else float("-inf")
    local_compute_s = MPI.Wtime() - t_compute_1

    # 3. Reduce local aggregates to root using SUM, MIN, and MAX operators.
    global_count = comm.reduce(local_count, op=MPI.SUM, root=ROOT_RANK)
    global_sum = comm.reduce(local_sum, op=MPI.SUM, root=ROOT_RANK)
    global_min = comm.reduce(local_min, op=MPI.MIN, root=ROOT_RANK)
    global_max = comm.reduce(local_max, op=MPI.MAX, root=ROOT_RANK)

    # 4. Broadcast global mean back so each rank computes local squared diffs.
    global_mean = (
        global_sum / global_count if (rank == ROOT_RANK and global_count) else 0.0
    )
    global_mean = comm.bcast(global_mean, root=ROOT_RANK)

    t_compute_2 = MPI.Wtime()
    local_sq_diff = sum((x - global_mean) ** 2 for x in local_chunk)
    local_compute_s += MPI.Wtime() - t_compute_2

    global_sq_diff = comm.reduce(local_sq_diff, op=MPI.SUM, root=ROOT_RANK)

    # 5. Gather per-rank telemetry back to root for a clean summary table.
    worker_report = {
        "rank": rank,
        "pid": os.getpid(),
        "items": local_count,
        "local_sum": local_sum,
        "compute_ms": round(local_compute_s * 1000.0, 2),
    }
    all_reports = comm.gather(worker_report, root=ROOT_RANK)
    parallel_elapsed_ms = (MPI.Wtime() - t_parallel_start) * 1000.0

    if rank == ROOT_RANK:
        assert dataset is not None and all_reports is not None and config is not None
        global_std = math.sqrt(global_sq_diff / global_count) if global_count else 0.0

        # Sequential baseline on root for correctness verification.
        t_seq_start = time.perf_counter()
        seq_sum = sum(dataset)
        seq_min = min(dataset)
        seq_max = max(dataset)
        seq_std = statistics.pstdev(dataset)
        seq_elapsed_ms = (time.perf_counter() - t_seq_start) * 1000.0

        assert global_count == config["dataset_size"], "Count mismatch!"
        assert global_sum == seq_sum, "Sum mismatch!"
        assert global_min == seq_min, "Min mismatch!"
        assert global_max == seq_max, "Max mismatch!"
        assert math.isclose(global_std, seq_std, rel_tol=1e-9, abs_tol=1e-9), (
            "Standard deviation mismatch!"
        )

        print("-" * 68)
        for rep in sorted(all_reports, key=lambda r: r["rank"]):
            print(
                f"Rank {rep['rank']:>2} | PID {rep['pid']:<6} | "
                f"items={rep['items']:>7,} | local_sum={rep['local_sum']:>14,} | "
                f"compute={rep['compute_ms']:>6.2f} ms"
            )
        print("-" * 68)
        print(f"Verified items     : {global_count:,}")
        print(f"Min / Max          : {global_min:,} / {global_max:,}")
        print(f"Sum / Mean         : {global_sum:,} / {global_mean:,.2f}")
        print(f"Pop. Std Dev       : {global_std:,.4f}")
        print(f"MPI total elapsed  : {parallel_elapsed_ms:.2f} ms (incl. IPC/pickle)")
        print(f"Sequential baseline: {seq_elapsed_ms:.2f} ms")
        print("Status             : All MPI collective results verified.")


if __name__ == "__main__":
    main()