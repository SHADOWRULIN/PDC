# Parallel & Distributed Computing – Assignment (Chapter 4)
**Topic:** Message Passing & Collective Communications (`mpi4py`)  
**Implementation:** Distributed Dataset Statistics using `bcast`, `scatter`, `reduce`, and `gather`

---

## 1. Overview
This project is an academic submission for the **Parallel & Distributed Computing (PDC)** course, adapted from the collective communication concepts (`mpi4py`) in the *Python Parallel Programming Cookbook (Second Edition)* by Packt Publishing.

Unlike thread-based programs (shared memory) or single-machine `multiprocessing` queues, **Message Passing Interface (MPI)** runs independent processes that exchange data strictly via messages across one or multiple nodes. This implementation coordinates arbitrary MPI ranks to calculate exact descriptive statistics (`count`, `min`, `max`, `sum`, `mean`, and population `std dev`) and verifies every result against sequential Python on Rank 0.

---

## 2. Key Modifications & Enhancements
1. **Multi-Collective Pipeline (`bcast` → `scatter` → `reduce` → `gather`)**
   - Combines four core MPI collective operations inside one workflow instead of running isolated single-call demos.
   - Uses a two-pass reduction: Pass 1 reduces `SUM`, `MIN`, and `MAX` to Rank 0; Rank 0 broadcasts the global mean back to all ranks; Pass 2 reduces squared deviations for exact population standard deviation.
2. **Dynamic Even Chunking (Any Rank Count)**
   - Uses `divmod` slicing (`split_evenly`) so uneven process counts (such as `-n 3`, `-n 5`, or `-n 7`) split the 100,000-element dataset within a 1-item tolerance without dropping records.
3. **Zero Extra Numerical Dependencies**
   - Uses pure Python lists and `mpi4py` lowercase collective methods (`bcast`, `scatter`, `reduce`, `gather`), avoiding any `numpy` requirement.
4. **Synchronized Timing & Per-Rank Observability**
   - Synchronizes all ranks with `comm.Barrier()` before timing with `MPI.Wtime()`, measures pure local compute time per rank, and prints an ordered per-rank table including OS PIDs.
5. **Automated Correctness Verification**
   - Compares distributed MPI totals against a sequential baseline on Rank 0 using exact assertions and `math.isclose(..., rel_tol=1e-9)`.

---

## 3. Comparison vs. Basic Collective Examples

| Feature | Basic `mpi4py` Collective Demo | Modified Implementation |
| :--- | :--- | :--- |
| Collectives used | Single isolated call (e.g., `scatter` only) | Full pipeline: `bcast`, `scatter`, `reduce`, `gather` |
| Process count support | Often assumes fixed `-n` matching list length | Works with any `-n >= 1` via `divmod` splitting |
| Statistics computed | Simple echo or single sum | `count`, `min`, `max`, `sum`, `mean`, exact `std dev` |
| Observability | Unordered prints from each rank | Barrier-synced timing, gathered per-rank table with PIDs |
| Correctness check | Manual visual inspection | Exact `assert` + `math.isclose` vs. sequential Python |

---

## 4. Prerequisites & How to Run
- **Python 3.10+** (required for `X | Y` union type syntax)

### Prerequisites (Windows)
1. Download and install the standalone **Microsoft MPI (MS-MPI)** runtime (`msmpisetup.exe`) from the Microsoft Download Center or Microsoft's GitHub releases (no Microsoft Store or `winget` needed), then restart VS Code so `mpiexec` is added to `PATH`.
2. Install `mpi4py`:
   ```powershell
   pip install mpi4py
   ```
   *(On Linux/WSL, install `openmpi-bin` and `libopenmpi-dev` before running `pip install mpi4py`.)*

### Run from the `Chapter 4` folder
```powershell
mpiexec -n 4 python mpi_collective_dataset_stats.py
```

Try testing an uneven rank count as well:
```powershell
mpiexec -n 3 python mpi_collective_dataset_stats.py
```

**Expected verified values (`DATASET_SIZE = 100,000`):**
- `Verified items     : 100,000`
- `Min / Max          : 1 / 100,000`
- `Sum / Mean         : 5,000,050,000 / 50,000.50`
- `Pop. Std Dev       : 28,867.5135`
- `Status             : All MPI collective results verified.`

> **Performance note:** For 100,000 lightweight integers on one laptop, Python pickling and IPC overhead can make `MPI total elapsed` slower than the sequential baseline. MPI outperforms sequential code when per-rank computation is much heavier or distributed across multiple machines.

---

## 5. Author & Source Credit
- **Author:** Muhammad Fahaz Khan (`24SP-047-CS`), UIT University
- **Original Source:** *Python Parallel Programming Cookbook (Second Edition)* — Packt Publishing (MIT License)