# Parallel & Distributed Computing (PDC)

Coursework implementations in Python for **Parallel & Distributed Computing** at **UIT University**, adapted and expanded from the [*Python Parallel Programming Cookbook (Second Edition)*](https://github.com/PacktPublishing/Python-Parallel-Programming-Cookbook-Second-Edition) by Packt Publishing.

**Author:** Muhammad Fahaz Khan (`24SP-047-CS`)  
**Reference Book Repository:** [`PacktPublishing/Python-Parallel-Programming-Cookbook-Second-Edition`](https://github.com/PacktPublishing/Python-Parallel-Programming-Cookbook-Second-Edition)

---

## Chapters & Implementations

| Chapter | Topic | Repository / File | Key Enhancements |
| :--- | :--- | :--- | :--- |
| **Chapter 1** | Separate Project (Calculator Web App) | [`SHADOWRULIN/OmniCalc`](https://github.com/SHADOWRULIN/OmniCalc) ([Live Demo](https://shadowrulin.github.io/OmniCalc/)) | Responsive standard & scientific calculator deployed via GitHub Pages |
| **Chapter 2** | Thread-Based Parallelism | [`Chapter 2/`](./Chapter%202) · `thread_synchronization_semaphore.py` | Enhanced producer-consumer using semaphores and mutex synchronization |
| **Chapter 3** | Process-Based Parallelism | [`Chapter 3/`](./Chapter%203) · `process_queue_producer_consumer.py` | Bounded `JoinableQueue` multi-process producer-consumer with poison-pill shutdown |
| **Chapter 4** | Message Passing (`mpi4py`) | [`Chapter 4/`](./Chapter%204) · `mpi_collective_dataset_stats.py` | Combined `bcast`, `scatter`, `reduce`, and `gather` stats verified vs. sequential baseline |
| **Chapter 5** | Asynchronous Programming | *Skipped* | Not covered in course syllabus |
| **Chapter 6** | Distributed Python | [`Chapter 6/`](./Chapter%206) · `distributed_socket_task_server.py` | Multi-threaded TCP task server (custom newline-delimited JSON task protocol), validation, and concurrent client |
| **Chapter 7** | Cloud Computing & Containers | [`Chapter 7/`](./Chapter%207) · `cloud_parallel_microservice.py` & `Dockerfile` | Stdlib parallel REST microservice (`/health`, `/ready`, `/metrics`, `/compute`) + non-root `Dockerfile` |

---

## Prerequisites

- **Python 3.10+** (required for `X | Y` union type syntax)
- **Chapters 2, 3, 6 & 7 (self-test):** Python standard library only (no `pip install` needed)
- **Chapter 4:** Microsoft MPI (`mpiexec`) + `mpi4py`
- **Chapter 7 (container build, optional):** Docker

---

## Quick Run Commands (PowerShell)

```powershell
# Chapter 2 & 3
python "Chapter 2/thread_synchronization_semaphore.py"
python "Chapter 3/process_queue_producer_consumer.py"

# Chapter 4 (requires Microsoft MPI + mpi4py on Windows)
mpiexec -n 4 python "Chapter 4/mpi_collective_dataset_stats.py"

# Chapter 6 (zero external dependencies)
python "Chapter 6/distributed_socket_task_server.py"

# Chapter 7 (offline self-test, zero external dependencies)
python "Chapter 7/cloud_parallel_microservice.py" --mode self-test
```

*(For Chapter 7 Docker build/run commands and Chapter 4 MS-MPI setup details, see each chapter's own `README.md`.)*

---

## Note on Source Attribution & License

The Python scripts in this repository are adapted and extended implementations written for academic coursework—**not** verbatim copies of the original textbook scripts—drawing conceptually from Packt Publishing's MIT-licensed [*Python Parallel Programming Cookbook (Second Edition)*](https://github.com/PacktPublishing/Python-Parallel-Programming-Cookbook-Second-Edition).

Licensed under the [MIT License](./LICENSE).