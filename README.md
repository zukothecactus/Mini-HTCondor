# Mini-HTCondor

A ground-up Python re-implementation of the core HTCondor batch scheduling system, built as a learning project for CERN internship applications. Mini-HTCondor faithfully reproduces the fundamental scheduling, fault-tolerance, and data-management subsystems of the production HTCondor system used at CERN to power the Worldwide LHC Computing Grid (WLCG).

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Feature Comparison: Mini-HTCondor vs. Real HTCondor](#feature-comparison-mini-htcondor-vs-real-htcondor)
- [Performance & Load Benchmarks](#performance--load-benchmarks)
- [Feature Deep-Dives](#feature-deep-dives)
  1. [ClassAd Matchmaking Engine](#1-classad-matchmaking-engine)
  2. [Bilateral ClassAds — START & RANK](#2-bilateral-classads--start--rank)
  3. [Fair-Share Scheduling & Backfilling](#3-fair-share-scheduling--backfilling)
  4. [Dynamic Partitionable Slots (Worker Multi-Tenancy)](#4-dynamic-partitionable-slots-worker-multi-tenancy)
  5. [File Sandboxing & Artifact Transport](#5-file-sandboxing--artifact-transport)
  6. [Write-Ahead Log with Crash-Safe Compaction (job_queue.log)](#6-write-ahead-log-with-crash-safe-compaction-job_queuelog)
  7. [Mini-DAGMan](#7-mini-dagman)
  8. [Job Preemption & Graceful Eviction](#8-job-preemption--graceful-eviction)
  9. [Job Checkpointing & Self-Healing (Standard Universe)](#9-job-checkpointing--self-healing-standard-universe)
  10. [Flocking (Multi-Master Federation)](#10-flocking-multi-master-federation)
  11. [Data Locality & CVMFS Emulation](#11-data-locality--cvmfs-emulation)
  12. [Real-Time Log Streaming (condor_tail)](#12-real-time-log-streaming-condor_tail)
  13. [Cluster Observability & Control CLI](#13-cluster-observability--control-cli)
  14. [Client Submit CLI (submit.py)](#14-client-submit-cli-submitpy)
  15. [Prometheus Metrics & Observability](#15-prometheus-metrics--observability)
- [Getting Started](#getting-started)
- [Project Structure](#project-structure)

---

## Architecture Overview

Mini-HTCondor is structured around the same three-tier daemon model that HTCondor uses in production, compressed into a small set of Python processes communicating over HTTP and WebSocket.

```
┌────────────────────────────────────────────────────────────────────────┐
│                        MASTER (master.py)                              │
│  ┌────────────────┐  ┌──────────────────┐  ┌──────────────────────┐   │
│  │  Collector     │  │  Negotiator      │  │  Schedd              │   │
│  │  /status/      │  │  /jobs/next      │  │  /jobs  POST/PUT     │   │
│  │  workers       │  │  ClassAd match   │  │  WAL + spool.json    │   │
│  │  jobs          │  │  Fair-Share sort │  │  job_queue.log       │   │
│  └────────────────┘  └──────────────────┘  └──────────────────────┘   │
│  ┌────────────────────────────────────────────────────────────────┐    │
│  │  Reconciliation Loop (asyncio background task, 5s interval)    │    │
│  │  • Heartbeat lease expiry → worker DEAD → job re-queue         │    │
│  │  • Flocking cycle: dispatch starved jobs to peer Masters       │    │
│  │  • Flocked job poll: recover missed completion webhooks        │    │
│  └────────────────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────────────────┘
              │  REST + WebSocket (HTTP/WS)
  ┌───────────┴─────────────────────────────────────────┐
  │                   WORKER (worker.py)                │
  │  • Heartbeat daemon (5s)   • Control WebSocket      │
  │  • Job polling loop        • Docker execution       │
  │  • CVMFS bind mount        • Log streaming          │
  │  • Checkpoint upload       • Graceful eviction      │
  └─────────────────────────────────────────────────────┘
              │
  ┌───────────┴────────────────────────────────┐
  │            CLIENT (submit.py)              │
  │  condor_submit  condor_q  condor_status    │
  │  condor_hold  condor_rm  condor_tail       │
  └────────────────────────────────────────────┘
```

| Mini-HTCondor Component | Real HTCondor Daemon | Role |
|---|---|---|
| `master.py` (Collector routes) | `condor_collector` | Receives and stores worker heartbeats / ClassAds |
| `master.py` (`/jobs/next`) | `condor_negotiator` | Bilateral ClassAd evaluation, Fair-Share, backfilling |
| `master.py` (job CRUD + WAL) | `condor_schedd` | Job queue, state machine, WAL (`job_queue.log`) |
| `worker.py` | `condor_startd` | Resource advertisement, Docker execution, eviction |
| `submit.py` | `condor_submit` / `condor_q` | `.sub` file parser, CLI |

---

## Feature Comparison: Mini-HTCondor vs. Real HTCondor

| Feature | Real HTCondor | Mini-HTCondor | Notes |
|---|---|---|---|
| **ClassAd Matchmaking** | Full ClassAd language (C++ parser) | Python AST evaluator with Kleene 3-valued logic | Private-attribute guard, `UNDEFINED` propagation |
| **Bilateral ClassAds** | Job `Requirements` + Machine `START` + bilateral `RANK` | `job.requirements` + `worker.start_expression` + `worker.rank_expression` | Full bilateral handshake |
| **Fair-Share** | Group quotas via `GROUP_QUOTA` | Per-submitter CPU consumption tracking, priority sort | Multi-key sort: usage → rank → user_priority → FIFO |
| **Backfilling** | HTCondor's `MAXJOBRETIREMENTTIME` / backfill universe | Short-job (`estimated_runtime ≤ 600s`) slot reuse | Shadow-job reservation prevents long-job starvation |
| **DAGMan** | `condor_dagman` meta-scheduler | `depends_on` list in `Job` model, inline dependency check in negotiator | Sequential & fan-out DAGs supported |
| **Partitionable Slots** | `SLOT_TYPE_N`, dynamic slot splitting | Threaded worker: parallel `execute_job_thread` per job, fractional CPU/RAM deduction | True multi-tenancy per worker node |
| **File Sandboxing** | `condor_shadow` / `condor_starter` file transfer | `.tar.gz` multipart HTTP upload/download via SPOOL_DIR | Input, output, and checkpoint sandboxes |
| **Write-Ahead Log** | `job_queue.log` (opcodes 101/103) | `wal.py` — `NEW_JOB` / `SET_ATTR` / `DELETE_JOB` opcodes, fsync-backed, torn-tail truncation | Atomic `os.replace()` compaction |
| **Crash Recovery** | `condor_schedd` replays `job_queue.log` | `wal.recover()` on startup + post-boot orphan detection | Survives Master + Worker simultaneous crash |
| **Job Preemption** | `PREEMPTION_REQUIREMENTS`, `condor_vacate` | `estimated_runtime` polling loop, `SIGTERM` via `container.stop()` | 10s grace period before hard kill |
| **Checkpointing** | HTCondor Standard Universe (`checkpoint()` syscall) | Per-job `checkpoint_file` tarball, upload on eviction, re-inject on resume | Self-healing across arbitrary eviction chain |
| **Flocking** | `condor_schedd` → remote `condor_schedd` via `flock_to` | HTTP job dispatch to peer Masters + webhook callback + poll fallback | Hop-count guard, sandbox forwarding |
| **Data Locality** | CVMFS (`/cvmfs/cms.cern.ch`), local staging | Host-path bind mount as read-only Docker volume | Emulates CMS Open Data (`Run2012BC_DoubleMuParked_Muons.root`) |
| **Log Streaming** | `condor_tail` via `condor_shadow` | Duplex WebSocket pipeline: Worker → Master → Client | Multi-subscriber fan-out, EOF signalling |
| **CLI** | `condor_submit`, `condor_q`, `condor_status`, `condor_hold`, `condor_rm` | `submit.py` with identical semantic flags | `.sub` file parser + `Queue N` |
| **Metrics / Observability** | HTCondor MONIT / Elasticsearch exporters | Native Prometheus text-format `/metrics` endpoint | Histograms, counters, live gauges |
| **Transport** | Custom TCP (CEDAR protocol) | FastAPI (HTTP/1.1) + WebSocket | REST for control plane, WS for real-time channels |
| **Scale** | Hundreds of thousands of cores (WLCG) | Single-machine demo with Docker containers | Intentional scope reduction |

---

## Performance & Load Benchmarks

To validate scheduling throughput, tail latency, and multi-tenant fairness under load, Mini-HTCondor includes an automated load-testing harness (`benchmark.py`).

**Test Configuration:** `200 jobs` submitted across `16 simulated worker nodes` at `concurrency=32` against a live FastAPI/Uvicorn Master with synchronous disk `fsync` durability enabled.

### Throughput & Tail Latency

| Benchmark Workload | Throughput | p50 Latency | p95 Latency | p99 Latency |
| :--- | ---: | ---: | ---: | ---: |
| Concurrent Job Submission (`POST /jobs` + WAL `fsync`) | **183.9 jobs/s** | 156.52 ms | 189.94 ms | 221.61 ms |
| Bilateral ClassAd AST Matchmaking (`GET /jobs/next`) | **42.6 matches/s** | 164.46 ms | 385.04 ms | 499.85 ms |
| Write-Ahead Log Recovery (`job_queue.log` replay) | **17,031 jobs/s** | 14.68 ms *(total)* | — | — |

### Fair-Share Allocation Verification

To verify starvation resistance under contention, a multi-user wave was executed with `12` available worker slots contested simultaneously by one heavy consumer (`heavy_user`) and two equal-priority users (`alice`, `bob`):

- **Jain's Fairness Index:** **`1.0000`** *(where `1.0` represents mathematical optimum)*
- **Resulting Slot Allocation:** `{'heavy_user': 4, 'alice': 4, 'bob': 4}`

### Architectural & Bottleneck Analysis

- **Durability vs. Ingestion Rate (`183.9 jobs/s`):** Every `POST /jobs` request synchronously flushes and calls `os.fsync()` on `job_queue.log` before returning HTTP `200`. Latency is bounded by physical disk flush times rather than CPU, guaranteeing zero acknowledged job loss on sudden power failure.
- **AST Matchmaking Tail Latency (`42.6 matches/s`):** Evaluating bilateral ClassAd ASTs (`Requirements` + `START` + `RANK`) and sorting active queues by Fair-Share consumption sustains ~2,550 matches/min with a `164.46 ms` median latency. The `499.85 ms` p99 tail reflects single-process Python GIL and `asyncio` lock contention when 32 concurrent worker polls evaluate all 200 queued ClassAds simultaneously.
- **Sub-15ms Crash Recovery (`17,031 jobs/s`):** Sequential JSONL log replay (`wal.recover()`) reconstructs 250 persisted job ClassAds (`seq=1762`) in **`14.68 ms`**, enabling near-instantaneous `schedd` failover without an external database.
- 
---

## Feature Deep-Dives

### 1. ClassAd Matchmaking Engine

**File:** [`classad.py`](classad.py)

Real HTCondor represents every job and machine as a *ClassAd* — a list of typed `Attribute = Expression` pairs evaluated by a full C++ parser. Mini-HTCondor replaces this with a sandboxed Python AST evaluator that walks the parse tree of an arbitrary string expression, never calling `eval()` or importing user modules.

**Key implementation details:**
- `ClassAdASTEvaluator` extends `ast.NodeVisitor` and explicitly whitelists supported node types (`Constant`, `Name`, `Attribute`, `BinOp`, `BoolOp`, `Compare`, `IfExp`, `Subscript`). Any other AST node type raises a `ValueError`, closing the injection surface.
- **Three-valued Kleene logic:** An `UNDEFINED` singleton (analogous to HTCondor's `UNDEFINED` and `ERROR` values) propagates through all operators. `True AND UNDEFINED → UNDEFINED`, `True OR UNDEFINED → True`. This prevents a missing attribute from silently granting a match.
- **`is UNDEFINED` / `is not UNDEFINED`** meta-operators map to `ast.Is` / `ast.IsNot`, mirroring HTCondor's `=?=` and `=!=` operators.
- Private-attribute access (names beginning with `_`) is explicitly blocked in `visit_Attribute`.
- `dict.get(key[, default])` is the only whitelisted method call, retained for backward compatibility with `.sub` files.

**Example expression from `testing/test.sub`:**
```
worker.has_cvmfs == True and
'Run2012BC_DoubleMuParked_Muons' in worker.cached_datasets and
(worker.gpu_model is UNDEFINED or worker.gpu_model != "K80")
```
This expression references custom attributes advertised by the Worker's heartbeat, evaluates the CVMFS flag, checks a dataset cache list, and gracefully handles the case where a GPU model attribute is absent — all without any special-case code in the scheduler.

---

### 2. Bilateral ClassAds — START & RANK

**File:** [`master.py`](master.py) (`get_next_job`), [`worker.py`](worker.py) (`heartbeat_daemon`)

In real HTCondor, a match only occurs when **both** the job's `Requirements` expression and the machine's `START` expression evaluate to `True`. Additionally, both sides publish a `RANK` expression that breaks ties among multiple valid matches.

Mini-HTCondor implements the full bilateral handshake:

1. **Job side** (`job.requirements`): evaluated against the worker's ClassAd. Default ensures CPU and RAM fit.
2. **Worker side** (`worker.start_expression`): evaluated against the job's ClassAd. Workers advertise policies like `"job.submitter_id != 'untrusted'"`.
3. **Worker RANK** (`worker.rank_expression`): a float expression used to prefer certain jobs. The default rank in `worker.py` is:
   ```python
   "10.0 if 'Run2012BC_DoubleMuParked_Muons' in job.requirements else (5.0 / (job.estimated_runtime + 1))"
   ```
   This makes the worker strongly prefer CMS Open Data jobs (data locality optimization) and otherwise prefer shorter jobs — mirroring the real HTCondor RANK mechanics used to maximize cluster throughput.

The sort key in the negotiator is:
```python
compatible_jobs.sort(key=lambda j: (
    user_usage.get(j.submitter_id, 0),   # Fair-Share: least-used submitter first
    -evaluate_classad_float(worker.rank_expression, j, worker),  # Highest RANK first
    j.user_priority,                      # User-defined priority (lower = higher prio)
    j.created_at                          # FIFO fallback
))
```

---

### 3. Fair-Share Scheduling & Backfilling

**File:** [`master.py`](master.py) (`get_next_job`)

**Fair-Share:** Before matching, the negotiator computes each submitter's current CPU consumption across all `ASSIGNED` and `RUNNING` jobs. Jobs from submitters consuming the least resources are sorted to the front of the queue, preventing any single user from monopolizing the cluster — the same principle behind HTCondor's group accounting and ATLAS/CMS fair-share policies at CERN.

**Backfilling:** HTCondor uses backfilling to fill temporary resource gaps while a heavyweight job is waiting for a larger slot to free up. Mini-HTCondor implements this with a *shadow job* concept:

1. The first job that could *eventually* fit a worker (even if the worker is currently too busy) is recorded as `shadow_job` — the top-priority reservation for that worker.
2. Smaller jobs (`estimated_runtime ≤ 600s`) may run in the available fraction of the slot *now*, as long as they don't risk delaying the shadow job.
3. Any job with `estimated_runtime > 600s` that is not the shadow job is skipped, preventing long jobs from colonizing a slot reserved for an even bigger job.

---

### 4. Dynamic Partitionable Slots (Worker Multi-Tenancy)

**File:** [`worker.py`](worker.py)

Real HTCondor's partitionable slots allow a single physical machine to be split into multiple dynamic sub-slots, each running an independent job simultaneously. Mini-HTCondor decouples the heartbeat/polling loop from job execution by dispatching each accepted job to a new `threading.Thread`. The Master tracks `offered_cpus_available` and `offered_ram_available` per worker and deducts resources on each assignment, restoring them on completion or eviction.

This means a 4-CPU / 8 GB worker can simultaneously host:
- One 2-CPU / 4 GB physics analysis job
- One 1-CPU / 1 GB data preprocessing job
- One 1-CPU / 2 GB Monte Carlo simulation job

...exactly mirroring how `condor_startd` manages dynamic sub-slots.

---

### 5. File Sandboxing & Artifact Transport

**Files:** [`master.py`](master.py) (spool endpoints), [`worker.py`](worker.py) (workspace), [`submit.py`](submit.py)

HTCondor's `condor_shadow` / `condor_starter` pair handles file staging: input files are transferred from the submit node to the execute node before the job starts, and output files are transferred back upon completion.

Mini-HTCondor implements the equivalent **three-sandbox model**:

| Sandbox | Trigger | Direction | Endpoint |
|---|---|---|---|
| **Input** | `transfer_input_files` in `.sub` | Client → Master → Worker | `POST /jobs/{id}/input` |
| **Output** | `transfer_output_files = true` | Worker → Master → Client | `POST /jobs/{id}/output` |
| **Checkpoint** | On graceful eviction | Worker → Master | `POST /jobs/{id}/checkpoint` |

`submit.py` packages all listed `transfer_input_files` into a single `.tar.gz` using Python's `tarfile` module, uploads it as a multipart form-data payload, and the Worker extracts it into an isolated `worker_workspaces/{job_id}/` directory that is bind-mounted into the Docker container at `/workspace`. On normal completion (`exit_code == 0` and not terminated/evicted), the Worker re-archives `/workspace` and uploads it via `POST /jobs/{id}/output?worker_id=<worker_id>`. If the upload fails (non-200), the Worker reports the job `FAILED` rather than silently marking it `COMPLETED`.

To prevent lease-expired zombie workers from overwriting a newer attempt's artifacts, `POST /jobs/{id}/output` verifies that the job is in `ASSIGNED` or `RUNNING` state (and matches `worker_id` when supplied), streams the payload to a per-request `.tmp` file, and re-verifies state and ownership under `state_lock` right before atomically committing via `os.replace()` (returning HTTP 409 on conflict).

---

### 6. Write-Ahead Log with Crash-Safe Compaction (job_queue.log)

**File:** [`wal.py`](wal.py)

HTCondor's `condor_schedd` maintains a `job_queue.log` file — an append-only write-ahead log where every job state transition is durably flushed to disk before being applied in memory. If the schedd crashes, it replays the log on restart to reconstruct the exact queue state.

Mini-HTCondor's `JobQueueWAL` class is a direct reimplementation of this design:

- **`NEW_JOB`** opcode: records the full initial job ClassAd (analogous to HTCondor opcode 101).
- **`SET_ATTR`** opcode: records only the mutated fields (analogous to opcode 103), minimizing I/O.
- **`DELETE_JOB`** opcode: marks a job as permanently removed.
- Every append calls `file.flush()` + `os.fsync()` before returning, guaranteeing durability even if the OS buffers the write.
- **Torn-tail detection:** On recovery, any line that lacks a trailing newline or contains invalid JSON is treated as a partial write from a crash. The file is truncated to the last valid byte offset using `f.seek()` + `f.truncate()` + `os.fsync()`.
- **Atomic compaction:** When the number of uncompacted operations exceeds `compaction_threshold` (default: 100), the WAL rewrites the current in-memory job state to a `.tmp` file, fsyncs it, then replaces the live log via `os.replace()` — which is atomic on both POSIX and Windows NTFS, preventing a corrupt log file if the process is killed mid-compaction.

**Post-boot orphan detection:** After the Master restarts and WAL recovery completes, the reconciliation loop detects jobs in `ASSIGNED` or `RUNNING` state whose assigned worker never re-registered (the worker died while Master was offline) and re-queues them.

---

### 7. Mini-DAGMan

**File:** [`master.py`](master.py) (`get_next_job`), [`models.py`](models.py)

HTCondor's `condor_dagman` is a meta-scheduler that manages workflows expressed as Directed Acyclic Graphs, ensuring each node job only starts after all its parent jobs have completed successfully.

Mini-HTCondor integrates DAGMan semantics directly into the negotiator's eligibility filter. Each `Job` carries a `depends_on: List[str]` field listing parent job IDs. During matchmaking:

```python
dependencies_met = all(
    (parent := jobs.get(parent_id)) is not None
    and parent.status == JobStatus.COMPLETED
    for parent_id in job.depends_on
)
if not dependencies_met:
    continue
```

If a parent job **fails**, all dependent child jobs are immediately transitioned to `HELD` with a `hold_reason` explaining the blocked parent — preventing wasted cluster cycles on a workflow that is guaranteed to fail. The same propagation logic is applied to jobs arriving from flocked peer Masters, maintaining DAG integrity across federated clusters.

---

### 8. Job Preemption & Graceful Eviction

**File:** [`worker.py`](worker.py) (`execute_job_thread`)

Real HTCondor can evict (vacate) a running job when the machine owner reclaims the machine or when a higher-priority job needs the slot. The vacate sequence sends `SIGTERM` to the job, waits for a configurable `MAXJOBRETIREMENTTIME`, then sends `SIGKILL`.

Mini-HTCondor's execution thread runs an active monitoring loop instead of a blocking `container.wait()`:

```python
while True:
    container.reload()
    if container.status in ["exited", "dead"]:
        result = container.wait()
        break
    elapsed_time = time.time() - start_time
    if (elapsed_time > runtime_limit or job_id in vacated_by_master) and not evicted:
        threading.Thread(target=container.stop, kwargs={"timeout": grace_period}).start()
        evicted = True
    time.sleep(2)
```

Two eviction triggers exist:
1. **Autonomous preemption:** `elapsed_time > estimated_runtime` — the job exceeded its declared time slice.
2. **Master-initiated vacate:** The Master sends a `vacate_job` message over the control WebSocket (triggered by `condor_hold` or resource reclamation), which the Worker handles by calling `container.stop(timeout=10)`.

The Worker sets `entrypoint=["/bin/sh", "-c"]` and `command=[f"exec {command}"]` when launching containers — deterministically overriding any custom image `ENTRYPOINT` while making the target process PID 1 inside the container so it receives `SIGTERM` directly (avoiding `/bin/sh` signal swallowing). Before starting a container, `worker.py` checks `docker_client.images.get(image)` locally before falling back to `images.pull(image)` so locally built images work without a remote registry, and initializes the Docker client lazily (`get_docker_client()`) so importing `worker.py` in tests does not require a running Docker daemon.

---

### 9. Job Checkpointing & Self-Healing (Standard Universe)

**Files:** [`worker.py`](worker.py), [`master.py`](master.py), [`testing/checkpoint_test.sub`](testing/checkpoint_test.sub)

HTCondor's Standard Universe allows jobs to periodically write checkpoints via the `checkpoint()` system call. If the job is vacated, HTCondor restores the last checkpoint on the next execution attempt, allowing long-running jobs to survive arbitrary eviction cycles.

Mini-HTCondor implements the equivalent at the application level:

1. The user's script writes a `checkpoint.json` (or any file named in `checkpoint_file`) to `/workspace` periodically.
2. On graceful eviction, the Worker tarballs that file and uploads it to the Master's spool (`POST /jobs/{id}/checkpoint`).
3. The Master sets `has_checkpoint = True` and re-queues the job.
4. On the next dispatch, the Worker downloads the checkpoint tarball and extracts it into the new workspace before starting the container.
5. The user script detects the checkpoint file on startup and resumes from the saved state.

The test script `script_checkpoint.py` demonstrates this by counting iterations — after each eviction cycle, it reads the previous count from `checkpoint.json` and increments from there, eventually completing the full workload across multiple interrupted runs.

---

### 10. Flocking (Multi-Master Federation)

**File:** [`master.py`](master.py) (flocking functions), [`testing/flock_test.py`](testing/flock_test.py)

HTCondor flocking allows a `condor_schedd` to submit jobs to a remote `condor_schedd` in a different administrative domain when the local pool is too busy. This is the mechanism behind cross-site resource sharing in the WLCG.

Mini-HTCondor implements flocking in `_run_flocking_cycle()`:

1. **Starvation detection:** A QUEUED job that has been waiting longer than `FLOCK_WAIT_THRESHOLD` seconds (default: 30s) and cannot run on any live local worker becomes a flock candidate.
2. **Peer selection:** `_select_flock_peer()` queries the `/status/workers` endpoint of each peer Master, reconstructs remote `Worker` models, and runs the full bilateral ClassAd evaluation (including `START` and `RANK` expressions) against remote slots. The peer with the highest-ranking compatible slot wins.
3. **Job dispatch:** `_dispatch_job_to_peer()` serializes the job to the remote Master via `POST /jobs`, then uploads the input and checkpoint sandboxes if present. The local job transitions to `FLOCKED` state.
4. **Result delivery:** The remote Master fires a webhook to `POST /flock/callback/{origin_job_id}` on completion. If the webhook is missed (network partition), the reconciliation loop polls the remote Master directly and replays the result.
5. **Sandbox retrieval:** If the remote job produced an output sandbox, the Origin Master streams it back via `GET /jobs/{remote_id}/output`.
6. **Hop-count guard:** `hop_count` is incremented on each flock and checked against `max_hops` (default: 1), preventing infinite forwarding loops.
7. **DAG propagation:** If a flocked job fails, its dependent children on the Origin Master are immediately held.

---

### 11. Data Locality & CVMFS Emulation

**File:** [`worker.py`](worker.py) (`LOCAL_DATASET`, `execute_job_thread`)

CERN's Virtual Machine File System (CVMFS) distributes multi-terabyte software and dataset repositories across the WLCG without copying data to each worker node. The CMS experiment's Open Data, including the muon dataset used in Run 2 analyses (`Run2012BC_DoubleMuParked_Muons.root`), is served this way. HTCondor ClassAds allow jobs to require workers that have specific datasets cached locally, avoiding network transfers.

Mini-HTCondor emulates this by:

1. **Dynamic worker advertisement:** `worker.py` inspects `SHARED_DATA_DIR` (defaults to `./shared_cvmfs_data`) and advertises `has_cvmfs` and `cached_datasets` (the `.root` file stems actually present on disk) in its heartbeat ClassAd, preventing false matches onto workers without the dataset.
2. **Job matching:** A `.sub` file or REST job payload can require `'Run2012BC_DoubleMuParked_Muons' in worker.cached_datasets` in its `requirements` expression, so the job only lands on a worker with the data.
3. **Bind mount injection:** When `SHARED_DATA_DIR` exists, the Worker dynamically bind-mounts it read-only (`mode: 'ro'`) at `/mnt/cvmfs/cms_open_data` inside the container — bypassing per-job network transfers.
4. **RANK affinity:** The Worker's default rank expression assigns a score of `10.0` to jobs that reference the CMS dataset, making data-local scheduling strongly preferred over network-based alternatives.

---

### 12. Real-Time Log Streaming (condor_tail)

**Files:** [`master.py`](master.py) (WebSocket endpoints), [`worker.py`](worker.py) (`stream_container_logs`), [`submit.py`](submit.py) (`tail_job`)

HTCondor's `condor_tail` command streams the live stdout/stderr of a running job from the execute node back to the user's terminal.

Mini-HTCondor implements this as a three-node WebSocket pipeline:

```
Worker ──[log_chunk/log_eof]──► Master ──[text frames]──► Client
       ◄──[start_tail/stop_tail]──      
```

1. Each Worker maintains a persistent bidirectional **control WebSocket** to the Master (`/ws/worker/{id}`).
2. When a client runs `submit.py --tail <job_id>`, it opens a **tail WebSocket** to `/ws/jobs/{job_id}/stream`.
3. The Master registers a per-subscriber `asyncio.Queue` and sends `{"action": "start_tail"}` over the Worker's control channel.
4. The Worker launches a background thread that calls `container.logs(stream=True, follow=True)` and forwards each Docker log chunk as a JSON `log_chunk` message.
5. The Master's control endpoint fans out each chunk to all subscribed client queues.
6. A `log_eof` message signals container exit; `stop_tail` is sent if no more clients are watching.

Multiple clients can tail the same job simultaneously. If the Worker disconnects mid-stream, the Master sends a disconnect notice to all waiting clients and unblocks their queues.

---

### 13. Cluster Observability & Control CLI

**File:** [`submit.py`](submit.py)

| CLI Flag | HTCondor Equivalent | Description |
|---|---|---|
| `submit.py test.sub` | `condor_submit test.sub` | Parse `.sub` file and submit jobs |
| `submit.py --q` | `condor_q` | Tabular job queue with status, runtime, retries, worker, hold reason |
| `submit.py --status` | `condor_status` | Worker pool: CPUs, RAM, heartbeat age, START expression, ClassAd attributes |
| `submit.py --tail <id>` | `condor_tail <id>` | Real-time Docker log stream |
| `submit.py --hold <id>` | `condor_hold <id>` | Move job to HELD state, signal running container |
| `submit.py --release <id>` | `condor_release <id>` | Re-queue a held job |
| `submit.py --rm <id>` | `condor_rm <id>` | Remove/cancel job, kill container |
| `submit.py --fetch-output <id>` | *(manual)* | Download output `.tar.gz` sandbox |

The `--q` output includes flocked job routing: a job in `FLOCKED` state shows `flock@<peer_host>` in the Worker column, mirroring how HTCondor indicates remote schedd routing.

---

### 14. Client Submit CLI (submit.py)

**File:** [`submit.py`](submit.py) (`parse_sub_file`, `submit_jobs`)

`submit.py` parses native HTCondor `.sub` file syntax, translating each directive into the equivalent REST payload for the Master API.

```
# test.sub
docker_image           = python:3.10-slim
executable             = python
arguments              = script.py
request_cpus           = 2.0
request_memory         = 1024.0
estimated_runtime      = 300
requirements           = worker.has_cvmfs == True and \
                         'Run2012BC_DoubleMuParked_Muons' in worker.cached_datasets
transfer_input_files   = script.py
transfer_output_files  = true
Queue 5
```

The `Queue N` directive causes the CLI to submit N independent job instances in a loop, each uploading its own input sandbox tarball. Jobs that declare `transfer_input_files` are submitted in `SPOOLING` state and transition to `QUEUED` automatically once the sandbox upload completes — matching HTCondor's spooling semantics exactly.

---

### 15. Prometheus Metrics & Observability

**File:** [`metrics.py`](metrics.py)

The Master exposes a `/metrics` endpoint returning Prometheus-compatible text-format output, scraped by any standard Prometheus server or Grafana agent.

| Metric | Type | Description |
|---|---|---|
| `mini_htcondor_jobs_state{status}` | Gauge | Live job count per lifecycle state |
| `mini_htcondor_workers_state{status}` | Gauge | Worker count by IDLE/BUSY/DEAD |
| `mini_htcondor_cluster_cpus_total` | Gauge | Total offered CPUs across live workers |
| `mini_htcondor_cluster_cpu_utilization_ratio` | Gauge | Fraction of CPUs currently allocated |
| `mini_htcondor_cluster_ram_mb_total` | Gauge | Total offered RAM across live workers |
| `mini_htcondor_cluster_ram_utilization_ratio` | Gauge | Fraction of RAM currently allocated |
| `mini_htcondor_job_submissions_total` | Counter | Total jobs submitted |
| `mini_htcondor_matchmaking_cycles_total{result}` | Counter | Negotiation outcomes |
| `mini_htcondor_matchmaking_duration_seconds` | Histogram | ClassAd evaluation + Fair-Share sort latency |
| `mini_htcondor_wal_appends_total{op}` | Counter | WAL records by opcode |
| `mini_htcondor_wal_compactions_total` | Counter | Atomic log compaction events |
| `mini_htcondor_wal_fsync_duration_seconds` | Histogram | Disk fsync latency per WAL append |
| `mini_htcondor_job_evictions_total{checkpoint_saved}` | Counter | Graceful SIGTERM evictions |
| `mini_htcondor_flocked_jobs_total{event}` | Counter | Federation spillover events |

The `ClusterMetricsRegistry` class and `HistogramMetric` / `CounterMetric` implementations are written from scratch (no `prometheus_client` dependency) to demonstrate understanding of the Prometheus data model.

**Sample `GET /metrics` exposition output:**
```text
# HELP mini_htcondor_jobs_state Current number of jobs in each lifecycle state.
# TYPE mini_htcondor_jobs_state gauge
mini_htcondor_jobs_state{status="COMPLETED"} 21
# HELP mini_htcondor_workers_state Current number of registered workers by state.
# TYPE mini_htcondor_workers_state gauge
mini_htcondor_workers_state{status="IDLE"} 2
# HELP mini_htcondor_wal_fsync_duration_seconds Disk fsync latency per WAL append.
# TYPE mini_htcondor_wal_fsync_duration_seconds histogram
```

---

## Getting Started

### Prerequisites

- Python 3.13+
- Docker Engine running
- [`uv`](https://github.com/astral-sh/uv) package manager

### Installation

```bash
git clone <repo>
cd Mini-HTCondor
uv sync
```

### Running the Cluster

**1. Start the Master node:**
```bash
uv run python master.py
# Listening on http://localhost:8000
```

**2. Start one or more Worker nodes** (each in its own terminal):
```bash
uv run python worker.py

# Second worker on the same machine (different terminal):
uv run python worker.py
```

**3. Submit a job:**
```bash
# Navigate to the testing/ directory first
cd testing
uv run python ../submit.py test.sub
```

**4. Monitor the cluster:**
```bash
# Job queue
uv run python submit.py --q

# Worker status
uv run python submit.py --status

# Tail live logs of a running job
uv run python submit.py --tail <job_id>
```

### Running a Flocked Cluster

```bash
# Terminal 1 — Master A (origin)
SPOOL_DIR=spool_files_a PORT=8000 FLOCK_NODES=http://localhost:8001 \
  uv run python master.py

# Terminal 2 — Master B (peer)
SPOOL_DIR=spool_files_b PORT=8001 FLOCK_NODES=http://localhost:8000 \
  uv run python master.py

# Terminal 3 — Worker connected to Master B
MASTER_URL=http://localhost:8001 uv run python worker.py

# Terminal 4 — Submit to Master A (jobs will flock to B after 30s if no local workers)
uv run python submit.py testing/test.sub
```

### Running Benchmarks & Scraping Metrics

With a Master node running on `http://localhost:8000`:

```bash
# Run the concurrency, matchmaking, Fair-Share, and WAL recovery benchmark suite
uv run python benchmark.py

# Scrape live Prometheus metrics (use curl.exe on Windows PowerShell to avoid Invoke-WebRequest HTML parsing)
curl -s http://localhost:8000/metrics

# Run the unit and integration test suites
uv run pytest testing/
```

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `MASTER_URL` | `http://localhost:8000` | Worker/client target Master |
| `PORT` | `8000` | Master listening port |
| `SPOOL_DIR` | `spool_files` | Directory for job sandbox files and WAL |
| `FLOCK_NODES` | *(empty)* | Comma-separated peer Master URLs |
| `FLOCK_WAIT_THRESHOLD` | `30` | Seconds before a starved job is flocked |
| `SELF_MASTER_URL` | `http://localhost:8000` | This Master's public URL (for flock callbacks) |
| `WORKER_START_EXPR` | `True` | Worker policy expression |
| `WORKER_RANK_EXPR` | *(CVMFS-preferring expression)* | Worker RANK expression |
| `SHARED_DATA_DIR` | `./shared_cvmfs_data` | Host directory bind-mounted read-only at `/mnt/cvmfs/cms_open_data` |

### Running Tests

```bash
uv run python -m pytest -q
```

---

## Project Structure

```
Mini-HTCondor/
├── master.py           # Central Manager: Collector + Negotiator + Schedd
├── worker.py           # Execute node: Docker runner, heartbeat, eviction
├── submit.py           # Client CLI: condor_submit/q/status/tail/hold/rm
├── classad.py          # Sandboxed AST-based ClassAd expression evaluator
├── wal.py              # Write-Ahead Log: job_queue.log with fsync + compaction
├── models.py           # Pydantic data models: Job, Worker, request types
├── metrics.py          # Prometheus text-format metrics registry
├── benchmark.py        # Load testing harness
├── testing/
│   ├── test.sub               # CVMFS + ClassAd matchmaking demo
│   ├── checkpoint_test.sub    # Eviction + checkpoint + self-healing demo
│   ├── cvmfs_test.sub         # Data locality bind-mount demo
│   ├── script.py              # Workload script for test.sub
│   ├── script_checkpoint.py   # Stateful script for checkpoint demo
│   ├── script_cvmfs.py        # CVMFS dataset access demo
│   ├── classad_test.py        # Pytest suite for ClassAd evaluator
│   ├── flock_test.py          # Pytest suite for flocking logic
│   └── worker_output_test.py  # Pytest suite for worker Docker/CVMFS & 409 output ownership checks
├── spool_files/        # Runtime: input/output/checkpoint sandboxes + WAL
├── shared_cvmfs_data/  # Emulated CVMFS dataset mount point
├── worker_workspaces/  # Per-job isolated execution directories (auto-cleaned)
└── pyproject.toml
```
