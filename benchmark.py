import argparse
import asyncio
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple


import httpx

from wal import JobQueueWAL


def _percentile(sorted_samples: List[float], pct: float) -> float:
    if not sorted_samples:
        return 0.0
    idx = min(len(sorted_samples) - 1, int(round((pct / 100.0) * (len(sorted_samples) - 1))))
    return sorted_samples[idx]


def _jains_fairness_index(allocations: List[float]) -> float:
    """Computes Jain's Fairness Index J = (sum(x_i))^2 / (n * sum(x_i^2)) in [1/n, 1.0]."""
    n = len(allocations)
    if n == 0:
        return 1.0
    total = sum(allocations)
    sq_sum = sum(x * x for x in allocations)
    if sq_sum == 0:
        return 1.0
    return (total * total) / (n * sq_sum)


async def _wait_for_server(url: str, timeout: float = 12.0) -> None:
    deadline = time.time() + timeout
    async with httpx.AsyncClient() as client:
        while time.time() < deadline:
            try:
                resp = await client.get(f"{url}/status/workers", timeout=1.0)
                if resp.status_code == 200:
                    return
            except Exception:
                await asyncio.sleep(0.2)
    raise RuntimeError(f"Master node at {url} did not become ready within {timeout}s.")


async def bench_submission_throughput(
    client: httpx.AsyncClient,
    base_url: str,
    num_jobs: int,
    concurrency: int,
) -> Tuple[float, List[float]]:
    """Phase 1: Concurrent REST job ingestion + fsync-backed WAL append throughput."""
    sem = asyncio.Semaphore(concurrency)
    latencies_ms: List[float] = []

    async def submit_one(idx: int) -> None:
        payload = {
            "job_id": f"bench-job-{idx:05d}",
            "docker_image": "python:3.10-slim",
            "command": f"python reconstruct.py --event-chunk {idx}",
            "required_cpus": 1.0,
            "required_ram": 512.0,
            "estimated_runtime": 120 if idx % 3 == 0 else 900,
            "submitter_id": f"physicist_{idx % 4}",
            "requirements": (
                "worker.has_cvmfs == True and "
                "'Run2012BC_DoubleMuParked_Muons' in worker.cached_datasets and "
                "worker.gpu_model is not 'K80'"
            ),
            "custom_attributes": {"experiment": "CMS", "dataset_tier": "AOD"},
        }
        async with sem:
            t0 = time.perf_counter()
            resp = await client.post(f"{base_url}/jobs", json=payload, timeout=15.0)
            resp.raise_for_status()
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)

    t_start = time.perf_counter()
    await asyncio.gather(*(submit_one(i) for i in range(num_jobs)))
    elapsed = time.perf_counter() - t_start
    throughput = num_jobs / elapsed
    return throughput, sorted(latencies_ms)


async def bench_matchmaking_throughput(
    client: httpx.AsyncClient,
    base_url: str,
    num_jobs: int,
    num_workers: int,
) -> Tuple[float, List[float]]:
    """Phase 2: Bilateral ClassAd AST matchmaking, Fair-Share, & backfilling throughput."""
    # Register virtual partitionable-slot workers
    for w_idx in range(num_workers):
        hb = await client.post(
            f"{base_url}/workers/bench-worker-{w_idx:03d}/heartbeat",
            json={
                "status": "IDLE",
                "offered_cpus": 16.0,
                "offered_ram": 32768,
                "start_expression": "job.required_cpus >= 1.0 and job.required_ram <= 16384",
                "rank_expression": (
                    "10.0 if job.experiment == 'CMS' else (5.0 / (job.estimated_runtime + 1))"
                ),
                "custom_attributes": {
                    "os_family": "el9",
                    "has_cvmfs": True,
                    "cached_datasets": ["Run2012BC_DoubleMuParked_Muons"],
                },
            },
            timeout=10.0,
        )
        hb.raise_for_status()

    latencies_ms: List[float] = []
    matched_count = 0
    lock = asyncio.Lock()

    async def worker_loop(w_idx: int) -> None:
        nonlocal matched_count
        worker_id = f"bench-worker-{w_idx:03d}"
        while True:
            t0 = time.perf_counter()
            resp = await client.get(f"{base_url}/jobs/next", params={"worker_id": worker_id}, timeout=15.0)
            dt_ms = (time.perf_counter() - t0) * 1000.0
            resp.raise_for_status()
            job = resp.json()
            if not job:
                break
            async with lock:
                latencies_ms.append(dt_ms)
                matched_count += 1
            # Immediately release slot (simulate instant completion) to measure pure scheduler speed
            upd = await client.put(
                f"{base_url}/jobs/{job['job_id']}",
                json={"status": "COMPLETED", "exit_code": 0},
                timeout=15.0,
            )
            upd.raise_for_status()

    t_start = time.perf_counter()
    await asyncio.gather(*(worker_loop(w) for w in range(num_workers)))
    elapsed = time.perf_counter() - t_start
    throughput = matched_count / elapsed if elapsed > 0 else 0.0
    return throughput, sorted(latencies_ms)


async def bench_fair_share_index(client: httpx.AsyncClient, base_url: str) -> Tuple[float, Dict[str, int]]:
    """Phase 3: Verifies multi-user Fair-Share scheduling using Jain's Fairness Index."""
    # Register a single 12-CPU worker so 3 users compete for 12 slots in the first wave
    await client.post(
        f"{base_url}/workers/fairshare-worker-01/heartbeat",
        json={
            "status": "IDLE",
            "offered_cpus": 12.0,
            "offered_ram": 24576,
            "start_expression": "True",
            "rank_expression": "0.0",
            "custom_attributes": {"has_cvmfs": True},
        },
    )

    users = {"heavy_user": 30, "alice": 10, "bob": 10}
    for user, count in users.items():
        for i in range(count):
            await client.post(
                f"{base_url}/jobs",
                json={
                    "job_id": f"fs-{user}-{i:02d}",
                    "docker_image": "python:3.10-slim",
                    "command": "echo test",
                    "required_cpus": 1.0,
                    "required_ram": 512.0,
                    "submitter_id": user,
                },
            )

    allocated_per_user = {u: 0 for u in users}
    for _ in range(12):
        resp = await client.get(f"{base_url}/jobs/next", params={"worker_id": "fairshare-worker-01"})
        job = resp.json()
        if not job:
            break
        allocated_per_user[job["submitter_id"]] += 1

    jfi = _jains_fairness_index([float(v) for v in allocated_per_user.values()])
    return jfi, allocated_per_user


async def run_benchmarks(args: argparse.Namespace) -> None:
    spawned_proc: Optional[subprocess.Popen] = None
    tmp_dir: Optional[str] = None

    if args.url:
        base_url = args.url.rstrip("/")
    else:
        port = 18099
        base_url = f"http://127.0.0.1:{port}"
        tmp_dir = tempfile.mkdtemp(prefix="mini_htcondor_bench_")
        project_root = Path(__file__).resolve().parent
        env = {
            **os.environ,
            "SPOOL_DIR": tmp_dir,
            "SELF_MASTER_URL": base_url,
            "FLOCK_NODES": "",
        }
        spawned_proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "master:app", "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(project_root),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    try:
        await _wait_for_server(base_url)
        print(f"\n=== Mini-HTCondor Benchmark Suite ({args.jobs} jobs, {args.workers} workers, concurrency={args.concurrency}) ===")

        async with httpx.AsyncClient() as client:
            sub_tput, sub_lats = await bench_submission_throughput(
                client, base_url, args.jobs, args.concurrency
            )
            match_tput, match_lats = await bench_matchmaking_throughput(
                client, base_url, args.jobs, args.workers
            )
            jfi, user_alloc = await bench_fair_share_index(client, base_url)

        wal_recovery_ms = 0.0
        recovered_records = 0
        if tmp_dir:
            t0 = time.perf_counter()
            recovered = JobQueueWAL(Path(tmp_dir)).recover()
            wal_recovery_ms = (time.perf_counter() - t0) * 1000.0
            recovered_records = len(recovered)

        print("\n--- Results Summary ---")
        print(
            f"1. Job Ingestion + WAL fsync : {sub_tput:7.1f} jobs/s | "
            f"p50={_percentile(sub_lats, 50):.2f}ms, p95={_percentile(sub_lats, 95):.2f}ms, p99={_percentile(sub_lats, 99):.2f}ms"
        )
        print(
            f"2. ClassAd Matchmaking       : {match_tput:7.1f} matches/s | "
            f"p50={_percentile(match_lats, 50):.2f}ms, p95={_percentile(match_lats, 95):.2f}ms, p99={_percentile(match_lats, 99):.2f}ms"
        )
        print(
            f"3. Fair-Share Wave (12 slots): Jain's Index = {jfi:.4f} (1.0 = ideal) | Allocation = {user_alloc}"
        )
        if tmp_dir:
            safe_recovery_sec = max(wal_recovery_ms / 1000.0, 1e-6)
            print(
                f"4. WAL Crash Recovery        : {recovered_records} jobs replayed in {wal_recovery_ms:.2f}ms "
                f"({(recovered_records / safe_recovery_sec):.0f} jobs/s)"
            )

        print("\n--- Markdown Table (Copy into README.md) ---")
        print("| Benchmark Workload | Throughput | p50 Latency | p95 Latency | p99 Latency |")
        print("| :--- | ---: | ---: | ---: | ---: |")
        print(
            f"| Concurrent Job Submission (`POST /jobs` + WAL `fsync`) | **{sub_tput:.1f} jobs/s** | "
            f"{_percentile(sub_lats, 50):.2f} ms | {_percentile(sub_lats, 95):.2f} ms | {_percentile(sub_lats, 99):.2f} ms |"
        )
        print(
            f"| Bilateral ClassAd AST Matchmaking (`GET /jobs/next`) | **{match_tput:.1f} matches/s** | "
            f"{_percentile(match_lats, 50):.2f} ms | {_percentile(match_lats, 95):.2f} ms | {_percentile(match_lats, 99):.2f} ms |"
        )
        if tmp_dir:
            safe_recovery_sec = max(wal_recovery_ms / 1000.0, 1e-6)
            print(
                f"| Write-Ahead Log Recovery (`job_queue.log` replay) | **{recovered_records / safe_recovery_sec:.0f} jobs/s** | "
                f"{wal_recovery_ms:.2f} ms (total) | — | — |"
            )
    finally:
        if spawned_proc:
            spawned_proc.terminate()
            spawned_proc.wait(timeout=5)
        if tmp_dir:
            shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mini-HTCondor Load & Fairness Benchmark Suite")
    parser.add_argument("--jobs", type=int, default=200, help="Number of jobs to ingest and match (default: 200)")
    parser.add_argument("--workers", type=int, default=16, help="Number of concurrent virtual workers (default: 16)")
    parser.add_argument("--concurrency", type=int, default=32, help="Concurrent HTTP submission clients (default: 32)")
    parser.add_argument("--url", type=str, default=None, help="Optional running Master URL (spawns isolated Master if omitted)")
    asyncio.run(run_benchmarks(parser.parse_args()))