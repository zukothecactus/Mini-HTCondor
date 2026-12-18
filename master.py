from fastapi import FastAPI, HTTPException, File, UploadFile, WebSocket, WebSocketDisconnect, BackgroundTasks
from fastapi.responses import FileResponse, PlainTextResponse
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from collections import deque
import uvicorn
import asyncio
import os
import json
import shutil
import threading
import httpx
import uuid

from models import Job, Worker, JobStatus, WorkerStatus, JobUpdateRequest, HeartbeatRequest, JobActionRequest, FlockCallbackRequest
from classad import evaluate_classad_bool, evaluate_classad_float
from wal import JobQueueWAL
from metrics import metrics, Timer

#collector, negotiator and scheduler

LEASE_DURATION = 20  # seconds -> dead worker

#spool dir for sandboxes
SPOOL_DIR = Path(os.getenv("SPOOL_DIR", "spool_files"))
SPOOL_DIR.mkdir(exist_ok=True)

SELF_MASTER_URL = os.getenv("SELF_MASTER_URL", "http://localhost:8000").rstrip("/")
FLOCK_NODES = [u.strip().rstrip("/") for u in os.getenv("FLOCK_NODES", "").split(",") if u.strip()]
FLOCK_WAIT_THRESHOLD = int(os.getenv("FLOCK_WAIT_THRESHOLD", "30"))  # e.g. 30s for demo, 300s in prod

#in-memory storage for jobs and workers (adding info, but also match making)
jobs: Dict[str, Job] = {}
workers: Dict[str, Worker] = {}
state_lock = threading.RLock()
finalizing_flocked_jobs: Set[str] = set()
_orphan_check_done = False

#WebSocket control channels from workers: {worker_id: WebSocket}
worker_control_sockets: Dict[str, WebSocket] = {}

#log streaming queues per job {job_id: Set[asyncio.Queue]}
'''this is the structure
{
    "job-123": {queue_a, queue_b},
    "job-456": {queue_c}
}
'''

job_log_subscribers: Dict[str, Set[asyncio.Queue]] = {}

wal = JobQueueWAL(SPOOL_DIR, compaction_threshold=100)  # Initialize the WAL with a compaction threshold of 100 operations
master_boot_time = datetime.now(timezone.utc)

def _release_worker_resources(job: Job):
    '''restores reserved CPUs and RAM back to the assigned worker'''
    if job.assigned_worker_id and job.assigned_worker_id in workers:
        w = workers[job.assigned_worker_id]
        w.offered_cpus_available = min(w.offered_cpus_total, round(w.offered_cpus_available + job.required_cpus, 6))
        w.offered_ram_available = min(w.offered_ram_total, w.offered_ram_available + int(job.required_ram))
        if (
            w.status != WorkerStatus.DEAD
            and abs(w.offered_cpus_available - w.offered_cpus_total) <= 1e-6
            and w.offered_ram_available == w.offered_ram_total
        ):
            w.offered_cpus_available = w.offered_cpus_total
            w.status = WorkerStatus.IDLE
        
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start background negotiator / reconciliation task on app startup
    global master_boot_time, _orphan_check_done
    master_boot_time = datetime.now(timezone.utc)
    _orphan_check_done = False
    with state_lock:
        jobs.update(wal.recover()) # Recover jobs from the WAL on startup
    reconciliation_task = asyncio.create_task(master_reconciliation_loop())
    yield
    reconciliation_task.cancel()

app = FastAPI(title = "Mini-HTCondor master node", description = "Implementation of a master node with ClassAd matchmaking and lease reconciliation.", lifespan = lifespan)

def _cascade_hold_dependents(failed_job_id: str, reason_prefix: str) -> None:
    """Marks all direct and transitive dependent jobs as HELD when an upstream job fails."""
    queue = deque([failed_job_id])
    seen = {failed_job_id}
    while queue:
        parent_id = queue.popleft()
        for child_job in list(jobs.values()):
            if child_job.job_id not in seen and parent_id in child_job.depends_on:
                seen.add(child_job.job_id)
                child_job.status = JobStatus.HELD
                child_job.hold_reason = f"{reason_prefix} (upstream job {failed_job_id} failed)"
                wal.log_set_attr(child_job.job_id, {
                    "status": JobStatus.HELD.value,
                    "hold_reason": child_job.hold_reason,
                }, jobs)
                queue.append(child_job.job_id)

def _requeue_lost_job(job: Job, reason: str) -> None:
    """Transitions an orphaned/lost job back to QUEUED (or HELD) and appends a WAL delta."""
    job.assigned_worker_id = None
    job.started_at = None
    job.retry_count += 1

    if job.retry_count > job.max_retries:
        job.status = JobStatus.HELD
        job.hold_reason = f"{reason}; exceeded max retries ({job.max_retries})"
        print(f"[MASTER] Holding job {job.job_id} (Retry {job.retry_count}/{job.max_retries}).")
    else:
        job.status = JobStatus.QUEUED
        job.hold_reason = None
        print(f"[MASTER] Re-queueing job {job.job_id} (Retry {job.retry_count}/{job.max_retries}).")

    wal.log_set_attr(job.job_id, {
        "status": job.status.value,
        "assigned_worker_id": None,
        "started_at": None,
        "retry_count": job.retry_count,
        "hold_reason": job.hold_reason,
    }, jobs)


#flocking support functions

async def _send_flock_webhook(job: Job) -> None:
    """Pushes terminal job outcome from Peer Master back to Origin Master."""
    if not job.origin_callback_url:
        return

    payload = FlockCallbackRequest(
        remote_job_id=job.job_id,
        status=job.status,
        exit_code=job.exit_code,
        stdout=job.stdout,
        stderr=job.stderr,
        has_output_sandbox=job.has_output_sandbox,
        hold_reason=job.hold_reason,
    ).model_dump(mode="json")

    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(job.origin_callback_url, json=payload)
                if resp.status_code == 200:
                    print(f"[FLOCK] Callback delivered for remote job {job.job_id} -> {job.origin_callback_url}")
                    return
        except Exception as e:
            print(f"[FLOCK] Callback attempt {attempt + 1}/3 failed for {job.job_id}: {e}")
        await asyncio.sleep(2 * (attempt + 1))

async def _finalize_flocked_job(job: Job, cb: FlockCallbackRequest) -> None:
    """Applies remote outcome to an Origin FLOCKED job and pulls its output sandbox."""
    with state_lock:
        if job.status != JobStatus.FLOCKED or job.job_id in finalizing_flocked_jobs:
            return  # Idempotency guard against duplicate webhook / poll deliveries
        finalizing_flocked_jobs.add(job.job_id)
        remote_master_url = job.remote_master_url
        remote_job_id = job.remote_job_id

    output_downloaded = False
    try:
        if cb.has_output_sandbox and remote_master_url and remote_job_id:
            out_url = f"{remote_master_url}/jobs/{remote_job_id}/output"
            local_out_path = SPOOL_DIR / f"{job.job_id}_out.tar.gz"
            tmp_out_path = SPOOL_DIR / f"{job.job_id}_out.tar.gz.tmp"
            try:
                async with httpx.AsyncClient(timeout=30.0) as client:
                    async with client.stream("GET", out_url) as resp:
                        if resp.status_code == 200:
                            with open(tmp_out_path, "wb") as f:
                                async for chunk in resp.aiter_bytes(chunk_size=8192):
                                    f.write(chunk)
                            os.replace(tmp_out_path, local_out_path)
                            output_downloaded = True
            except Exception as e:
                if tmp_out_path.exists():
                    tmp_out_path.unlink(missing_ok=True)
                print(f"[FLOCK] Failed to fetch output sandbox for {job.job_id} from {out_url}: {e}")

        with state_lock:
                if job.status != JobStatus.FLOCKED:
                    return
                job.has_output_sandbox = output_downloaded
                job.status = cb.status
                job.exit_code = cb.exit_code
                job.stdout = cb.stdout
                job.stderr = cb.stderr
                job.hold_reason = cb.hold_reason

                if job.status == JobStatus.FAILED:
                    _cascade_hold_dependents(job.job_id, "Remote flock execution failed")

                wal.log_set_attr(job.job_id, {
                    "status": job.status.value,
                    "exit_code": job.exit_code,
                    "stdout": job.stdout,
                    "stderr": job.stderr,
                    "hold_reason": job.hold_reason,
                    "has_output_sandbox": job.has_output_sandbox,
                }, jobs)
                metrics.flocked_jobs_total.inc(event="completed")
                print(f"[FLOCK] Job {job.job_id} finalized from peer {job.remote_master_url} with status {job.status.value}.")
    finally:
        with state_lock:
            finalizing_flocked_jobs.discard(job.job_id)
            _cascade_hold_dependents(job.job_id, f"Upstream flocked job {job.job_id} failed")

def _can_run_locally(job: Job) -> bool:
    """Returns True if at least one live local worker can immediately accept and fit the job."""
    with state_lock:
        worker_snapshot = list(workers.values())
    for w in worker_snapshot:
        if w.status == WorkerStatus.DEAD:
            continue
        if w.offered_cpus_available < job.required_cpus or w.offered_ram_available < job.required_ram:
            continue
        if not evaluate_classad_bool(job.requirements, job, w):
            continue
        if not evaluate_classad_bool(w.start_expression, job, w):
            continue
        return True
    return False

async def _select_flock_peer(client: httpx.AsyncClient, job: Job) -> Optional[str]:
    """Queries FLOCK_NODES and returns the peer URL with the highest-ranking compatible slot."""
    best_peer: Optional[str] = None
    best_score: Optional[Tuple[float, float]] = None  # (rank_score, available_cpus)

    for peer_url in FLOCK_NODES:
        if peer_url == SELF_MASTER_URL:
            continue
        try:
            resp = await client.get(f"{peer_url}/status/workers", timeout=3.0)
            if resp.status_code != 200:
                continue

            for w_data in resp.json():
                if w_data.get("status") == WorkerStatus.DEAD.value:
                    continue
                if (
                    w_data.get("cpus_available", 0.0) < job.required_cpus
                    or w_data.get("ram_available", 0) < job.required_ram
                ):
                    continue

                remote_worker = Worker(
                    worker_id=w_data["worker_id"],
                    status=WorkerStatus(w_data["status"]),
                    offered_cpus_total=w_data["cpus_total"],
                    offered_cpus_available=w_data["cpus_available"],
                    offered_ram_total=w_data["ram_total"],
                    offered_ram_available=w_data["ram_available"],
                    start_expression=w_data.get("start_expression", "True"),
                    rank_expression=w_data.get("rank_expression", "0.0"),
                    custom_attributes=w_data.get("custom_attributes", {}),
                )

                if not evaluate_classad_bool(job.requirements, job, remote_worker):
                    continue
                if not evaluate_classad_bool(remote_worker.start_expression, job, remote_worker):
                    continue

                rank_score = evaluate_classad_float(remote_worker.rank_expression, job, remote_worker)
                score = (rank_score, remote_worker.offered_cpus_available)
                if best_score is None or score > best_score:
                    best_score = score
                    best_peer = peer_url
        except Exception:
            continue

    return best_peer

async def _cleanup_remote_flock_job(client: httpx.AsyncClient, peer_url: str, remote_job_id: Optional[str], reason: str) -> None:
    if not remote_job_id:
        return
    try:
        await client.post(
            f"{peer_url}/jobs/{remote_job_id}/action",
            json={"action": "remove", "reason": reason},
            timeout=5.0,
        )
    except Exception:
        pass

async def _dispatch_job_to_peer(client: httpx.AsyncClient, job: Job, peer_url: str) -> bool:
    """Packages a queued job + sandboxes and submits it to a peer Master."""
    with state_lock:
        if job.status != JobStatus.QUEUED:
            return False
        in_tar = SPOOL_DIR / f"{job.job_id}_in.tar.gz"
        ckpt_tar = SPOOL_DIR / f"{job.job_id}_checkpoint.tar.gz"
        has_in = job.has_input_sandbox and in_tar.exists()
        has_ckpt = job.has_checkpoint and ckpt_tar.exists()
        needs_spooling = has_in or has_ckpt

        outbound = job.model_dump(mode="json")
        outbound["job_id"] = str(uuid.uuid4())
        outbound["status"] = JobStatus.SPOOLING.value if needs_spooling else JobStatus.QUEUED.value
        outbound["assigned_worker_id"] = None
        outbound["started_at"] = None
        outbound["retry_count"] = 0
        outbound["eviction_count"] = 0
        outbound["hold_reason"] = None
        outbound["exit_code"] = None
        outbound["stdout"] = None
        outbound["stderr"] = None
        outbound["depends_on"] = []  # Parents are already COMPLETED on Origin
        outbound["has_input_sandbox"] = has_in
        outbound["has_checkpoint"] = has_ckpt

        # Federation metadata
        outbound["hop_count"] = job.hop_count + 1
        outbound["origin_master_url"] = SELF_MASTER_URL
        outbound["origin_job_id"] = job.job_id
        outbound["origin_callback_url"] = f"{SELF_MASTER_URL}/flock/callback/{job.job_id}"
        outbound["remote_master_url"] = None
        outbound["remote_job_id"] = None

    remote_job_id: Optional[str] = None
    try:
        create_resp = await client.post(f"{peer_url}/jobs", json=outbound, timeout=10.0)
        if create_resp.status_code not in (200, 201):
            return False
        remote_job_id = create_resp.json()["job_id"]

        if has_ckpt:
            with open(ckpt_tar, "rb") as f:
                r = await client.post(
                    f"{peer_url}/jobs/{remote_job_id}/checkpoint",
                    files={"file": ("checkpoint.tar.gz", f, "application/gzip")},
                    timeout=30.0,
                )
                if r.status_code != 200:
                    await _cleanup_remote_flock_job(client, peer_url, remote_job_id, "Checkpoint sandbox upload failed")
                    return False

        if has_in:
            with open(in_tar, "rb") as f:
                r = await client.post(
                    f"{peer_url}/jobs/{remote_job_id}/input",
                    files={"file": ("input.tar.gz", f, "application/gzip")},
                    timeout=30.0,
                )
                if r.status_code != 200:
                    await _cleanup_remote_flock_job(client, peer_url, remote_job_id, "Input sandbox upload failed")
                    return False

        # Guard against a local worker claiming the job while HTTP uploads were in flight
        with state_lock:
            if job.status != JobStatus.QUEUED:
                should_cleanup = True
            else:
                should_cleanup = False
                job.status = JobStatus.FLOCKED
                job.remote_master_url = peer_url
                job.remote_job_id = remote_job_id

                wal.log_set_attr(job.job_id, {
                    "status": JobStatus.FLOCKED.value,
                    "remote_master_url": peer_url,
                    "remote_job_id": remote_job_id,
                }, jobs)
                metrics.flocked_jobs_total.inc(event="dispatched")

        if should_cleanup:
            await _cleanup_remote_flock_job(client, peer_url, remote_job_id, "Claimed locally during flock transfer")
            return False

        print(f"[FLOCK] Flocked job {job.job_id} -> {peer_url} (remote_id={remote_job_id})")
        return True
    except Exception as e:
        await _cleanup_remote_flock_job(client, peer_url, remote_job_id, f"Flock dispatch failed: {e}")
        print(f"[FLOCK] Failed to flock job {job.job_id} to {peer_url}: {e}")
        return False

async def _run_flocking_cycle(client: httpx.AsyncClient, now: datetime) -> None:
    """Dispatches starved local QUEUED jobs to available peer Masters."""
    if not FLOCK_NODES:
        return

    with state_lock:
        candidates = [
            j for j in list(jobs.values())
            if j.status == JobStatus.QUEUED
            and j.hop_count < j.max_hops
            and (now - j.created_at).total_seconds() >= FLOCK_WAIT_THRESHOLD
            and all(
                (parent := jobs.get(pid)) is not None and parent.status == JobStatus.COMPLETED
                for pid in j.depends_on
            )
        ]
    candidates.sort(key=lambda j: (j.user_priority, j.created_at))

    for job in candidates:
        if job.status != JobStatus.QUEUED or _can_run_locally(job):
            continue
        peer_url = await _select_flock_peer(client, job)
        if peer_url:
            await _dispatch_job_to_peer(client, job, peer_url)

async def _reconcile_flocked_jobs(client: httpx.AsyncClient) -> None:
    """Polls peer Masters for FLOCKED jobs in case a completion webhook was missed."""
    with state_lock:
        flocked_jobs = [j for j in list(jobs.values()) if j.status == JobStatus.FLOCKED]
    for job in flocked_jobs:
        if not job.remote_master_url or not job.remote_job_id:
            continue
        try:
            resp = await client.get(
                f"{job.remote_master_url}/jobs/{job.remote_job_id}",
                timeout=5.0,
            )
            if resp.status_code == 200:
                remote = resp.json()
                remote_status = JobStatus(remote["status"])
                if remote_status in (JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.HELD):
                    cb = FlockCallbackRequest(
                        remote_job_id=job.remote_job_id,
                        status=remote_status,
                        exit_code=remote.get("exit_code"),
                        stdout=remote.get("stdout"),
                        stderr=remote.get("stderr"),
                        has_output_sandbox=remote.get("has_output_sandbox", False),
                        hold_reason=remote.get("hold_reason"),
                    )
                    await _finalize_flocked_job(job, cb)
                elif remote_status == JobStatus.REMOVED:
                    with state_lock:
                        if job.status == JobStatus.FLOCKED:
                            job.remote_master_url = None
                            job.remote_job_id = None
                            _requeue_lost_job(job, "Remote flock job removed on peer Master")
                            metrics.flocked_jobs_total.inc(event="reclaimed")
            elif resp.status_code == 404:
                # Peer lost the job (e.g., restarted without persistence); reclaim locally
                with state_lock:
                    if job.status == JobStatus.FLOCKED:
                        job.remote_master_url = None
                        job.remote_job_id = None
                        _requeue_lost_job(job, "Remote flock job missing on peer Master")
                        metrics.flocked_jobs_total.inc(event="reclaimed")
        except Exception:
            pass  # Peer temporarily unreachable; retry on next reconciliation tick



async def master_reconciliation_loop():
    """Periodic background loop: checks worker heartbeats and requeues lost or orphaned jobs."""
    global _orphan_check_done
    while True:
        try:
            now = datetime.now(timezone.utc)

            with state_lock:
                # 1. Detect registered workers whose heartbeat lease expired
                for worker_id, worker in list(workers.items()):
                    seconds_since_last_heartbeat = (now - worker.last_heartbeat).total_seconds()
                    if seconds_since_last_heartbeat > LEASE_DURATION and worker.status != WorkerStatus.DEAD:
                        print(f"[MASTER] Worker {worker_id} is DEAD ({seconds_since_last_heartbeat:.2f}s since heartbeat). Requeuing jobs...")
                        worker.status = WorkerStatus.DEAD

                        for job in list(jobs.values()):
                            if job.assigned_worker_id == worker_id and job.status in (JobStatus.ASSIGNED, JobStatus.RUNNING):
                                _requeue_lost_job(job, f"Worker {worker_id} lease expired")

                        worker.offered_cpus_available = worker.offered_cpus_total
                        worker.offered_ram_available = worker.offered_ram_total

                # 2. Catch jobs recovered from job_queue.log whose worker died while Master was offline
                if not _orphan_check_done and (now - master_boot_time).total_seconds() > LEASE_DURATION:
                    for job in list(jobs.values()):
                        if (
                            job.status in (JobStatus.ASSIGNED, JobStatus.RUNNING)
                            and job.assigned_worker_id
                            and job.assigned_worker_id not in workers
                        ):
                            _requeue_lost_job(job, f"Worker {job.assigned_worker_id} missing after Master recovery")
                    _orphan_check_done = True

                has_flocked = any(j.status == JobStatus.FLOCKED for j in jobs.values())

            if FLOCK_NODES or has_flocked:
                async with httpx.AsyncClient() as client:
                    await _reconcile_flocked_jobs(client)
                    await _run_flocking_cycle(client, now)
        except Exception as e:
            print(f"[MASTER] Reconciliation loop error: {e}")

        await asyncio.sleep(5)




#job CRUD endpoints
@app.post("/jobs", response_model = Job)
def submit_job(job_req:Job):
    """client submits a new job to the cluster"""
    with state_lock:
        if job_req.job_id in jobs:
            raise HTTPException(status_code=409, detail=f"Job {job_req.job_id} already exists")
        if job_req.status not in (JobStatus.QUEUED, JobStatus.SPOOLING):
            job_req.status = JobStatus.QUEUED
        # Write-ahead log before exposing job in memory
        wal.log_new_job(job_req, {**jobs, job_req.job_id: job_req})
        jobs[job_req.job_id] = job_req
        metrics.submissions_total.inc()
    return job_req

@app.post("/workers/{worker_id}/heartbeat")
def worker_heartbeat(worker_id:str, 
                     heartbeat_req: HeartbeatRequest):
    """worker pings this endpoint every few secontd to let master know that it is alive"""
    with state_lock:
        if(worker_id not in workers):
            workers[worker_id] = Worker(worker_id = worker_id,
                                        status= heartbeat_req.status,
                                        offered_cpus_total=heartbeat_req.offered_cpus,
                                        offered_cpus_available=heartbeat_req.offered_cpus,
                                        offered_ram_total=heartbeat_req.offered_ram,
                                        offered_ram_available=heartbeat_req.offered_ram,
                                        start_expression=heartbeat_req.start_expression,
                                        rank_expression=heartbeat_req.rank_expression,
                                        custom_attributes=heartbeat_req.custom_attributes)
        else:
            w = workers[worker_id]
            was_dead = (w.status == WorkerStatus.DEAD)
            w.last_heartbeat = datetime.now(timezone.utc)
            w.status = heartbeat_req.status
            w.start_expression = heartbeat_req.start_expression
            w.rank_expression = heartbeat_req.rank_expression
            w.custom_attributes = heartbeat_req.custom_attributes
            if was_dead:
                w.offered_cpus_total = heartbeat_req.offered_cpus
                w.offered_cpus_available = heartbeat_req.offered_cpus
                w.offered_ram_total = heartbeat_req.offered_ram
                w.offered_ram_available = heartbeat_req.offered_ram
            else:
                cpu_delta = heartbeat_req.offered_cpus - w.offered_cpus_total
                ram_delta = heartbeat_req.offered_ram - w.offered_ram_total
                w.offered_cpus_total = heartbeat_req.offered_cpus
                w.offered_ram_total = heartbeat_req.offered_ram
                if cpu_delta != 0:
                    w.offered_cpus_available = max(0.0, min(w.offered_cpus_total, w.offered_cpus_available + cpu_delta))
                if ram_delta != 0:
                    w.offered_ram_available = max(0, min(w.offered_ram_total, w.offered_ram_available + ram_delta))
                    
        return workers[worker_id]

@app.get("/jobs/next", response_model=Optional[Job])
def get_next_job(worker_id:str):
    """Matches pending QUEUED jobs against worker resources (ClassAd matching)."""
    with state_lock:
        return _get_next_job_locked(worker_id)

def _get_next_job_locked(worker_id: str) -> Optional[Job]:
    
    if(worker_id not in workers):
        raise HTTPException(status_code=403, detail="Worker not registered")
    
    worker = workers[worker_id]
    if worker.status == WorkerStatus.DEAD:
        raise HTTPException(status_code=403, detail="Worker is marked as DEAD")
    
    #Fair-Share matchmaking algorithm
    user_usage = {}
    for j in jobs.values():
        if j.status in (JobStatus.ASSIGNED, JobStatus.RUNNING):
            user = j.submitter_id
            user_usage[user] = user_usage.get(user, 0) + j.required_cpus  # or j.required_ram, depending on the metric you want to use
    
    queued_jobs = [j for j in jobs.values() if j.status == JobStatus.QUEUED]

    # Filter by DAG dependencies and Bilateral ClassAd Handshake (job.requirements AND worker.start_expression)
    compatible_jobs = []
    for job in queued_jobs:
        dependencies_met = all( (parent:= jobs.get(parent_id)) is not None and parent.status == JobStatus.COMPLETED for parent_id in job.depends_on)
        
        if not dependencies_met:
            continue  # Skip this job if dependencies are not met
        if not evaluate_classad_bool(job.requirements, job, worker):
            continue
        if not evaluate_classad_bool(worker.start_expression, job, worker):
            continue
        
        compatible_jobs.append(job)
    
    
    #sort the compatible jobs
    #primarily by submitter's current cluster usage (lower usage gets higher priority) --- Fair Share
    #secondly by the worker's rank expression (higher rank gets higher priority (the minus in from of the value)) --- Bilateral ClassAd
    #thirdly by th eusers own job priority (lower number means higher priority)
    #finally by job_creation time (FIFO fallback)
    
    compatible_jobs.sort(key=lambda j: (
        user_usage.get(j.submitter_id, 0), 
        -evaluate_classad_float(worker.rank_expression, j, worker),
        j.user_priority,
        j.created_at
    ))
    
    #backfilling: if a job has an expected runtime that is shorter than the current time slot, it can be scheduled even if it is not the highest priority job.
    shadow_job = None
    
    with Timer(metrics.matchmaking_duration_seconds):
        #ClassAd matching
        for job in compatible_jobs:        
            can_fit_eventually = (job.required_cpus <= worker.offered_cpus_total and job.required_ram <= worker.offered_ram_total)
            can_run_now = (job.required_cpus <= worker.offered_cpus_available and job.required_ram <= worker.offered_ram_available)


            if can_fit_eventually:
                
                #first job we find that can eventually fit is our top priority for this worker 
                #the 1st job that passes will also be the biggest one with the highest priority that is offered (sorting)
                if not shadow_job:
                    shadow_job = job
                
                if can_run_now:
                    is_top_job = (job.job_id == shadow_job.job_id)
                
                    #if its not the top job, we're backfilling
                    #we only allow short jobs to run
                    if not is_top_job and job.estimated_runtime > 600:
                        continue  # Skip the long job (would starve the shadow job otherwise)
                    
                    #assign the job
                    job.status = JobStatus.ASSIGNED
                    job.assigned_worker_id = worker_id
                
                    worker.offered_cpus_available = max(0.0, round(worker.offered_cpus_available - job.required_cpus, 6))
                    worker.offered_ram_available = max(0, worker.offered_ram_available - int(job.required_ram))
                    
                    if worker.offered_cpus_available <= 1e-6 or worker.offered_ram_available <= 0: 
                        worker.status = WorkerStatus.BUSY

                    wal.log_set_attr(job.job_id, {"status": job.status.value, "assigned_worker_id": worker_id}, jobs)
                    metrics.matchmaking_cycles_total.inc(result="matched")
                    return job
        
    metrics.matchmaking_cycles_total.inc(result="empty")
    return None #no jobs available

@app.put("/jobs/{job_id}")
def update_job(
    job_id:str,
    update_req: JobUpdateRequest, 
    background_tasks: BackgroundTasks
):
    """worker updates the outcome of a job"""
    with state_lock:
        return _update_job_locked(job_id, update_req, background_tasks)

def _update_job_locked(
    job_id: str,
    update_req: JobUpdateRequest,
    background_tasks: BackgroundTasks,
):
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    job = jobs[job_id]
    
    if job.status not in (JobStatus.ASSIGNED, JobStatus.RUNNING):
        return job  # Ignore late/stale worker callbacks after hold, remove, requeue, or completion
    if update_req.worker_id is not None and job.assigned_worker_id != update_req.worker_id:
        return job  # Ignore zombie callback from an expired worker

    delta: Dict[str, Any] = {}
    
    if update_req.status == JobStatus.RUNNING and job.started_at is None:
        job.started_at = datetime.now(timezone.utc)
        delta["started_at"] = job.started_at.isoformat()
    
    #graceful eviction and vacate loop
    if update_req.evicted or update_req.status == JobStatus.VACATED:
        _release_worker_resources(job)
        job.assigned_worker_id = None
        job.started_at = None
        job.eviction_count += 1
        job.retry_count += 1
        
        if update_req.stdout is not None:
            job.stdout = update_req.stdout
        if update_req.stderr is not None:
            job.stderr = update_req.stderr

        if job.retry_count > job.max_retries:
            job.status = JobStatus.HELD
            job.hold_reason = f"Exceeded max retries ({job.max_retries}) after {job.eviction_count} evictions"
        else:
            job.status = JobStatus.QUEUED  # Back to IDLE queue; has_checkpoint=True is preserved

        wal.log_set_attr(job_id, {
            "status": job.status.value,
            "assigned_worker_id": None,
            "started_at": None,
            "eviction_count": job.eviction_count,
            "retry_count": job.retry_count,
            "hold_reason": job.hold_reason,
            "stdout": job.stdout,
            "stderr": job.stderr,
        }, jobs)
        metrics.evictions_total.inc(checkpoint_saved=str(update_req.checkpoint_saved).lower())
        
        if (job.origin_callback_url and job.status in (JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.HELD)):
            background_tasks.add_task(_send_flock_webhook, job.model_copy(deep=True))
        return job
    
    #checking if this is the 1st time  the job is being marked as COMPLETED or FAILED (to avoid double counting)
    is_newly_finished = (
        job.status not in (JobStatus.COMPLETED, JobStatus.FAILED)
        and update_req.status in (JobStatus.COMPLETED, JobStatus.FAILED)
    )
    
    #updating the state
    job.status = update_req.status
    delta["status"] = job.status.value
    
    if update_req.exit_code is not None:
        job.exit_code = update_req.exit_code
        delta["exit_code"] = job.exit_code
    if update_req.stdout is not None:
        job.stdout = update_req.stdout
        delta["stdout"] = job.stdout
    if update_req.stderr is not None:
        job.stderr = update_req.stderr
        delta["stderr"] = job.stderr
        
    if update_req.status == JobStatus.FAILED:
        _cascade_hold_dependents(job_id, "Parent job failed")      
        
    # 3. Only restore resources if the transition actually happened just now
    if is_newly_finished:
        _release_worker_resources(job)
           
    wal.log_set_attr(job_id, delta, jobs)
    if is_newly_finished and job.origin_callback_url and job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        background_tasks.add_task(_send_flock_webhook, job.model_copy(deep=True))
    return job



# endpoints for job and worker status and job control
@app.get("/status/jobs")
def get_job_status():
    now = datetime.now(timezone.utc)
    with state_lock:
        job_snapshot = list(jobs.values())
    result = []
    for j in job_snapshot:
        elapsed = None
        if j.status == JobStatus.RUNNING and j.started_at:
            elapsed = round((now - j.started_at).total_seconds(), 1)
        result.append({
            "job_id"            : j.job_id,
            "submitter_id"      : j.submitter_id,
            "status"            : j.status.value,
            "assigned_worker_id": j.assigned_worker_id,
            "remote_master_url" : j.remote_master_url,
            "remote_job_id"     : j.remote_job_id,
            "retry_count"       : j.retry_count,
            "max_retries"       : j.max_retries,
            "elapsed_runtime"   : elapsed,
            "hold_reason"       : j.hold_reason,
            "command"           : j.command,
        })
    return result

@app.get("/status/workers")
def get_worker_status():
    now = datetime.now(timezone.utc)
    with state_lock:
        worker_snapshot = list(workers.values())
    return [
        {
            "worker_id": w.worker_id,
            "status": w.status.value,
            "cpus_available": w.offered_cpus_available,
            "cpus_total": w.offered_cpus_total,
            "ram_available": w.offered_ram_available,
            "ram_total": w.offered_ram_total,
            "heartbeat_age_sec": round((now - w.last_heartbeat).total_seconds(), 1),
            "start_expression": w.start_expression,
            "rank_expression": w.rank_expression,
            "custom_attributes": w.custom_attributes,
        }
        for w in worker_snapshot
    ]

@app.post("/jobs/{job_id}/action")
async def control_job(job_id: str, action_req: JobActionRequest):
    """Allows users to hold, release, or remove jobs."""
    action = action_req.action.lower()
    if action not in ("hold", "release", "remove"):
        raise HTTPException(status_code=400, detail=f"Invalid action: {action}. Use 'hold', 'release', or 'remove'.")

    prev_worker: Optional[str] = None
    remote_url: Optional[str] = None
    remote_jid: Optional[str] = None
    was_active = False
    was_flocked = False

    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        job = jobs[job_id]

        if action == "release":
            if job.status != JobStatus.HELD:
                raise HTTPException(status_code=400, detail=f"Cannot release job in state {job.status.value}")
            job.status = JobStatus.QUEUED
            job.retry_count = 0
            job.assigned_worker_id = None
            job.started_at = None
            job.hold_reason = None
            wal.log_set_attr(job_id, {
                "status": job.status.value,
                "retry_count": job.retry_count,
                "assigned_worker_id": None,
                "started_at": None,
                "hold_reason": None,
            }, jobs)
            return {"message": f"Job {job_id} released back to the queue"}

        if job.status in (JobStatus.COMPLETED, JobStatus.REMOVED):
            raise HTTPException(status_code=400, detail=f"Job already in terminal state {job.status.value}")

        prev_worker = job.assigned_worker_id
        remote_url = job.remote_master_url
        remote_jid = job.remote_job_id
        was_active = job.status in (JobStatus.ASSIGNED, JobStatus.RUNNING)
        was_flocked = job.status == JobStatus.FLOCKED

        if was_active:
            _release_worker_resources(job)

        job.assigned_worker_id = None
        job.remote_master_url = None
        job.remote_job_id = None
        job.started_at = None
        if action == "hold":
            job.status = JobStatus.HELD
            job.hold_reason = action_req.reason or "User-initiated hold (condor_hold)"
        else:
            job.status = JobStatus.REMOVED
            job.hold_reason = None

        wal.log_set_attr(job_id, {
            "status": job.status.value,
            "assigned_worker_id": None,
            "remote_master_url": None,
            "remote_job_id": None,
            "started_at": None,
            "hold_reason": job.hold_reason,
        }, jobs)
        new_status = job.status.value

    # Perform async network notifications outside state_lock
    if was_active and prev_worker and prev_worker in worker_control_sockets:
        try:
            await worker_control_sockets[prev_worker].send_json({
                "action": "kill_job",
                "job_id": job_id,
            })
        except Exception:
            pass
    elif was_flocked and remote_url and remote_jid:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                await client.post(
                    f"{remote_url}/jobs/{remote_jid}/action",
                    json={"action": "remove", "reason": f"Origin Master {action}"},
                )
        except Exception:
            pass

    return {"message": f"Job {job_id} transitioned to {new_status} state"}
    
    

#file sandboxing endpoints
@app.post("/jobs/{job_id}/input")
async def upload_job_input(job_id: str, file: UploadFile = File(...)):
    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
    file_path = SPOOL_DIR / f"{job_id}_in.tar.gz"
    with open(file_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        jobs[job_id].has_input_sandbox = True
        if jobs[job_id].status == JobStatus.SPOOLING:
            jobs[job_id].status = JobStatus.QUEUED
        wal.log_set_attr(job_id, {"has_input_sandbox": True, "status": jobs[job_id].status.value}, jobs)
    return {"message": "Input files uploaded successfully."}

@app.get("/jobs/{job_id}/input")
def download_job_input(job_id: str):
    file_path = SPOOL_DIR / f"{job_id}_in.tar.gz"
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Input sandbox not found")
    return FileResponse(file_path, media_type='application/gzip', filename=f"{job_id}_in.tar.gz")
     
@app.post("/jobs/{job_id}/output")
async def upload_job_output(
    job_id: str,
    file: UploadFile = File(...),
    worker_id: Optional[str] = None,
):
    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        job = jobs[job_id]
        if job.status not in (JobStatus.ASSIGNED, JobStatus.RUNNING):
            raise HTTPException(
                status_code=409,
                detail=f"Cannot upload output for job in state {job.status.value}",
            )
        if worker_id is not None and job.assigned_worker_id != worker_id:
            raise HTTPException(
                status_code=409,
                detail=f"Worker {worker_id} does not own job {job_id}",
            )

    file_path = SPOOL_DIR / f"{job_id}_out.tar.gz"
    tmp_path = SPOOL_DIR / f"{job_id}_out.{uuid.uuid4().hex}.tmp"
    try:
        with open(tmp_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)

        with state_lock:
            if job_id not in jobs:
                raise HTTPException(status_code=404, detail="Job not found")
            job = jobs[job_id]
            if job.status not in (JobStatus.ASSIGNED, JobStatus.RUNNING):
                raise HTTPException(
                    status_code=409,
                    detail=f"Cannot commit output for job in state {job.status.value}",
                )
            if worker_id is not None and job.assigned_worker_id != worker_id:
                raise HTTPException(
                    status_code=409,
                    detail=f"Worker {worker_id} no longer owns job {job_id}",
                )
            os.replace(tmp_path, file_path)
            job.has_output_sandbox = True
            wal.log_set_attr(job_id, {"has_output_sandbox": True}, jobs)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return {"message": "Output files uploaded successfully."}

#job checkpointing endpoints
@app.post("/jobs/{job_id}/checkpoint")
async def upload_job_checkpoint(job_id: str, file: UploadFile = File(...)):
    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
    file_path = SPOOL_DIR / f"{job_id}_checkpoint.tar.gz"
    with open(file_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        jobs[job_id].has_checkpoint = True
        if jobs[job_id].status == JobStatus.SPOOLING and not jobs[job_id].has_input_sandbox:
            jobs[job_id].status = JobStatus.QUEUED
        wal.log_set_attr(job_id, {
            "has_checkpoint": True,
            "status": jobs[job_id].status.value,
        }, jobs)
    return {"message": "Checkpoint files uploaded successfully."}

@app.get("/jobs/{job_id}/checkpoint")
def download_job_checkpoint(job_id: str):
    file_path = SPOOL_DIR / f"{job_id}_checkpoint.tar.gz"
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Checkpoint sandbox not found")
    return FileResponse(file_path, media_type='application/gzip', filename=f"{job_id}_checkpoint.tar.gz")


#condor_tail (log streaming) endpoints-------------------------------------------
'''
Worker --------------------> Master
        log-ingest websocket

Worker <-------------------- Master
        control websocket

Client <-------------------- Master
        tail/log websocket
'''
#opening a WS for every worker
@app.websocket("/ws/worker/{worker_id}")
async def worker_control_es(websocket: WebSocket, worker_id:str):
    '''perisistant WebSocket control channel for each worker (outbound)'''
    await websocket.accept()
    worker_control_sockets[worker_id] = websocket
    print(f"[MASTER] Control WebSocket registered for {worker_id}")
    
    try:
        while True:
            raw = await websocket.receive_text()  # Keep the connection alive
            msg = json.loads(raw)
            msg_type = msg.get("type")
            job_id = msg.get("job_id")
            
            if msg_type == "log_chunk" and job_id:
                chunk = msg.get("data", "")
                for q in list(job_log_subscribers.get(job_id, [])):
                    await q.put(chunk)
            elif msg_type == "log_eof" and job_id:
                for q in list(job_log_subscribers.get(job_id, [])):
                    await q.put(None)  # None signals EOF
    except WebSocketDisconnect:
        print(f"[MASTER] Control WebSocket disconnected for {worker_id}")
    finally:
        if worker_control_sockets.get(worker_id) == websocket:
            del worker_control_sockets[worker_id]
            
        with state_lock:
            affected_jobs = [
                j_id for j_id, job in jobs.items()
                if job.assigned_worker_id == worker_id and j_id in job_log_subscribers
            ]
            
        # Unblock any CLI clients tailing jobs on a worker that just disconnected
        for j_id, job in jobs.items():
            if job.assigned_worker_id == worker_id and j_id in job_log_subscribers:
                for q in list(job_log_subscribers[j_id]):
                    await q.put(f"\n[MASTER] Lost connection to worker {worker_id}.\n")
                    await q.put(None)  # Signal EOF to all subscribers

@app.websocket("/ws/jobs/{job_id}/stream")
async def client_tail_ws(websocket: WebSocket, job_id:str):
    """Client endpoint for `submit.py --tail <job_id>`."""
    await websocket.accept()

    if job_id not in jobs:
        await websocket.send_text(f"[MASTER] Error: Job {job_id} not found.\n")
        await websocket.close(code=1008) #policy violation (invalid job_id)
        return

    job = jobs[job_id]

    # if the job is already finished, flush stored logs immediately
    if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        await websocket.send_text(f"[MASTER] Job {job_id} already {job.status.value}. Dumping logs:\n") 
        if job.stdout:
            await websocket.send_text(job.stdout)
        if job.stderr:
            await websocket.send_text(f"\n--- STDERR ---\n{job.stderr}")
        await websocket.close(code=1000) #normal closure
        return

    # 2. Wait if the job is still QUEUED or ASSIGNED
    if job.status in (JobStatus.QUEUED, JobStatus.ASSIGNED):
        await websocket.send_text(f"[MASTER] Job {job_id} is {job.status.value}. Waiting for execution...\n")
        while job.status in (JobStatus.QUEUED, JobStatus.ASSIGNED):
            await asyncio.sleep(0.5) #asyncio sleep to avoid blocking the fastapi event loop. Sleep to avoid busy waiting and allow other tasks to run

    # Re-check in case it failed immediately upon startup, dump logs immidiately if so
    if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        if job.stdout:
            await websocket.send_text(job.stdout)
        if job.stderr:
            await websocket.send_text(f"\n--- STDERR ---\n{job.stderr}")
        await websocket.close(code=1000)
        return

    #the job is running now -> tail the logs
    #finding the worker that is running the job and its control channel (through which we talk with the worker)
    worker_id = job.assigned_worker_id
    control_ws = worker_control_sockets.get(worker_id)
    if not control_ws:
        await websocket.send_text(f"[MASTER] Worker {worker_id} does not have an active control channel.\n")
        await websocket.close(code=1011)
        return

    # 3. Register subscriber queue and instruct the Worker to start streaming
    queue: asyncio.Queue = asyncio.Queue()
    job_log_subscribers.setdefault(job_id, set()).add(queue)
    #master to worker
    await control_ws.send_json({
        "action": "start_tail", 
        "job_id": job_id
    })

    try:
        while True:
            chunk = await queue.get() #receive log chunk from the worker's log ingest websocket
            if chunk is None:  # Worker closed log stream (container exited)
                break
            await websocket.send_text(chunk) #forward the log chunk to the client
    except WebSocketDisconnect:
        pass
    finally:
        subs = job_log_subscribers.get(job_id) #get the set of queues subscribed to this job's logs
        if subs:
            subs.discard(queue) #remove this client's queue from the set of subscribers
            # Stop worker stream only if no other clients are tailing this job
            if not subs:
                del job_log_subscribers[job_id]
                if worker_id in worker_control_sockets:
                    try:
                        await worker_control_sockets[worker_id].send_json({
                            "action": "stop_tail", 
                             "job_id": job_id
                        })
                    except Exception:
                        pass
        try:
            await websocket.close()
        except Exception:
            pass


#endpoints for flocking (multi-master federation)
@app.get("/jobs/{job_id}", response_model=Job)
def get_job(job_id: str):
    """Returns full metadata and state for a single job (used by Origin reconciliation)."""
    with state_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        return jobs[job_id].model_copy(deep=True)

@app.get("/jobs/{job_id}/output")
def download_job_output(job_id: str):
    """Serves the output sandbox tarball (used by Origin Master after flocked execution)."""
    file_path = SPOOL_DIR / f"{job_id}_out.tar.gz"
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Output sandbox not found")
    return FileResponse(file_path, media_type="application/gzip", filename=f"{job_id}_out.tar.gz")

@app.post("/flock/callback/{job_id}")
async def flock_callback(job_id: str, cb: FlockCallbackRequest):
    """Receives completion webhook from a Peer Master."""
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Origin job not found")

    job = jobs[job_id]
    if job.remote_job_id and cb.remote_job_id != job.remote_job_id:
        raise HTTPException(status_code=409, detail="Stale remote_job_id callback")

    await _finalize_flocked_job(job, cb)
    return {"message": f"Callback processed for {job_id}"}


#scrape endpoints for Prometheus metrics
@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    return metrics.render_prometheus(jobs, workers, lock=state_lock)

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("master:app", host="0.0.0.0", port=port, reload=True)