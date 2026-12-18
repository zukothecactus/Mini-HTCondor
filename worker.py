import threading
import time
import uuid
import requests
import docker
import tempfile
import tarfile
import os
from pathlib import Path
import shutil
import json
from websockets.sync.client import connect as ws_connect
from typing import Dict, Any, Tuple, List

MASTER_URL = os.getenv("MASTER_URL", "http://localhost:8000").rstrip("/")
WS_MASTER_URL = MASTER_URL.replace("http://", "ws://").replace("https://", "wss://")

WORKER_ID = f"worker-{uuid.uuid4().hex[:8]}"  # Unique identifier for this worker
HEARTBEAT_INTERVAL = 5  # seconds

# Host shared data directory -> read-only container CVMFS mount
_DEFAULT_SHARED_DATA_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "shared_cvmfs_data"
)
SHARED_DATA_DIR = os.path.abspath(os.getenv("SHARED_DATA_DIR", _DEFAULT_SHARED_DATA_DIR))
SHARED_DATA_MOUNT = "/mnt/cvmfs/cms_open_data"
LOCAL_DATASET = {SHARED_DATA_DIR: SHARED_DATA_MOUNT}

WORKER_START_EXPR = os.getenv("WORKER_START_EXPR", "True")
WORKER_RANK_EXPR = os.getenv(
    "WORKER_RANK_EXPR",
    "10.0 if 'Run2012BC_DoubleMuParked_Muons' in job.requirements else (5.0 / (job.estimated_runtime + 1))"
)

# Lazily initialized Docker client so importing worker.py does not require a running daemon
docker_client = None
_docker_client_lock = threading.Lock()


def get_docker_client():
    global docker_client
    with _docker_client_lock:
        if docker_client is None:
            docker_client = docker.from_env()
        return docker_client


def get_cvmfs_advertisement() -> Tuple[bool, List[str]]:
    """Advertise CVMFS availability and cached .root datasets based on actual disk presence."""
    shared_path = Path(SHARED_DATA_DIR)
    if not shared_path.is_dir():
        return False, []
    cached = sorted(p.stem for p in shared_path.glob("*.root") if p.is_file())
    return True, cached


def ensure_image(client, image: str) -> None:
    """Use a locally available image if present; otherwise pull from registry."""
    try:
        client.images.get(image)
    except docker.errors.ImageNotFound:
        client.images.pull(image)
    
active_jobs_lock = threading.Lock()
active_jobs_count = 0

active_containers: Dict[str, Any] = {}
active_containers_lock = threading.Lock()
tail_stop_events: Dict[str, threading.Event] = {}

active_control_ws = None
control_ws_lock = threading.Lock()

terminated_by_master: set[str] = set()  # Track jobs terminated by the master
vacated_by_master: set[str] = set()  # Track jobs vacated by the master

def send_control_json(payload:dict):
    with control_ws_lock:
        if active_control_ws is not None:
            active_control_ws.send(json.dumps(payload))

def stream_container_logs(job_id: str, stop_event: threading.Event):
    """Reads Docker log stream and multiplexes chunks over the control WebSocket."""
    with active_containers_lock:
        container = active_containers.get(job_id)

    if not container:
        try:
            send_control_json({"type": "log_eof", "job_id": job_id})
        except Exception:
            pass
        tail_stop_events.pop(job_id, None)
        return

    try:
        for chunk in container.logs(stdout=True, stderr=True, stream=True, follow=True):
            if stop_event.is_set():
                break
            send_control_json({
                "type": "log_chunk",
                "job_id": job_id,
                "data": chunk.decode("utf-8", errors="replace")
            })
    except Exception as e:
        print(f"[{WORKER_ID}] Log stream ended for job {job_id}: {e}")
    finally:
        try:
            send_control_json({"type": "log_eof", "job_id": job_id})
        except Exception:
            pass
        tail_stop_events.pop(job_id, None)

def control_channel_daemon():
    """listens for control messages from the master (e.g., to stop a running job)"""
    global active_control_ws
    while True:
       try:
           with ws_connect(f"{WS_MASTER_URL}/ws/worker/{WORKER_ID}") as ws:
                with control_ws_lock:
                    active_control_ws = ws
                print(f"[{WORKER_ID}] Connected to Master control WebSocket.")
                while True:
                    raw_message = ws.recv()
                    message = json.loads(raw_message)
                    action = message.get("action")
                    job_id = message.get("job_id")
                    
                    if action == "start_tail" and job_id not in tail_stop_events:
                        stop_event = threading.Event()
                        tail_stop_events[job_id] = stop_event
                        threading.Thread(
                            target=stream_container_logs, 
                            args=(job_id, stop_event), 
                            daemon=True
                        ).start()
                    elif action == "stop_tail" and job_id in tail_stop_events:
                        tail_stop_events[job_id].set()
                    elif action == "kill_job" and job_id:
                        terminated_by_master.add(job_id)
                        with active_containers_lock:
                            container = active_containers.get(job_id)
                        if container:
                            print(f"[{WORKER_ID}] Received kill_job for {job_id}. Terminating container...")
                            threading.Thread(target=container.kill, daemon=True).start()
                    elif action == "vacate_job" and job_id:
                        vacated_by_master.add(job_id)
                        with active_containers_lock:
                            container = active_containers.get(job_id)
                        if container:
                            print(f"[{WORKER_ID}] Received vacate_job for {job_id}. Gracefully vacating...")
                            threading.Thread(target=container.stop, kwargs={"timeout": 10}, daemon=True).start()
       except Exception:
           with control_ws_lock:
                active_control_ws = None
           time.sleep(3) #reconect delay if the master is down or the connection drops
    
def get_worker_status() -> str:
    #determine status based on running threads (active jobs)
    with active_jobs_lock:
        return 'BUSY' if active_jobs_count > 0 else 'IDLE'

def heartbeat_daemon():
    while True:
        status = get_worker_status()
        has_cvmfs, cached_datasets = get_cvmfs_advertisement()
        try:
            resp = requests.post(
                f"{MASTER_URL}/workers/{WORKER_ID}/heartbeat",
                json={
                    "status": status,
                    "offered_cpus": 4.0,
                    "offered_ram": 8192,
                    "start_expression": WORKER_START_EXPR,
                    "rank_expression": WORKER_RANK_EXPR,
                    "custom_attributes": {
                        "os_family": "el9",
                        "has_cvmfs": has_cvmfs,
                        "cached_datasets": cached_datasets,
                        "gpu_available": False,
                    },
                },
                timeout=5.0,
            )
            if resp.status_code != 200:
                print(f"[{WORKER_ID}] Heartbeat rejected ({resp.status_code}): {resp.text}")
        except requests.exceptions.RequestException as e:
            print(f"[{WORKER_ID}] Heartbeat failed to reach {MASTER_URL}: {e}")
        time.sleep(HEARTBEAT_INTERVAL)
        
def fetch_job() -> Dict[str, Any]:
    """requests the next available job from the master node (central manager)"""
    try:
        response = requests.get(f"{MASTER_URL}/jobs/next", params={"worker_id": WORKER_ID})
        if response.status_code == 200 and response.json():
            print(f"[{WORKER_ID}] Received job: {response.json()['job_id']}")
            return response.json()    
    except requests.exceptions.ConnectionError:
        print(f"[{WORKER_ID}] Failed to fetch job. Master node may be down.")
        pass
    return None

def update_job(job_id: str, status: str, exit_code: int = 0, stdout: str = "", stderr: str = "", evicted: bool = False, checkpoint_saved: bool = False):
    payload = {
        "status": status,
        "worker_id": WORKER_ID,
        "exit_code": exit_code,
        "stdout": stdout,
        "stderr": stderr,
        "evicted": evicted,
        "checkpoint_saved": checkpoint_saved,
    }
    try:
        requests.put(f"{MASTER_URL}/jobs/{job_id}", json=payload)
    except requests.exceptions.RequestException as e:
        print(f"[{WORKER_ID}] Failed to send job outcome: {e}")
  
def execute_job_thread(job: Dict[str, Any]):
    global active_jobs_count
    with active_jobs_lock:
        active_jobs_count+=1
        
    #1.job info
    job_id = job["job_id"]
    image = job["docker_image"] #input file
    command = job["command"] #executable command
    
    #1.1 limit enforcements
    nano_cpus = int(job["required_cpus"] * 1e9)  
    mem_limit = f"{int(job['required_ram'])}m"  # Forces "512m" instead of "512.0m"
    
    print(f"[{WORKER_ID}] Picked up job {job_id}. Pulling {image}...")
    
    #2. Job processing: ensure the docker image is available and run the command
    try:
        client = get_docker_client()
        ensure_image(client, image)
        
        #local directory within the project folder that Docker can easily mount
        workspace_dir = os.path.abspath(f"./worker_workspaces/{job_id}")
        os.makedirs(workspace_dir, exist_ok=True)
        
        try:
            print(f"[{WORKER_ID}] Using local workspace directory: {workspace_dir}")
            if job.get("has_input_sandbox"):
                print(f"[{WORKER_ID}] Downloading input sandbox for {job_id}...")
                resp = requests.get(f"{MASTER_URL}/jobs/{job_id}/input", stream=True)
                if resp.status_code == 200:
                    tar_path = os.path.join(workspace_dir, "input.tar.gz")
                    
                    with open(tar_path, "wb") as buffer:
                        for chunk in resp.iter_content(chunk_size=8192):
                            buffer.write(chunk)
                        
                    with tarfile.open(tar_path, "r:gz") as tar:
                        tar.extractall(path=workspace_dir, filter ="data")
                    os.remove(tar_path)
            
            
            #download the checkpoint file if it exists
            if job.get("has_checkpoint"):
                print(f"[{WORKER_ID}] Downloading checkpoint for {job_id}...")
                resp = requests.get(f"{MASTER_URL}/jobs/{job_id}/checkpoint", stream=True)
                if resp.status_code == 200:
                    checkpoint_tar_path = os.path.join(workspace_dir, "checkpoint.tar.gz")
                    with open(checkpoint_tar_path, "wb") as buffer:
                        for chunk in resp.iter_content(chunk_size = 8192):
                            buffer.write(chunk)
                    with tarfile.open(checkpoint_tar_path, "r:gz") as tar:
                        tar.extractall(path=workspace_dir, filter ="data")
                    os.remove(checkpoint_tar_path)
                
            # dynamically build the volume mount dictionary
            volumes_dict = {workspace_dir: {'bind': '/workspace', 'mode': 'rw'}}
            if os.path.isdir(SHARED_DATA_DIR):
                volumes_dict[SHARED_DATA_DIR] = {'bind': SHARED_DATA_MOUNT, 'mode': 'ro'}
            else:
                print(f"[{WORKER_ID}] Warning: Local dataset path '{SHARED_DATA_DIR}' does not exist. Skipping mount.")
        
            '''Override any image ENTRYPOINT with ["/bin/sh", "-c"] and pass ["exec <command>"] so the target process becomes PID 1 inside the container and receives SIGTERM directly.'''
            # run the container detached
            print(f"[{WORKER_ID}] Executing: {command} in sandboxed environment.")
            container = client.containers.run(
                image = image,
                entrypoint = ["/bin/sh", "-c"],
                command = [f"exec {command}"],
                nano_cpus = nano_cpus,
                mem_limit = mem_limit, 
                volumes = volumes_dict,
                working_dir = '/workspace',
                environment = {"PYTHONUNBUFFERED": "1"},  # Ensures Python output is unbuffered
                detach=True
            )
            #without pythonunbuffered, pyhton inside a non-tty docker container (not configured to act like an interactive terminal) will buffer stdout and stderr  (default to 4kb block buffering), causing the worker to not see any output until the buffer is flushed (which may be at the end of execution). This is especially problematic for long-running jobs that produce output incrementally.
            
            
        
            with active_containers_lock:
                active_containers[job_id] = container
            update_job(job_id, status="RUNNING")
            start_time = time.time()
            grace_period = 10
            runtime_limit = job.get("estimated_runtime", 3600)
            evicted = False
            
            while True:
                container.reload()

                if container.status in ["exited", "dead"]:
                    result = container.wait()
                    raw_exit_code = result.get("StatusCode", -1)
                    break

                elapsed_time = time.time() - start_time
                if (elapsed_time > runtime_limit or job_id in vacated_by_master) and not evicted:
                    reason = "Master vacate request" if job_id in vacated_by_master else f"{runtime_limit}s runtime limit"
                    print(f"[{WORKER_ID}] Evicting job {job_id} ({reason}). Sending SIGTERM...")
                    threading.Thread(target=container.stop, kwargs={"timeout": grace_period}).start()
                    evicted = True
                time.sleep(2)

            vacated_by_master.discard(job_id)
            stdout = container.logs(stdout=True, stderr=False).decode("utf-8", errors="replace")
            stderr = container.logs(stdout=False, stderr=True).decode("utf-8", errors="replace")

            if evicted:
                stderr += f"\n[SYSTEM] Job gracefully vacated after exceeding {runtime_limit}s slice."

            container.remove()

            # Upload checkpoint upon eviction
            checkpoint_uploaded = False
            checkpoint_target = job.get("checkpoint_file", "")
            if evicted and checkpoint_target:
                checkpoint_path = os.path.join(workspace_dir, checkpoint_target)
                if os.path.exists(checkpoint_path):
                    print(f"[{WORKER_ID}] Found checkpoint '{checkpoint_target}'. Uploading for {job_id}...")
                    checkpoint_tar_path = os.path.join(workspace_dir, "checkpoint.tar.gz")
                    with tarfile.open(checkpoint_tar_path, "w:gz") as tar:
                        tar.add(checkpoint_path, arcname=checkpoint_target)

                    with open(checkpoint_tar_path, "rb") as f:
                        ckpt_resp = requests.post(
                            f"{MASTER_URL}/jobs/{job_id}/checkpoint",
                            files={"file": ("checkpoint.tar.gz", f, "application/gzip")}
                        )
                        checkpoint_uploaded = (ckpt_resp.status_code == 200)

            if job_id in terminated_by_master:
                terminated_by_master.discard(job_id)
                print(f"[{WORKER_ID}] Skipping output upload and outcome report for {job_id} (terminated by Master).")
            elif evicted:
                update_job(
                    job_id,
                    status="VACATED",
                    exit_code=raw_exit_code,
                    stdout=stdout,
                    stderr=stderr,
                    evicted=True,
                    checkpoint_saved=checkpoint_uploaded,
                )
            else:
                upload_failed_detail = None
                if job.get("has_output_sandbox") and raw_exit_code == 0:
                    out_tar_path = os.path.join(workspace_dir, "output.tar.gz")
                    with tarfile.open(out_tar_path, "w:gz") as tar:
                        for item in os.listdir(workspace_dir):
                            if item != "output.tar.gz":
                                tar.add(os.path.join(workspace_dir, item), arcname=item)

                    with open(out_tar_path, "rb") as f:
                        out_resp = requests.post(
                            f"{MASTER_URL}/jobs/{job_id}/output",
                            params={"worker_id": WORKER_ID},
                            files={"file": ("output.tar.gz", f, "application/gzip")},
                        )
                    if out_resp.status_code != 200:
                        upload_failed_detail = (
                            f"\n[SYSTEM] Output sandbox upload failed "
                            f"({out_resp.status_code}): {out_resp.text}"
                        )

                if upload_failed_detail is not None:
                    update_job(
                        job_id,
                        status="FAILED",
                        exit_code=raw_exit_code if raw_exit_code != 0 else -1,
                        stdout=stdout,
                        stderr=stderr + upload_failed_detail,
                    )
                else:
                    final_status = "COMPLETED" if raw_exit_code == 0 else "FAILED"
                    update_job(
                        job_id,
                        status=final_status,
                        exit_code=raw_exit_code,
                        stdout=stdout,
                        stderr=stderr,
                    )
            
        finally:
            with active_containers_lock:
                active_containers.pop(job_id, None)
            if job_id in tail_stop_events:
                tail_stop_events[job_id].set()
            # Clean up the physical directory after the job completes or fails
            shutil.rmtree(workspace_dir, ignore_errors=True)
            
    except Exception as e:
        #catch image pull or container run errors
        print(f"[{WORKER_ID}] Execution failed: {str(e)}")
        #3. update the job status
        update_job(job_id, status="FAILED", exit_code=-1, stderr=str(e))
    finally:
        with active_jobs_lock:
            active_jobs_count-=1
        print(f"[{WORKER_ID}] Freed slot from job {job_id}. Active jobs: {active_jobs_count}") 
    
def run_worker():
    """main loop for the worker to send heartbeats and process jobs"""
    try:
        get_docker_client()
    except docker.errors.DockerException:
        print("Error: Docker is not running. Please start Docker Engine.")
        raise SystemExit(1)

    print(f"[{WORKER_ID}] starting up...")
    
    hb_thread = threading.Thread(target=heartbeat_daemon, daemon=True)
    hb_thread.start()
    ctrl_thread = threading.Thread(target=control_channel_daemon, daemon=True)
    ctrl_thread.start()
    
    while True:
        job = fetch_job()
        if job:
            # Dispatch the execution to a background thread and immediately loop again
            job_thread = threading.Thread(target=execute_job_thread, args=(job,))
            job_thread.start()
            
            time.sleep(0.5)  # Short sleep to avoid overwhelming the master api with requests
        else:
            time.sleep(2)  # No jobs available, wait before polling again
             
if __name__ == "__main__":
    run_worker()
