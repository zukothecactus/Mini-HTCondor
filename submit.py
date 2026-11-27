import argparse
import requests
import os
import tarfile
import tempfile
import sys
from websockets import ConnectionClosedOK
from websockets.sync.client import connect as ws_connect
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK
from typing import Optional

MASTER_URL = os.getenv("MASTER_URL", "http://localhost:8000").rstrip("/")
WS_MASTER_URL = MASTER_URL.replace("http://", "ws://").replace("https://", "wss://")

def parse_sub_file(filepath):
    '''.sub file into a dictionary'''
    
    default_job_def = {
        "request_cpus": 1.0,
        "request_memory": 512.0,
        "requirements": "worker.offered_cpus_available >= job.required_cpus and worker.offered_ram_available >= job.required_ram",
        "transfer_input_files": "",
        "transfer_output_files": "true",
        "checkpoint_file": "",
        "estimated_runtime": 3600,
        "docker_image": "ubuntu:latest",
        "arguments": ""
    }
    
    queue_count = 1
    
    with open(filepath, 'r') as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            
            #the queue command specifies how many times identical jobs to spawn
            if line.lower().startswith('queue'):
                parts = line.split()
                if len(parts) >1:
                    queue_count = int(parts[1])
                break # Stop reading after the queue command
            
            if '=' in line:
                key, value = line.split('=', 1)
                key = key.strip().lower()
                value = value.strip()
                default_job_def[key] = value   
                
    return default_job_def, queue_count

def submit_jobs(submit_filepath):
    '''translate the parsed dictionary into a REST payload (for the master) and handle sandboxing (input/output files)'''
    default_job_def, queue_count = parse_sub_file(submit_filepath)
    
    for i in range(queue_count):
        #mapping the dict to the pydatic models
        executable = default_job_def.get("executable", "echo 'No executable specified'")
        arguments = default_job_def.get("arguments", "")
        input_files_str = default_job_def.get("transfer_input_files", "")

        payload = {
            "docker_image": default_job_def.get("docker_image"),
            "command": f"{executable} {arguments}".strip(),
            "status": "SPOOLING" if input_files_str else "QUEUED",
            "required_cpus": float(default_job_def.get("request_cpus")),
            "required_ram": float(default_job_def.get("request_memory")),
            "requirements": default_job_def.get("requirements"),
            "estimated_runtime": int(default_job_def.get("estimated_runtime")),
            "has_output_sandbox": str(default_job_def.get("transfer_output_files")).lower() == "true",
            "checkpoint_file": default_job_def.get("checkpoint_file", ""),
        }
        
        resp = requests.post(f"{MASTER_URL}/jobs", json=payload)
        if resp.status_code != 200:
            print(f"Error submitting job: {resp.text}")
            continue
        
        job = resp.json()
        job_id = job.get("job_id")
        print(f"[{i+1}/{queue_count}] Job {job_id} submitted successfully.")
        
        #handling file sandboxing (input files)
        input_files_str = default_job_def.get("transfer_input_files", "")
        if input_files_str:
            input_files = [f.strip() for f in input_files_str.split(',') if f.strip()]
            
            #temporary compressed tarball for the input files
            with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp_tar:
                tar_path = tmp_tar.name
                
            with tarfile.open(tar_path, "w:gz") as tar:
                for file_path in input_files:
                    if os.path.exists(file_path):
                        # arcname ensures we don't preserve the local absolute path structure
                        tar.add(file_path, arcname=os.path.basename(file_path))
                    else:
                        print(f"      -> Warning: Input file '{file_path}' not found locally!")
                        
            #upload the tarball to the master
            with open(tar_path, 'rb') as f_data:
                upload_resp = requests.post(
                    f"{MASTER_URL}/jobs/{job_id}/input",
                    files={"file": ("input.tar.gz", f_data, "application/gzip")}
                )
            
            os.remove(tar_path) # Clean up the local temp file
            
            if upload_resp.status_code == 200:
                print(f"      -> Input sandbox packaged and uploaded.")
            else:
                print(f"      -> Failed to upload sandbox: {upload_resp.text}")
                
def tail_job(job_id: str):
    """Connects to Master WebSocket and streams container logs to stdout."""
    uri = f"{WS_MASTER_URL}/ws/jobs/{job_id}/stream"
    try:
        with ws_connect(uri) as ws:
            while True:
                chunk = ws.recv()
                sys.stdout.write(chunk)
                sys.stdout.flush()
    except ConnectionClosedOK:
        pass
    except ConnectionClosedError as e:
        print(f"\n[TAIL] Stream closed unexpectedly: {e}")
    except KeyboardInterrupt:
        print("\n[TAIL] Detached from log stream (job continues running on cluster).")   
    
# CLI commands for status and job actions 
def cmd_q():
    """Display the status of all jobs."""
    jobs_data = requests.get(f"{MASTER_URL}/status/jobs").json()
    print(f"{'JOB_ID':<38} {'OWNER':<14} {'STATUS':<10} {'RUNTIME':<9} {'RETRIES':<8} {'WORKER':<22} {'CMD'}")
    print("-" * 121)
    for j in jobs_data:
        rt = f"{j['elapsed_runtime']}s" if j["elapsed_runtime"] is not None else "-"
        if j["status"] == "FLOCKED" and j.get("remote_master_url"):
            peer_host = j["remote_master_url"].replace("http://", "").replace("https://", "")
            worker = f"flock@{peer_host}"
        else:
            worker = j["assigned_worker_id"] or "-"
        retries = f"{j['retry_count']}/{j['max_retries']}"
        print(f"{j['job_id']:<38} {j['submitter_id']:<14} {j['status']:<10} {rt:<9} {retries:<8} {worker:<22} {j['command']}")
        if j["status"] == "HELD" and j.get("hold_reason"):
            print(f"   └─ HoldReason: {j['hold_reason']}")

def cmd_status():
    workers_data = requests.get(f"{MASTER_URL}/status/workers").json()
    print(f"{'WORKER_ID':<18} {'STATE':<8} {'CPUS (AVAIL/TOT)':<18} {'RAM MB (AVAIL/TOT)':<20} {'HB_AGE':<8} {'ATTRIBUTES'}")
    print("-" * 115)
    for w in workers_data:
        cpus = f"{w['cpus_available']}/{w['cpus_total']}"
        ram = f"{w['ram_available']}/{w['ram_total']}"
        hb = f"{w['heartbeat_age_sec']}s"
        print(f"{w['worker_id']:<18} {w['status']:<8} {cpus:<18} {ram:<20} {hb:<8} START={w['start_expression']} | {w['custom_attributes']}")

def cmd_job_action(job_id: str, action: str, reason: Optional[str] = None):
    payload = {"action": action}
    if reason:
        payload["reason"] = reason
    resp = requests.post(f"{MASTER_URL}/jobs/{job_id}/action", json=payload)
    if resp.status_code == 200:
        print(resp.json()["message"])
    else:
        print(f"Error ({resp.status_code}): {resp.json().get('detail', resp.text)}")
             
def fetch_output(job_id: str):
    """Downloads the output sandbox tarball for a completed job."""
    resp = requests.get(f"{MASTER_URL}/jobs/{job_id}/output", stream=True)
    if resp.status_code != 200:
        print(f"Error ({resp.status_code}): {resp.json().get('detail', resp.text)}")
        return
    out_filename = f"{job_id}_out.tar.gz"
    with open(out_filename, "wb") as f:
        for chunk in resp.iter_content(chunk_size=8192):
            f.write(chunk)
    print(f"Downloaded output sandbox to {out_filename}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mini-HTCondor Submit & Cluster CLI")
    parser.add_argument("sub_file", nargs="?", help="Path to the .sub file to submit")

    group = parser.add_mutually_exclusive_group()
    group.add_argument("--q", action="store_true", help="Display the job queue (condor_q)")
    group.add_argument("--status", action="store_true", help="Display worker node status (condor_status)")
    group.add_argument("--tail", metavar="JOB_ID", help="Stream real-time logs of a job (condor_tail)")
    group.add_argument("--hold", metavar="JOB_ID", help="Place a job on hold (condor_hold)")
    group.add_argument("--release", metavar="JOB_ID", help="Release a held job back to QUEUED (condor_release)")
    group.add_argument("--rm", metavar="JOB_ID", help="Remove/cancel a job (condor_rm)")
    group.add_argument("--fetch-output", metavar="JOB_ID", help="Download output sandbox tarball")

    parser.add_argument("--reason", metavar="TEXT", help="Optional hold reason (used with --hold)")

    args = parser.parse_args()

    has_flag = any([args.q, args.status, args.tail, args.hold, args.release, args.rm, args.fetch_output])
    if args.sub_file and has_flag:
        parser.error("Cannot combine a .sub file with --q, --status, --tail, --hold, --release, or --rm.")

    if args.q:
        cmd_q()
    elif args.status:
        cmd_status()
    elif args.tail:
        tail_job(args.tail)
    elif args.hold:
        cmd_job_action(args.hold, "hold", reason=args.reason)
    elif args.release:
        cmd_job_action(args.release, "release")
    elif args.rm:
        cmd_job_action(args.rm, "remove")
    elif args.sub_file:
        submit_jobs(args.sub_file)
    elif args.fetch_output:
        fetch_output(args.fetch_output)
    else:
        parser.error("Provide a .sub file or one of --q, --status, --tail, --hold, --release, --rm.")
            