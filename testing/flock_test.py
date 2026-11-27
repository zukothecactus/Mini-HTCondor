import io
import os
import subprocess
import sys
import tarfile
import time
import httpx
import pytest

from pathlib import Path

# Works whether flock_test.py is placed in the root folder or inside testing/
_HERE = Path(__file__).resolve().parent
PROJECT_ROOT = _HERE if (_HERE / "master.py").exists() else _HERE.parent

def _wait_for_master(url: str, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(f"{url}/status/workers", timeout=1.0)
            if r.status_code == 200:
                return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"Master at {url} failed to start within {timeout}s")


@pytest.fixture
def federated_masters(tmp_path):
    url_a = "http://127.0.0.1:18000"
    url_b = "http://127.0.0.1:18001"

    env_base = os.environ.copy()
    env_a = {
        **env_base,
        "SPOOL_DIR": str(tmp_path / "spool_a"),
        "SELF_MASTER_URL": url_a,
        "FLOCK_NODES": url_b,
        "FLOCK_WAIT_THRESHOLD": "1",
    }
    env_b = {
        **env_base,
        "SPOOL_DIR": str(tmp_path / "spool_b"),
        "SELF_MASTER_URL": url_b,
        "FLOCK_NODES": url_a,  # Bidirectional to verify hop_count prevents ping-pong loops
        "FLOCK_WAIT_THRESHOLD": "1",
    }

    proc_a = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "master:app", "--host", "127.0.0.1", "--port", "18000"],
        cwd=str(PROJECT_ROOT),
        env=env_a,
    )
    proc_b = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "master:app", "--host", "127.0.0.1", "--port", "18001"],
        cwd=str(PROJECT_ROOT),
        env=env_b,
    )
    try:
        _wait_for_master(url_a)
        _wait_for_master(url_b)
        yield url_a, url_b
    finally:
        proc_a.terminate()
        proc_b.terminate()
        proc_a.wait(timeout=5)
        proc_b.wait(timeout=5)


def _make_tar_bytes(filename: str, content: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo(name=filename)
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    buf.seek(0)
    return buf.read()


def test_end_to_end_flock_spillover_and_output_return(federated_masters):
    url_a, url_b = federated_masters

    # Register a worker ONLY on Peer Master B
    hb = httpx.post(
        f"{url_b}/workers/worker-peer-b1/heartbeat",
        json={
            "status": "IDLE",
            "offered_cpus": 4.0,
            "offered_ram": 8192,
            "custom_attributes": {"has_cvmfs": True},
        },
    )
    assert hb.status_code == 200

    # Submit job with input sandbox to Origin Master A (which has 0 workers)
    job_resp = httpx.post(
        f"{url_a}/jobs",
        json={
            "job_id": "origin-job-001",
            "docker_image": "python:3.10-slim",
            "command": "python analysis.py",
            "status": "SPOOLING",
            "required_cpus": 2.0,
            "required_ram": 1024.0,
            "has_input_sandbox": True,
            "has_output_sandbox": True,
        },
    )
    assert job_resp.status_code == 200

    in_tar = _make_tar_bytes("analysis.py", b"print('hello from peer B')")
    up_in = httpx.post(
        f"{url_a}/jobs/origin-job-001/input",
        files={"file": ("input.tar.gz", in_tar, "application/gzip")},
    )
    assert up_in.status_code == 200

    # Wait for Master A's reconciliation loop to flock the job to Master B
    remote_job_id = None
    for _ in range(25):
        j = httpx.get(f"{url_a}/jobs/origin-job-001").json()
        if j["status"] == "FLOCKED":
            remote_job_id = j["remote_job_id"]
            assert j["remote_master_url"] == url_b
            break
        time.sleep(0.5)
    assert remote_job_id is not None

    # Simulate Peer Worker B polling, verifying input sandbox arrived, and completing
    claimed = httpx.get(f"{url_b}/jobs/next", params={"worker_id": "worker-peer-b1"}).json()
    assert claimed["job_id"] == remote_job_id
    assert claimed["hop_count"] == 1

    peer_in = httpx.get(f"{url_b}/jobs/{remote_job_id}/input")
    assert peer_in.status_code == 200

    out_tar = _make_tar_bytes("result.txt", b"dimuon_mass=91.1876")
    up_out = httpx.post(
        f"{url_b}/jobs/{remote_job_id}/output",
        files={"file": ("output.tar.gz", out_tar, "application/gzip")},
    )
    assert up_out.status_code == 200

    done = httpx.put(
        f"{url_b}/jobs/{remote_job_id}",
        json={"status": "COMPLETED", "exit_code": 0, "stdout": "done\n"},
    )
    assert done.status_code == 200

    # Verify Origin Master A receives webhook, marks COMPLETED, and serves output sandbox
    for _ in range(20):
        origin_j = httpx.get(f"{url_a}/jobs/origin-job-001").json()
        if origin_j["status"] == "COMPLETED":
            assert origin_j["stdout"] == "done\n"
            assert origin_j["has_output_sandbox"] is True
            break
        time.sleep(0.3)
    else:
        pytest.fail("Origin Master A did not finalize FLOCKED job via callback")

    origin_out = httpx.get(f"{url_a}/jobs/origin-job-001/output")
    assert origin_out.status_code == 200


def test_cascading_remove_and_anti_loop(federated_masters):
    url_a, url_b = federated_masters

    # Register worker on Peer B so Master A flocks the job
    httpx.post(
        f"{url_b}/workers/worker-peer-b2/heartbeat",
        json={"status": "IDLE", "offered_cpus": 4.0, "offered_ram": 8192},
    )

    httpx.post(
        f"{url_a}/jobs",
        json={
            "job_id": "origin-job-cancel",
            "docker_image": "python:3.10-slim",
            "command": "sleep 60",
            "required_cpus": 1.0,
            "required_ram": 512.0,
        },
    )

    remote_id = None
    for _ in range(25):
        j = httpx.get(f"{url_a}/jobs/origin-job-cancel").json()
        if j["status"] == "FLOCKED":
            remote_id = j["remote_job_id"]
            break
        time.sleep(0.5)
    assert remote_id is not None

    # Issue condor_rm on Origin A -> must cascade REMOVED to Peer B
    rm = httpx.post(f"{url_a}/jobs/origin-job-cancel/action", json={"action": "remove"})
    assert rm.status_code == 200

    peer_j = httpx.get(f"{url_b}/jobs/{remote_id}").json()
    assert peer_j["status"] == "REMOVED"