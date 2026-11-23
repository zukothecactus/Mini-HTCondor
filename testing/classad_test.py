import pytest
from fastapi.testclient import TestClient

from classad import (
    UNDEFINED,
    evaluate_classad_bool,
    evaluate_classad_float,
)
from models import Job, Worker, WorkerStatus, JobStatus
import master


@pytest.fixture
def sample_worker():
    return Worker(
        worker_id="worker-el9-01",
        status=WorkerStatus.IDLE,
        offered_cpus_total=8.0,
        offered_cpus_available=8.0,
        offered_ram_total=16384,
        offered_ram_available=16384,
        start_expression="job.required_cpus >= 2.0",
        rank_expression="10.0 if 'Run2012BC_DoubleMuParked_Muons' in job.requirements else 1.0",
        custom_attributes={
            "os_family": "el9",
            "has_cvmfs": True,
            "cached_datasets": ["Run2012BC_DoubleMuParked_Muons"],
        },
    )


@pytest.fixture
def sample_job():
    return Job(
        job_id="job-cms-01",
        docker_image="python:3.10-slim",
        command="python script_cvmfs.py",
        required_cpus=2.0,
        required_ram=1024.0,
        requirements="worker.has_cvmfs == True and 'Run2012BC_DoubleMuParked_Muons' in worker.cached_datasets",
        custom_attributes={"experiment": "CMS"},
    )


# 1. Three-Valued Kleene Logic & UNDEFINED Propagation
def test_undefined_attribute_handling(sample_job, sample_worker):
    # Missing attribute evaluates to UNDEFINED -> coerces to False at top level
    assert evaluate_classad_bool('worker.gpu_model == "H100"', sample_job, sample_worker) is False

    # Short-circuit OR with True succeeds even when the other branch is UNDEFINED
    assert evaluate_classad_bool('worker.has_cvmfs == True or worker.gpu_model == "H100"', sample_job, sample_worker) is True

    # Short-circuit AND with False fails cleanly without AttributeError
    assert evaluate_classad_bool('worker.has_cvmfs == False and worker.nonexistent_attr > 5', sample_job, sample_worker) is False

    # Explicit UNDEFINED identity checks (analogous to HTCondor =?= and =!=)
    assert evaluate_classad_bool("worker.gpu_model is UNDEFINED", sample_job, sample_worker) is True
    assert evaluate_classad_bool("worker.has_cvmfs is not UNDEFINED", sample_job, sample_worker) is True


# 2. AST Sandbox Escape Resistance
@pytest.mark.parametrize(
    "malicious_expr",
    [
        "().__class__.__bases__[0].__subclasses__()",
        "__import__('os').system('echo pwned')",
        "worker._custom_attributes",
        "[x for x in range(10)]",
        "lambda: True",
        "1 / 0",
    ],
)
def test_sandbox_blocks_exploits(malicious_expr, sample_job, sample_worker):
    assert evaluate_classad_bool(malicious_expr, sample_job, sample_worker) is False
    assert evaluate_classad_float(malicious_expr, sample_job, sample_worker) == 0.0


# 3. Core Field Precedence (Anti-Spoofing)
def test_core_fields_cannot_be_spoofed(sample_job, sample_worker):
    sample_worker.custom_attributes["offered_cpus_available"] = 999.0
    # Real offered_cpus_available is 8.0, so requiring 64 CPUs must still fail
    assert evaluate_classad_bool("worker.offered_cpus_available >= 64.0", sample_job, sample_worker) is False


# 4. End-to-End Bilateral Matchmaking via FastAPI TestClient
def test_bilateral_start_and_rank_matchmaking():
    master.jobs.clear()
    master.workers.clear()
    client = TestClient(master.app)

    # Register a specialized node: only accepts >= 2 CPUs, ranks CMS jobs higher (10.0 vs 1.0)
    hb_resp = client.post(
        "/workers/worker-highmem/heartbeat",
        json={
            "status": "IDLE",
            "offered_cpus": 8.0,
            "offered_ram": 16384,
            "start_expression": "job.required_cpus >= 2.0",
            "rank_expression": "10.0 if job.experiment == 'CMS' else 1.0",
            "custom_attributes": {"has_cvmfs": True},
        },
    )
    assert hb_resp.status_code == 200

    # Job A: Submitted first, 1 CPU -> should be REJECTED by worker's START expression
    client.post(
        "/jobs",
        json={
            "job_id": "job-small-rejected",
            "docker_image": "python:3.10-slim",
            "command": "echo small",
            "required_cpus": 1.0,
            "required_ram": 512.0,
        },
    )

    # Job B: Submitted second, 2 CPUs, non-CMS -> passes START, RANK = 1.0
    client.post(
        "/jobs",
        json={
            "job_id": "job-general-2cpu",
            "docker_image": "python:3.10-slim",
            "command": "echo general",
            "required_cpus": 2.0,
            "required_ram": 1024.0,
            "custom_attributes": {"experiment": "ATLAS"},
        },
    )

    # Job C: Submitted third, 2 CPUs, CMS -> passes START, RANK = 10.0 (should win!)
    client.post(
        "/jobs",
        json={
            "job_id": "job-cms-2cpu",
            "docker_image": "python:3.10-slim",
            "command": "echo cms",
            "required_cpus": 2.0,
            "required_ram": 1024.0,
            "custom_attributes": {"experiment": "CMS"},
        },
    )

    # First poll should pick Job C (highest RANK among jobs passing START)
    next_1 = client.get("/jobs/next", params={"worker_id": "worker-highmem"}).json()
    assert next_1["job_id"] == "job-cms-2cpu"

    # Second poll should pick Job B
    next_2 = client.get("/jobs/next", params={"worker_id": "worker-highmem"}).json()
    assert next_2["job_id"] == "job-general-2cpu"

    # Third poll must return None because Job A (1 CPU) violates worker START
    next_3 = client.get("/jobs/next", params={"worker_id": "worker-highmem"}).json()
    assert next_3 is None
    assert master.jobs["job-small-rejected"].status == JobStatus.QUEUED