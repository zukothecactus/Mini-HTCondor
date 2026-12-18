import io
import tarfile
from unittest.mock import MagicMock

import docker
from fastapi.testclient import TestClient

import master
import worker
from models import JobStatus


def _make_tar_bytes(filename: str, content: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo(name=filename)
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    buf.seek(0)
    return buf.read()


def test_ensure_image_uses_local_before_pull():
    client = MagicMock()
    worker.ensure_image(client, "cms-dimuon:latest")
    client.images.get.assert_called_once_with("cms-dimuon:latest")
    client.images.pull.assert_not_called()

    client2 = MagicMock()
    client2.images.get.side_effect = docker.errors.ImageNotFound("missing")
    worker.ensure_image(client2, "python:3.12-slim")
    client2.images.pull.assert_called_once_with("python:3.12-slim")


def test_cvmfs_advertisement_reflects_disk_state(tmp_path, monkeypatch):
    missing_dir = tmp_path / "nonexistent"
    monkeypatch.setattr(worker, "SHARED_DATA_DIR", str(missing_dir))
    assert worker.get_cvmfs_advertisement() == (False, [])

    data_dir = tmp_path / "shared"
    data_dir.mkdir()
    (data_dir / "Run2012BC_DoubleMuParked_Muons.root").write_bytes(b"fake")
    (data_dir / "notes.txt").write_text("ignore")
    monkeypatch.setattr(worker, "SHARED_DATA_DIR", str(data_dir))
    assert worker.get_cvmfs_advertisement() == (True, ["Run2012BC_DoubleMuParked_Muons"])


def test_execute_job_overrides_entrypoint_and_fails_on_output_upload_error(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(worker, "SHARED_DATA_DIR", str(tmp_path / "no_shared"))

    fake_container = MagicMock()
    fake_container.status = "exited"
    fake_container.wait.return_value = {"StatusCode": 0}
    fake_container.logs.side_effect = [b"ok\n", b""]

    fake_client = MagicMock()
    fake_client.containers.run.return_value = fake_container
    monkeypatch.setattr(worker, "get_docker_client", lambda: fake_client)

    updates = []
    monkeypatch.setattr(
        worker,
        "update_job",
        lambda job_id, status, **kwargs: updates.append((job_id, status, kwargs)),
    )

    # Simulate HTTP 409 rejection from Master on output sandbox upload
    fake_resp = MagicMock()
    fake_resp.status_code = 409
    fake_resp.text = "Worker no longer owns job"
    monkeypatch.setattr(worker.requests, "post", lambda *args, **kwargs: fake_resp)

    job = {
        "job_id": "job-ep-test",
        "docker_image": "cms-dimuon:latest",
        "command": "dimuon environment",
        "required_cpus": 1.0,
        "required_ram": 512.0,
        "estimated_runtime": 60,
        "has_input_sandbox": False,
        "has_output_sandbox": True,
    }
    worker.execute_job_thread(job)

    _, kwargs = fake_client.containers.run.call_args
    assert kwargs["entrypoint"] == ["/bin/sh", "-c"]
    assert kwargs["command"] == ["exec dimuon environment"]
    assert updates[-1][1] == "FAILED"
    assert "Output sandbox upload failed (409)" in updates[-1][2]["stderr"]


def test_master_output_upload_rejects_zombie_and_terminal_jobs(tmp_path, monkeypatch):
    monkeypatch.setattr(master, "SPOOL_DIR", tmp_path)
    master.jobs.clear()
    master.workers.clear()
    client = TestClient(master.app)

    client.post(
        "/workers/worker-a/heartbeat",
        json={"status": "IDLE", "offered_cpus": 4.0, "offered_ram": 8192},
    )
    client.post(
        "/jobs",
        json={
            "job_id": "job-owner-check",
            "docker_image": "cms-dimuon:latest",
            "command": "dimuon environment",
            "has_output_sandbox": True,
        },
    )
    claimed = client.get("/jobs/next", params={"worker_id": "worker-a"}).json()
    assert claimed["job_id"] == "job-owner-check"

    tar_bad = _make_tar_bytes("shard.json", b'{"from":"zombie"}')
    tar_good = _make_tar_bytes("shard.json", b'{"from":"owner"}')

    # Wrong worker_id must be rejected with 409
    r_zombie = client.post(
        "/jobs/job-owner-check/output",
        params={"worker_id": "worker-zombie"},
        files={"file": ("output.tar.gz", tar_bad, "application/gzip")},
    )
    assert r_zombie.status_code == 409
    assert not (tmp_path / "job-owner-check_out.tar.gz").exists()

    # Legitimate assigned worker succeeds
    r_ok = client.post(
        "/jobs/job-owner-check/output",
        params={"worker_id": "worker-a"},
        files={"file": ("output.tar.gz", tar_good, "application/gzip")},
    )
    assert r_ok.status_code == 200
    assert (tmp_path / "job-owner-check_out.tar.gz").read_bytes() == tar_good

    # Mark COMPLETED; subsequent late uploads must be rejected with 409 without overwriting
    done = client.put(
        "/jobs/job-owner-check",
        json={"status": JobStatus.COMPLETED.value, "worker_id": "worker-a", "exit_code": 0},
    )
    assert done.status_code == 200

    r_late = client.post(
        "/jobs/job-owner-check/output",
        params={"worker_id": "worker-a"},
        files={"file": ("output.tar.gz", tar_bad, "application/gzip")},
    )
    assert r_late.status_code == 409
    assert (tmp_path / "job-owner-check_out.tar.gz").read_bytes() == tar_good
    # No stray temp files left behind
    assert list(tmp_path.glob("*.tmp")) == []
