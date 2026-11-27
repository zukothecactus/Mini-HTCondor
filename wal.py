import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

from models import Job

class JobQueueWAL:
    """Append-only Write-Ahead Log modeled on HTCondor's schedd job_queue.log."""
    
    def __init__(self, spool_dir: Path, compaction_threshold: int = 100):
        self.spool_dir = spool_dir
        self.spool_dir.mkdir(exist_ok=True)
        self.log_path = self.spool_dir / "job_queue.log"
        self.tmp_path = self.spool_dir / "job_queue.log.tmp"
        self.compaction_threshold = compaction_threshold
        self._lock = threading.Lock()
        self._seq = 0
        self._uncompacted_ops = 0 # Count of operations since last compaction

    def _fsync_write(self, file_obj, line: str) -> None:
        file_obj.write(line)
        file_obj.flush()
        os.fsync(file_obj.fileno())

    def _append(self, op: str, job_id: str, payload: Dict[str, Any], jobs_snapshot: Dict[str, Job]) -> None:
        with self._lock:
            self._seq += 1
            record = {
                "seq": self._seq,
                "ts": datetime.now(timezone.utc).isoformat(),
                "op": op,
                "job_id": job_id,
                **payload,
            }
            with open(self.log_path, "a", encoding="utf-8") as f:
                self._fsync_write(f, json.dumps(record, default=str) + "\n")

            self._uncompacted_ops += 1
            if self._uncompacted_ops >= self.compaction_threshold:
                self._compact_unlocked(jobs_snapshot)

    def log_new_job(self, job: Job, jobs_snapshot: Dict[str, Job]) -> None:
        """Opcode 101 equivalent: records full initial job ClassAd."""
        self._append("NEW_JOB", job.job_id, {"data": job.model_dump(mode="json")}, jobs_snapshot)

    def log_set_attr(self, job_id: str, delta: Dict[str, Any], jobs_snapshot: Dict[str, Job]) -> None:
        """Opcode 103 equivalent: records only mutated attributes."""
        if not delta:
            return
        self._append("SET_ATTR", job_id, {"delta": delta}, jobs_snapshot)

    def _compact_unlocked(self, jobs_snapshot: Dict[str, Job]) -> None:
        """Writes a clean baseline snapshot to .tmp, fsyncs, and atomically replaces job_queue.log."""
        with open(self.tmp_path, "w", encoding="utf-8") as f:
            for job_id, job in jobs_snapshot.items():
                self._seq += 1
                record = {
                    "seq": self._seq,
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "op": "NEW_JOB",
                    "job_id": job_id,
                    "data": job.model_dump(mode="json"),
                }
                f.write(json.dumps(record, default=str) + "\n")
            f.flush()
            os.fsync(f.fileno())

        # Atomic on both POSIX and Windows NTFS
        os.replace(self.tmp_path, self.log_path)
        self._uncompacted_ops = 0
        print(f"[WAL] Compacted job_queue.log ({len(jobs_snapshot)} active records).")

    def recover(self) -> Dict[str, Job]:
        """Replays job_queue.log on Master startup and truncates any torn trailing record."""
        with self._lock:
            # Remove incomplete temp file if Master crashed mid-compaction
            if self.tmp_path.exists():
                self.tmp_path.unlink()

            if not self.log_path.exists():
                return {}

            raw_jobs: Dict[str, Dict[str, Any]] = {}
            valid_offset = 0
            truncated = False

            with open(self.log_path, "r+", encoding="utf-8") as f:
                while True:
                    line = f.readline()
                    if not line:
                        break
                    # A crash mid-write lacks a trailing newline or produces invalid JSON
                    if not line.endswith("\n"):
                        truncated = True
                        break
                    try:
                        rec = json.loads(line)
                        op = rec["op"]
                        jid = rec["job_id"]
                        self._seq = max(self._seq, rec.get("seq", 0))

                        if op == "NEW_JOB":
                            raw_jobs[jid] = rec["data"]
                        elif op == "SET_ATTR" and jid in raw_jobs:
                            raw_jobs[jid].update(rec["delta"])
                        elif op == "DELETE_JOB":
                            raw_jobs.pop(jid, None)

                        valid_offset = f.tell()
                        self._uncompacted_ops += 1
                    except (json.JSONDecodeError, KeyError):
                        truncated = True
                        break

                if truncated:
                    print(f"[WAL] Detected torn tail record in job_queue.log. Truncating to byte {valid_offset}.")
                    f.seek(valid_offset)
                    f.truncate()
                    f.flush()
                    os.fsync(f.fileno())

            recovered = {jid: Job(**data) for jid, data in raw_jobs.items()}
            print(f"[WAL] Recovered {len(recovered)} jobs from job_queue.log (seq={self._seq}).")
            return recovered