import threading
import time
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Tuple


def _escape_label(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_labels(labels: Dict[str, Any]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{_escape_label(v)}"' for k, v in sorted(labels.items()))
    return f"{{{inner}}}"


class HistogramMetric:
    """Thread-safe Prometheus Histogram supporting cumulative buckets, _sum, and _count."""

    DEFAULT_BUCKETS: Tuple[float, ...] = (
        0.0005,
        0.001,
        0.0025,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.5,
        5.0,
    )

    def __init__(self, name: str, help_text: str, buckets: Iterable[float] = DEFAULT_BUCKETS):
        self.name = name
        self.help_text = help_text
        self.buckets = tuple(sorted(buckets))
        self._lock = threading.Lock()
        self._bucket_counts = [0 for _ in self.buckets]
        self._sum = 0.0
        self._count = 0

    def observe(self, value: float) -> None:
        with self._lock:
            self._sum += value
            self._count += 1
            for idx, bound in enumerate(self.buckets):
                if value <= bound:
                    self._bucket_counts[idx] += 1

    def render(self) -> List[str]:
        with self._lock:
            lines = [
                f"# HELP {self.name} {self.help_text}",
                f"# TYPE {self.name} histogram",
            ]
            for bound, count in zip(self.buckets, self._bucket_counts):
                lines.append(f'{self.name}_bucket{{le="{bound}"}} {count}')
            lines.append(f'{self.name}_bucket{{le="+Inf"}} {self._count}')
            lines.append(f"{self.name}_sum {self._sum:.6f}")
            lines.append(f"{self.name}_count {self._count}")
            return lines


class CounterMetric:
    """Thread-safe Prometheus Counter supporting optional label sets."""

    def __init__(self, name: str, help_text: str, label_names: Tuple[str, ...] = ()):
        self.name = name
        self.help_text = help_text
        self.label_names = label_names
        self._lock = threading.Lock()
        self._values: Dict[Tuple[str, ...], float] = defaultdict(float)
        if not label_names:
            self._values[()] = 0.0

    def inc(self, amount: float = 1.0, **labels: Any) -> None:
        unexpected = set(labels.keys()) - set(self.label_names)
        if unexpected:
            raise ValueError(f"Unexpected label(s) {sorted(unexpected)} for metric {self.name}")
        key = tuple(str(labels.get(k, "")) for k in self.label_names)
        with self._lock:
            self._values[key] += amount

    def render(self) -> List[str]:
        with self._lock:
            lines = [
                f"# HELP {self.name} {self.help_text}",
                f"# TYPE {self.name} counter",
            ]
            for key, val in sorted(self._values.items()):
                label_dict = dict(zip(self.label_names, key))
                lines.append(f"{self.name}{_format_labels(label_dict)} {val}")
            return lines


class ClusterMetricsRegistry:
    """Central telemetry registry modeled on CERN LXBATCH / HTCondor MONIT exporters."""

    def __init__(self) -> None:
        self.submissions_total = CounterMetric(
            "mini_htcondor_job_submissions_total",
            "Total number of jobs submitted to this Master node.",
        )
        self.matchmaking_cycles_total = CounterMetric(
            "mini_htcondor_matchmaking_cycles_total",
            "Total ClassAd negotiation polls partitioned by outcome.",
            label_names=("result",),
        )
        self.matchmaking_duration_seconds = HistogramMetric(
            "mini_htcondor_matchmaking_duration_seconds",
            "Latency of bilateral ClassAd matchmaking, Fair-Share sorting, and backfilling.",
        )
        self.wal_appends_total = CounterMetric(
            "mini_htcondor_wal_appends_total",
            "Total fsync-backed transactional records appended to job_queue.log.",
            label_names=("op",),
        )
        self.wal_compactions_total = CounterMetric(
            "mini_htcondor_wal_compactions_total",
            "Total atomic os.replace() compactions performed on job_queue.log.",
        )
        self.wal_fsync_duration_seconds = HistogramMetric(
            "mini_htcondor_wal_fsync_duration_seconds",
            "Disk flush + fsync latency for WAL state transitions.",
        )
        self.evictions_total = CounterMetric(
            "mini_htcondor_job_evictions_total",
            "Total graceful SIGTERM job evictions (VACATE -> IDLE transitions).",
            label_names=("checkpoint_saved",),
        )
        self.flocked_jobs_total = CounterMetric(
            "mini_htcondor_flocked_jobs_total",
            "Total federated grid spillover events across peer Masters.",
            label_names=("event",),
        )

    def render_prometheus(self, jobs: Dict[str, Any], workers: Dict[str, Any], lock: Any = None) -> str:
        """Renders live cluster state gauges + cumulative counters in Prometheus text format."""
        lines: List[str] = []

        if lock is not None:
            with lock:
                jobs_snapshot = list(jobs.values())
                workers_snapshot = list(workers.values())
        else:
            jobs_snapshot = list(jobs.values())
            workers_snapshot = list(workers.values())

        # 1. Live Job Queue State Gauges
        status_counts: Dict[str, int] = defaultdict(int)
        for job in jobs_snapshot:
            status_val = job.status.value if hasattr(job.status, "value") else str(job.status)
            status_counts[status_val] += 1

        lines.append("# HELP mini_htcondor_jobs_state Current number of jobs in each lifecycle state.")
        lines.append("# TYPE mini_htcondor_jobs_state gauge")
        if status_counts:
            for st, count in sorted(status_counts.items()):
                lines.append(f'mini_htcondor_jobs_state{{status="{_escape_label(st)}"}} {count}')
        else:
            lines.append('mini_htcondor_jobs_state{status="QUEUED"} 0')

        # 2. Live Worker Pool & Resource Capacity Gauges
        worker_status_counts: Dict[str, int] = defaultdict(int)
        cpus_total = 0.0
        cpus_avail = 0.0
        ram_total = 0
        ram_avail = 0

        for w in workers_snapshot:
            w_status = w.status.value if hasattr(w.status, "value") else str(w.status)
            worker_status_counts[w_status] += 1
            if w_status != "DEAD":
                cpus_total += float(w.offered_cpus_total)
                cpus_avail += float(w.offered_cpus_available)
                ram_total += int(w.offered_ram_total)
                ram_avail += int(w.offered_ram_available)

        lines.append("# HELP mini_htcondor_workers_state Current number of registered workers by state.")
        lines.append("# TYPE mini_htcondor_workers_state gauge")
        if worker_status_counts:
            for st, count in sorted(worker_status_counts.items()):
                lines.append(f'mini_htcondor_workers_state{{status="{_escape_label(st)}"}} {count}')
        else:
            lines.append('mini_htcondor_workers_state{status="IDLE"} 0')

        cpu_util = max(0.0, min(1.0, ((cpus_total - cpus_avail) / cpus_total))) if cpus_total > 0 else 0.0
        ram_util = max(0.0, min(1.0, ((ram_total - ram_avail) / ram_total))) if ram_total > 0 else 0.0

        lines.extend([
            "# HELP mini_htcondor_cluster_cpus_total Total offered CPUs across live workers.",
            "# TYPE mini_htcondor_cluster_cpus_total gauge",
            f"mini_htcondor_cluster_cpus_total {cpus_total:.2f}",
            "# HELP mini_htcondor_cluster_cpus_available Available unallocated CPUs across live workers.",
            "# TYPE mini_htcondor_cluster_cpus_available gauge",
            f"mini_htcondor_cluster_cpus_available {cpus_avail:.2f}",
            "# HELP mini_htcondor_cluster_cpu_utilization_ratio Fraction of live cluster CPUs currently allocated.",
            "# TYPE mini_htcondor_cluster_cpu_utilization_ratio gauge",
            f"mini_htcondor_cluster_cpu_utilization_ratio {cpu_util:.4f}",
            "# HELP mini_htcondor_cluster_ram_mb_total Total offered RAM (MB) across live workers.",
            "# TYPE mini_htcondor_cluster_ram_mb_total gauge",
            f"mini_htcondor_cluster_ram_mb_total {ram_total}",
            "# HELP mini_htcondor_cluster_ram_mb_available Available unallocated RAM (MB) across live workers.",
            "# TYPE mini_htcondor_cluster_ram_mb_available gauge",
            f"mini_htcondor_cluster_ram_mb_available {ram_avail}",
            "# HELP mini_htcondor_cluster_ram_utilization_ratio Fraction of live cluster RAM currently allocated.",
            "# TYPE mini_htcondor_cluster_ram_utilization_ratio gauge",
            f"mini_htcondor_cluster_ram_utilization_ratio {ram_util:.4f}",
        ])

        # 3. Cumulative Counters & Latency Histograms
        for metric in (
            self.submissions_total,
            self.matchmaking_cycles_total,
            self.matchmaking_duration_seconds,
            self.wal_appends_total,
            self.wal_compactions_total,
            self.wal_fsync_duration_seconds,
            self.evictions_total,
            self.flocked_jobs_total,
        ):
            lines.extend(metric.render())

        return "\n".join(lines) + "\n"


metrics = ClusterMetricsRegistry()


class Timer:
    """Context manager helper for recording operation latency into a HistogramMetric."""

    def __init__(self, histogram: HistogramMetric):
        self.histogram = histogram
        self.start = 0.0

    def __enter__(self) -> "Timer":
        self.start = time.perf_counter()
        return self

    def __exit__(self, *_: Any) -> None:
        self.histogram.observe(time.perf_counter() - self.start)