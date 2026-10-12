"""Encode job records as Prometheus text for Alloy."""

from __future__ import annotations

import atexit
import os
import signal
import sys
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path

from tckestrel.scheduler import JobRecord, worker_node


class MetricsError(RuntimeError):
    """Pidfile or daemon control failed."""

MIB = 1024 * 1024
KIB = 1024
METRICS_FILENAME = "tckestrel.prom"
DEFAULT_INTERVAL_S = 60.0
TERMINAL_STATUSES = frozenset({"Completed", "Removed"})


def default_metrics_path(chirp_prom_path: str) -> Path:
    """Alloy textfile dir: YAML ``submit.chirp_prom_path``, else ``~/alloy/textfile_collector``."""
    if chirp_prom_path:
        return Path(chirp_prom_path).expanduser() / METRICS_FILENAME
    return Path.home() / "alloy" / "textfile_collector" / METRICS_FILENAME


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(**fields: str) -> str:
    parts = [f'{key}="{_escape_label(value)}"' for key, value in fields.items()]
    return "{" + ",".join(parts) + "}"


def _first(jobs: list[JobRecord], attr: str) -> float | None:
    for job in jobs:
        value = getattr(job, attr)
        if value is not None:
            return float(value)
    return None


def _running_values(jobs: list[JobRecord], attr: str) -> list[tuple[JobRecord, float]]:
    return [
        (job, float(getattr(job, attr)))
        for job in jobs
        if job.status == "Running" and getattr(job, attr) is not None
    ]


def _usage_labels(campaign_id: str, job: JobRecord) -> str:
    return _labels(
        campaign_id=campaign_id,
        dest=job.dest or "unknown",
        cluster=job.id,
    )


def _dest_mismatch(job: JobRecord) -> bool:
    if job.status != "Running" or not job.glidein_site or not job.dest:
        return False
    return job.glidein_site != job.dest


def encode_metrics(jobs: list[JobRecord], campaign_id: str) -> str:
    """Prometheus text for one campaign scrape.

    Usage gauges are one series per Running job (``dest`` + ``cluster``).
    Requested gauges stay one series per campaign.
    """
    lines: list[str] = [
        "# HELP tckestrel_jobs Campaign jobs by asked dest and Condor JobStatus.",
        "# TYPE tckestrel_jobs gauge",
    ]
    counts: Counter[tuple[str, str, str]] = Counter()
    for job in jobs:
        counts[(job.source or "unknown", job.dest or "unknown", job.status)] += 1
    for source, dest, status in sorted(counts):
        labels = _labels(
            campaign_id=campaign_id, source=source, dest=dest, status=status
        )
        lines.append(f"tckestrel_jobs{labels} {counts[(source, dest, status)]}")

    lines.append(
        "# HELP tckestrel_job_dest_mismatch Running jobs whose "
        "MachineAttrGLIDEIN_CMSSite0 differs from DESIRED_Sites."
    )
    lines.append("# TYPE tckestrel_job_dest_mismatch gauge")
    mismatches: Counter[tuple[str, str]] = Counter()
    for job in jobs:
        if _dest_mismatch(job) and job.glidein_site is not None:
            mismatches[(job.dest, job.glidein_site)] += 1
    for dest, glidein_site in sorted(mismatches):
        labels = _labels(
            campaign_id=campaign_id, dest=dest, glidein_site=glidein_site
        )
        lines.append(
            f"tckestrel_job_dest_mismatch{labels} {mismatches[(dest, glidein_site)]}"
        )

    lines.append(
        "# HELP tckestrel_job_holds Held jobs by Condor HoldReason."
    )
    lines.append("# TYPE tckestrel_job_holds gauge")
    holds: Counter[str] = Counter()
    for job in jobs:
        if job.status != "Held":
            continue
        holds[job.hold_reason or "unknown"] += 1
    for reason in sorted(holds):
        labels = _labels(campaign_id=campaign_id, reason=reason)
        lines.append(f"tckestrel_job_holds{labels} {holds[reason]}")

    on_worker: Counter[tuple[str, str]] = Counter()
    for job in jobs:
        if job.status != "Running":
            continue
        machine = worker_node(job.remote_host)
        if machine is None:
            continue
        on_worker[(job.dest or "unknown", machine)] += 1
    lines.append(
        "# HELP tckestrel_worker_nodes Distinct worker nodes with Running jobs, by asked dest."
    )
    lines.append("# TYPE tckestrel_worker_nodes gauge")
    nodes: Counter[str] = Counter()
    for dest, _machine in on_worker:
        nodes[dest] += 1
    for dest in sorted(nodes):
        labels = _labels(campaign_id=campaign_id, dest=dest)
        lines.append(f"tckestrel_worker_nodes{labels} {nodes[dest]}")
    lines.append(
        "# HELP tckestrel_jobs_on_worker Running jobs on one worker node. "
        "machine is RemoteHost after @."
    )
    lines.append("# TYPE tckestrel_jobs_on_worker gauge")
    for dest, machine in sorted(on_worker):
        labels = _labels(campaign_id=campaign_id, dest=dest, machine=machine)
        lines.append(f"tckestrel_jobs_on_worker{labels} {on_worker[(dest, machine)]}")

    mem_req = _first(jobs, "request_memory_mb")
    lines.append(
        "# HELP tckestrel_memory_usage_bytes MemoryUsage of each Running job."
    )
    lines.append("# TYPE tckestrel_memory_usage_bytes gauge")
    for job, mem_used in _running_values(jobs, "memory_usage_mb"):
        lines.append(
            f"tckestrel_memory_usage_bytes{_usage_labels(campaign_id, job)} "
            f"{mem_used * MIB:.0f}"
        )
    lines.append(
        "# HELP tckestrel_memory_requested_bytes RequestMemory from the job ad."
    )
    lines.append("# TYPE tckestrel_memory_requested_bytes gauge")
    if mem_req is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_memory_requested_bytes{labels} {mem_req * MIB:.0f}")

    disk_req = _first(jobs, "request_disk_kb")
    lines.append(
        "# HELP tckestrel_disk_usage_bytes DiskUsage of each Running job."
    )
    lines.append("# TYPE tckestrel_disk_usage_bytes gauge")
    for job, disk_used in _running_values(jobs, "disk_usage_kb"):
        lines.append(
            f"tckestrel_disk_usage_bytes{_usage_labels(campaign_id, job)} "
            f"{disk_used * KIB:.0f}"
        )
    lines.append(
        "# HELP tckestrel_disk_requested_bytes RequestDisk from the job ad."
    )
    lines.append("# TYPE tckestrel_disk_requested_bytes gauge")
    if disk_req is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_disk_requested_bytes{labels} {disk_req * KIB:.0f}")

    cpu_req = _first(jobs, "request_cpus")
    lines.append("# HELP tckestrel_cpus_usage CpusUsage of each Running job.")
    lines.append("# TYPE tckestrel_cpus_usage gauge")
    for job, cpu_used in _running_values(jobs, "cpus_usage"):
        lines.append(
            f"tckestrel_cpus_usage{_usage_labels(campaign_id, job)} {cpu_used}"
        )
    lines.append("# HELP tckestrel_cpus_requested RequestCpus from the job ad.")
    lines.append("# TYPE tckestrel_cpus_requested gauge")
    if cpu_req is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_cpus_requested{labels} {cpu_req}")

    return "\n".join(lines) + "\n"


def write_metrics_file(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(body, encoding="utf-8")
    tmp.replace(path)


def campaign_active(jobs: list[JobRecord]) -> bool:
    """True while any job is still Idle / Running / Held / Transferring."""
    return any(job.status not in TERMINAL_STATUSES for job in jobs)


def run_metrics_watch(
    query: Callable[[], list[JobRecord]],
    dest: Path,
    campaign_id: str,
    *,
    interval_s: float = DEFAULT_INTERVAL_S,
    once: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    on_write: Callable[[int], None] | None = None,
) -> str:
    """Write ``tckestrel.prom`` until the campaign queue is finished.

    One scrape per ``interval_s``. Returns ``once`` after a single write, or
    ``done`` when every job is Completed/Removed or has left the schedd.
    An empty first scrape waits (submit may still be in flight).
    """
    seen_active = False
    while True:
        jobs = query()
        write_metrics_file(dest, encode_metrics(jobs, campaign_id))
        if on_write is not None:
            on_write(len(jobs))
        if once:
            return "once"
        if campaign_active(jobs):
            seen_active = True
        elif seen_active or jobs:
            return "done"
        sleep(interval_s)


def metrics_log_path(dest: Path) -> Path:
    return dest.with_name(dest.name + ".log")


def metrics_pid_path(dest: Path) -> Path:
    return dest.with_name(dest.name + ".pid")


def read_metrics_pid(pid_path: Path) -> int | None:
    try:
        text = pid_path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not text.isdigit():
        return None
    return int(text)


def pid_is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def inspect_metrics_pid(pid_path: Path) -> tuple[str, int | None]:
    """``running`` / ``stopped`` / ``stale`` and the pid if one was recorded."""
    pid = read_metrics_pid(pid_path)
    if pid is None:
        if pid_path.exists():
            return "stale", None
        return "stopped", None
    if pid_is_running(pid):
        return "running", pid
    return "stale", pid


def write_metrics_pid(pid_path: Path, pid: int) -> None:
    pid_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = pid_path.with_name(pid_path.name + ".tmp")
    tmp.write_text(f"{pid}\n", encoding="utf-8")
    tmp.replace(pid_path)


def clear_metrics_pid(pid_path: Path, pid: int | None = None) -> None:
    recorded = read_metrics_pid(pid_path)
    if pid is not None and recorded is not None and recorded != pid:
        return
    try:
        pid_path.unlink()
    except FileNotFoundError:
        return


def stop_metrics_daemon(
    pid_path: Path,
    *,
    timeout_s: float = 5.0,
    kill: Callable[[int, int], None] = os.kill,
    sleep: Callable[[float], None] = time.sleep,
    alive: Callable[[int], bool] | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> int | None:
    """SIGTERM the daemon in ``pid_path``. Returns that pid, or None if already stopped."""
    is_alive = alive if alive is not None else pid_is_running
    pid = read_metrics_pid(pid_path)
    if pid is None or not is_alive(pid):
        pid_path.unlink(missing_ok=True)
        return None
    try:
        kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pid_path.unlink(missing_ok=True)
        return None
    except PermissionError as exc:
        raise MetricsError(f"cannot signal pid {pid}: {exc}") from exc
    deadline = clock() + timeout_s
    while is_alive(pid) and clock() < deadline:
        sleep(0.1)
    if is_alive(pid):
        try:
            kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    pid_path.unlink(missing_ok=True)
    return pid


def _exit_for_atexit(_signum: int, _frame: object | None) -> None:
    sys.exit(0)


def attach_daemon_stdio(log_path: Path) -> None:
    """Point stdin at /dev/null and stdout/stderr at ``log_path`` (append).

    ``os.dup2`` alone is not enough: CPython's ``sys.stdout`` can keep writing
    to the inherited tty. Reopen the Python file objects too.
    """
    sys.stdout.flush()
    sys.stderr.flush()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stdin_f = open(os.devnull, "r")
    log_f = open(log_path, "a", buffering=1, encoding="utf-8")
    os.dup2(stdin_f.fileno(), 0)
    os.dup2(log_f.fileno(), 1)
    os.dup2(log_f.fileno(), 2)
    sys.stdin = stdin_f
    sys.stdout = log_f
    sys.stderr = log_f


def detach_metrics_process(
    log_path: Path, pid_path: Path | None = None
) -> int | None:
    """Fork into a session leader. Parent gets the child pid; child gets None."""
    pid = os.fork()
    if pid > 0:
        return pid
    os.setsid()
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    attach_daemon_stdio(log_path)
    if pid_path is not None:
        atexit.register(clear_metrics_pid, pid_path, os.getpid())
        signal.signal(signal.SIGTERM, _exit_for_atexit)
    return None
