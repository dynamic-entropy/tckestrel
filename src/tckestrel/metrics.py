"""Encode live Condor ClassAds as Prometheus text for Alloy."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from tckestrel.condor import CondorJob

MIB = 1024 * 1024
KIB = 1024
METRICS_FILENAME = "tckestrel.prom"


def default_metrics_path(chirp_prom_path: str) -> Path | None:
    """Alloy textfile dir is YAML ``submit.chirp_prom_path`` (not a chirp put)."""
    if not chirp_prom_path:
        return None
    return Path(chirp_prom_path).expanduser() / METRICS_FILENAME


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(**fields: str) -> str:
    parts = [f'{key}="{_escape_label(value)}"' for key, value in fields.items()]
    return "{" + ",".join(parts) + "}"


def _first(jobs: list[CondorJob], attr: str) -> float | None:
    for job in jobs:
        value = getattr(job, attr)
        if value is not None:
            return float(value)
    return None


def _max_running(jobs: list[CondorJob], attr: str) -> float | None:
    values = [
        float(getattr(job, attr))
        for job in jobs
        if job.status == "Running" and getattr(job, attr) is not None
    ]
    return max(values) if values else None


def _dest_mismatch(job: CondorJob) -> bool:
    if job.status != "Running" or not job.glidein_site or not job.dest:
        return False
    return job.glidein_site != job.dest


def encode_metrics(jobs: list[CondorJob], campaign_id: str) -> str:
    """Prometheus text for one campaign scrape. Usage gauges are max among Running."""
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

    mem_used = _max_running(jobs, "memory_usage_mb")
    mem_req = _first(jobs, "request_memory_mb")
    lines.append(
        "# HELP tckestrel_memory_usage_bytes Max MemoryUsage among Running jobs."
    )
    lines.append("# TYPE tckestrel_memory_usage_bytes gauge")
    if mem_used is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_memory_usage_bytes{labels} {mem_used * MIB:.0f}")
    lines.append(
        "# HELP tckestrel_memory_requested_bytes RequestMemory from the job ad."
    )
    lines.append("# TYPE tckestrel_memory_requested_bytes gauge")
    if mem_req is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_memory_requested_bytes{labels} {mem_req * MIB:.0f}")

    disk_used = _max_running(jobs, "disk_usage_kb")
    disk_req = _first(jobs, "request_disk_kb")
    lines.append(
        "# HELP tckestrel_disk_usage_bytes Max DiskUsage among Running jobs."
    )
    lines.append("# TYPE tckestrel_disk_usage_bytes gauge")
    if disk_used is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_disk_usage_bytes{labels} {disk_used * KIB:.0f}")
    lines.append(
        "# HELP tckestrel_disk_requested_bytes RequestDisk from the job ad."
    )
    lines.append("# TYPE tckestrel_disk_requested_bytes gauge")
    if disk_req is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_disk_requested_bytes{labels} {disk_req * KIB:.0f}")

    cpu_used = _max_running(jobs, "cpus_usage")
    cpu_req = _first(jobs, "request_cpus")
    lines.append("# HELP tckestrel_cpus_usage Max CpusUsage among Running jobs.")
    lines.append("# TYPE tckestrel_cpus_usage gauge")
    if cpu_used is not None:
        labels = _labels(campaign_id=campaign_id)
        lines.append(f"tckestrel_cpus_usage{labels} {cpu_used}")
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
