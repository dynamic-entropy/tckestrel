"""Encode job records as Prometheus text for the schedd textfile collector."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from tckestrel.config import Config
from tckestrel.controller import QUEUE_STATUS, CellAction, LoopState
from tckestrel.scheduler import JobRecord, campaign_token, worker_node


class MetricsError(RuntimeError):
    """Pidfile or daemon control failed."""

MIB = 1024 * 1024
KIB = 1024
_QUEUE_STATUS = tuple(sorted(QUEUE_STATUS))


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
        source=job.source or "unknown",
        dest=job.dest or "unknown",
        cluster=job.id,
    )


def encode_metrics(
    jobs: list[JobRecord],
    campaign_id: str,
    cells: tuple[tuple[str, str], ...] = (),
) -> str:
    """Prometheus text for one campaign scrape.

    Usage gauges are one series per Running job (``source``, ``dest``, and
    ``cluster``). ``tckestrel_job_running`` is 1 for each Running job.
    Worker counts are split by source as well as dest.
    Requested gauges stay one series per campaign. ``cells`` are the pairs
    this tick is reporting. Each is written at 0 for every queue status the
    jobs do not currently hold, so a stop does not leave the previous count.
    """
    lines: list[str] = [
        "# HELP tckestrel_jobs Jobs still in the queue, by asked dest and Condor status.",
        "# TYPE tckestrel_jobs gauge",
    ]
    counts: Counter[tuple[str, str, str]] = Counter()
    for job in jobs:
        if job.status not in QUEUE_STATUS:
            continue
        counts[(job.source or "unknown", job.dest or "unknown", job.status)] += 1
    for source, dest in cells:
        for status in _QUEUE_STATUS:
            counts.setdefault((source, dest, status), 0)
    for source, dest, status in sorted(counts):
        labels = _labels(
            campaign_id=campaign_id, source=source, dest=dest, status=status
        )
        lines.append(f"tckestrel_jobs{labels} {counts[(source, dest, status)]}")

    lines.append(
        "# HELP tckestrel_job_running 1 while this job's queue status is Running."
    )
    lines.append("# TYPE tckestrel_job_running gauge")
    for job in jobs:
        if job.status != "Running":
            continue
        source = job.source or "unknown"
        dest = job.dest or "unknown"
        labels = _labels(
            campaign_id=campaign_id,
            source=source,
            dest=dest,
            src_dst=job.run_id or f"{source}__{dest}",
            job_id=job.job_id,
        )
        lines.append(f"tckestrel_job_running{labels} 1")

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

    on_worker: Counter[tuple[str, str, str]] = Counter()
    for job in jobs:
        if job.status != "Running":
            continue
        machine = worker_node(job.remote_host)
        if machine is None:
            continue
        on_worker[(job.source or "unknown", job.dest or "unknown", machine)] += 1
    lines.append(
        "# HELP tckestrel_worker_nodes Distinct worker nodes with Running jobs, by source and asked dest."
    )
    lines.append("# TYPE tckestrel_worker_nodes gauge")
    nodes: Counter[tuple[str, str]] = Counter()
    for source, dest, _machine in on_worker:
        nodes[(source, dest)] += 1
    for source, dest in sorted(nodes):
        labels = _labels(campaign_id=campaign_id, source=source, dest=dest)
        lines.append(f"tckestrel_worker_nodes{labels} {nodes[(source, dest)]}")
    lines.append(
        "# HELP tckestrel_jobs_on_worker Running jobs on one worker node. "
        "machine is RemoteHost after @."
    )
    lines.append("# TYPE tckestrel_jobs_on_worker gauge")
    for source, dest, machine in sorted(on_worker):
        labels = _labels(
            campaign_id=campaign_id, source=source, dest=dest, machine=machine
        )
        lines.append(
            f"tckestrel_jobs_on_worker{labels} {on_worker[(source, dest, machine)]}"
        )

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


def loop_metrics_filename(campaign_id: str) -> str:
    safe = campaign_token(campaign_id) or "campaign"
    return f"tckestrel_loop_{safe}.prom"


def loop_metrics_path(config: Config) -> Path:
    """Decision series for this campaign, in ``submit.prom_path``."""
    return (
        Path(config.submit.prom_path).expanduser()
        / loop_metrics_filename(config.campaign_id)
    )


def _loop_labels(**fields: str) -> str:
    parts = [f'{key}="{_escape_label(value)}"' for key, value in fields.items()]
    return "{" + ",".join(parts) + "}"


def encode_loop_metrics(
    actions: list[CellAction],
    campaign_id: str,
    *,
    submits_last_minute: int,
    config_rejected: bool = False,
) -> str:
    """Prometheus text for one control tick. One series per matrix cell."""
    lines: list[str] = []

    def cell_labels(action: CellAction) -> str:
        return _loop_labels(
            campaign_id=campaign_id,
            source=action.source,
            dest=action.dest,
            run_id=action.run_id,
        )

    def emit(name: str, help_text: str, samples: list[str]) -> None:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} gauge")
        lines.extend(samples)

    gauges = (
        ("tckestrel_loop_n_target", "Planned N for the cell.", "n_target"),
        ("tckestrel_loop_inflight", "Idle + Running + Transferring + Suspended.", "n_inflight"),
        ("tckestrel_loop_idle", "Idle jobs. Zero rate, still in-flight.", "n_idle"),
        ("tckestrel_loop_running", "Running jobs.", "n_running"),
        ("tckestrel_loop_held", "Held jobs.", "n_held"),
        ("tckestrel_loop_target_gbps", "Requested cell rate.", "target_gbps"),
        ("tckestrel_loop_achieved_gbps", "Fresh achieved rate.", "achieved_gbps"),
        ("tckestrel_loop_credited_gbps", "Achieved plus in-flight jobs not yet reporting.", "credited_gbps"),
        ("tckestrel_loop_submit", "Jobs this tick decided to submit.", "submit_n"),
    )
    for name, help_text, attr in gauges:
        samples = []
        for action in actions:
            value = getattr(action, attr)
            rendered = value if isinstance(value, int) else f"{float(value):.6g}"
            samples.append(f"{name}{cell_labels(action)} {rendered}")
        emit(name, help_text, samples)
    emit(
        "tckestrel_loop_remove",
        "Jobs this tick decided to remove.",
        [f"tckestrel_loop_remove{cell_labels(action)} {len(action.remove)}" for action in actions],
    )
    emit(
        "tckestrel_loop_stopped",
        "1 when the cell is stopped.",
        [
            f"tckestrel_loop_stopped{cell_labels(action)} {1 if action.stop_reason else 0}"
            for action in actions
        ],
    )
    emit(
        "tckestrel_loop_reason",
        "1 for the reason chosen on this tick.",
        [
            "tckestrel_loop_reason"
            + _loop_labels(
                campaign_id=campaign_id,
                source=action.source,
                dest=action.dest,
                run_id=action.run_id,
                reason=action.reason or "hold",
            )
            + " 1"
            for action in actions
        ],
    )
    emit(
        "tckestrel_loop_submits_per_minute",
        "Submits in the last 60s.",
        [
            f"tckestrel_loop_submits_per_minute{_loop_labels(campaign_id=campaign_id)} {submits_last_minute}"
        ],
    )
    emit(
        "tckestrel_loop_config_rejected",
        "1 while controller.yaml or matrix.csv in the home is rejected.",
        [
            f"tckestrel_loop_config_rejected{_loop_labels(campaign_id=campaign_id)} {int(config_rejected)}"
        ],
    )
    return "\n".join(lines) + "\n"


def write_tick_metrics(
    config: Config,
    live_jobs: list[JobRecord],
    actions: list[CellAction],
    state: LoopState,
    now: float,
) -> tuple[Path, Path]:
    """Write inventory and decision text into ``submit.prom_path``.

    ``live_jobs`` is the queue from this tick. Schedd history is not included.
    """
    directory = Path(config.submit.prom_path).expanduser()
    inventory = directory / "tckestrel.prom"
    decision = loop_metrics_path(config)
    recent = sum(1 for stamp in state.submit_times if now - stamp < 60.0)
    cells = tuple((action.source, action.dest) for action in actions)
    write_metrics_file(inventory, encode_metrics(live_jobs, config.campaign_id, cells))
    write_metrics_file(
        decision,
        encode_loop_metrics(
            actions,
            config.campaign_id,
            submits_last_minute=recent,
            config_rejected=state.config_rejected,
        ),
    )
    return inventory, decision


def write_health_metrics(
    config: Config, *, failures: int, succeeded_at: float | None
) -> Path:
    """Whether passes finish. The other files stay as the last good pass left them."""
    labels = _loop_labels(campaign_id=config.campaign_id)
    lines = [
        "# HELP tckestrel_loop_failed_passes Passes that failed in a row. 0 after a good pass.",
        "# TYPE tckestrel_loop_failed_passes gauge",
        f"tckestrel_loop_failed_passes{labels} {failures}",
    ]
    if succeeded_at is not None:
        lines += [
            "# HELP tckestrel_loop_last_success_timestamp_seconds When a pass last finished.",
            "# TYPE tckestrel_loop_last_success_timestamp_seconds gauge",
            f"tckestrel_loop_last_success_timestamp_seconds{labels} {succeeded_at:.0f}",
        ]
    safe = campaign_token(config.campaign_id) or "campaign"
    path = loop_metrics_path(config).with_name(f"tckestrel_health_{safe}.prom")
    write_metrics_file(path, "\n".join(lines) + "\n")
    return path
