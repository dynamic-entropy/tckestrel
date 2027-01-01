"""Scheduler-neutral job submit, query, and remove.

HTCondor is the only adapter.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from tckestrel.config import (
    DEFAULT_CMSSW,
    DEFAULT_CONDOR_ARCH,
    DEFAULT_KEEP_CLAIM_IDLE_S,
    Config,
)

class SchedulerError(RuntimeError):
    """Job submit, query, or remove failed."""


class SchedulerTimeout(SchedulerError):
    """The scheduler did not answer. The next command would wait as long."""


def campaign_token(campaign_id: str) -> str:
    """Filename token. Distinct campaign ids stay distinct.

    ``_`` is written ``_u`` and ``/`` is written ``_s``. The result contains
    no ``__``, so it still fits ``{run_id}__{token}__{index}``.
    """
    out: list[str] = []
    for char in campaign_id:
        if char == "_":
            out.append("_u")
        elif char == "/":
            out.append("_s")
        else:
            out.append(char)
    return "".join(out)


def scoped_job_id(run_id: str, campaign_id: str, index: int) -> str:
    """``{run_id}__{campaign}__{index}``.

    ``run_id`` is the link, ``{source}__{dest}``. The campaign token is what
    keeps two campaigns on that link from sharing one ``.prom`` file.
    """
    return f"{run_id}__{campaign_token(campaign_id)}__{index}"


# xrdhover ends with this code after ten minutes in which it read nothing.
EXIT_NO_READS = 3
# Exit codes of a job whose setup failed: the wrapper, the libraries, the
# proxy, or the workload. A job that ends this fast has done no work either.
SETUP_EXITS = (2, 127)
SETUP_WALL_S = 90
# A job that failed in one of these ways stays in the queue as Completed for
# this long, so that a pass sees it. The waits after a failure are as long.
FAILED_WAIT_S = 900
# HoldReasonCode of ``condor_hold``. Such a job is left for the person who held it.
HELD_BY_USER = 1


@dataclass(frozen=True)
class JobSpec:
    """One workload to submit.

    Condor matchmaking fields (``arch``, ``opsys``, ``required_os``,
    ``keep_claim_idle_s``, ``accounting_group``, ``accounting_group_user``,
    ``event_log``) stay here.
    Only the HTCondor adapter reads them.
    """

    executable: Path
    job_dir: Path
    dest: str
    campaign_id: str
    source: str
    run_id: str
    job_id: str
    rate_gbps: float  # 0 is uncapped
    proxy: Path | None = None  # xrdhover storage; make_spec always sets X509_USER_PROXY
    required_os: str = "rhel9"
    request_cpus: int = 1
    request_memory_mb: int = 1024
    request_disk_mb: int = 2048
    event_log: Path | None = None
    payload: Path | None = None
    cmssw: str = DEFAULT_CMSSW
    keep_claim_idle_s: int = DEFAULT_KEEP_CLAIM_IDLE_S
    accounting_group: str | None = None
    accounting_group_user: str | None = None
    arch: str = DEFAULT_CONDOR_ARCH
    opsys: str = "LINUX"
    xrd_loglevel: str | None = None
    max_wall_time_mins: int | None = None
    proc_index: int = 0


@dataclass(frozen=True)
class SubmitResult:
    """Backend job key for one proc that just landed.

    A batch returns ``cluster.0`` through ``cluster.(N-1)`` in row order.
    """

    id: str

    @property
    def cluster_proc(self) -> str:
        """Same string as ``id``. Kept so submit output stays ``cluster.proc``."""
        return self.id


@dataclass(frozen=True)
class JobRecord:
    """One job as the control loop and metrics see it.

    ``id`` is the backend key (``cluster.proc`` for HTCondor). Rate, byte,
    and session fields are optional. The loop fills them from the job's
    ``.prom`` file. Hold, exit, and actual-site fields come from the
    schedd (``MachineAttrGLIDEIN_CMSSite0``, ``RemoteHost``).
    """

    id: str
    status: str
    dest: str
    source: str
    campaign_id: str
    run_id: str
    job_id: str
    chirp_achieved_rate: float | None = None
    chirp_target_rate: float | None = None
    chirp_bytes_total: int | None = None
    chirp_sessions_ok: int | None = None
    chirp_sessions_fail: int | None = None
    chirp_errors_total: int | None = None
    chirp_inflight: int | None = None
    glidein_site: str | None = None
    memory_usage_mb: float | None = None
    resident_set_kb: int | None = None
    request_memory_mb: float | None = None
    cpus_usage: float | None = None
    request_cpus: float | None = None
    disk_usage_kb: float | None = None
    request_disk_kb: float | None = None
    hold_reason_code: int | None = None
    hold_reason: str | None = None
    remote_user_cpu: float | None = None
    remote_sys_cpu: float | None = None
    remote_wall_s: float | None = None
    exit_code: int | None = None
    completion_date: int | None = None
    # When the job got the status it has now.
    status_date: int | None = None
    # The rate this job was submitted with.
    rate_gbps: float | None = None
    job_start_date: int | None = None
    remote_host: str | None = None
    iwd: str | None = None


def worker_node(remote_host: str | None) -> str | None:
    """Hostname from Condor ``RemoteHost`` (``slotN@host``).

    Two slots on one machine share a hostname. Idle jobs have no ``RemoteHost``.
    """
    if not remote_host:
        return None
    host = remote_host.rsplit("@", 1)[-1].strip()
    if not host:
        return None
    return host


class JobBackend(Protocol):
    def submit_many(self, specs: list[JobSpec]) -> list[SubmitResult]: ...

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[JobRecord]: ...

    def history(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
        limit: int = 200,
    ) -> list[JobRecord]: ...

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int: ...

    def remove_jobs(self, ids: list[str]) -> int: ...


def open_backend(
    config: Config | None = None,
    pool: str | None = None,
    schedd: str | None = None,
) -> JobBackend:
    """Open ``submit.backend``. ``pool`` and ``schedd`` are HTCondor overrides."""
    name = config.submit.backend if config is not None else "condor"
    if name != "condor":
        raise SchedulerError(
            f"submit.backend {name} is not supported; supported value is condor"
        )
    # Imported here so the Condor adapter can import this module without a cycle.
    from tckestrel.backends.condor import LiveCondor

    chosen_pool = pool or (config.submit.condor_pool if config else None)
    chosen_schedd = schedd or (config.submit.condor_schedd if config else None)
    spool = config.submit.spool if config is not None else False
    return LiveCondor(pool=chosen_pool, schedd=chosen_schedd, spool=spool)
