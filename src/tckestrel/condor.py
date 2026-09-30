"""HTCondor submit description, query, and remove."""

from __future__ import annotations

import math
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from tckestrel.config import DEFAULT_CMSSW, DEFAULT_CONDOR_ARCH, DEFAULT_KEEP_CLAIM_IDLE_S

_CLUSTER_RE = re.compile(r"submitted to cluster (\d+)", re.I)


def wall_time_mins(duration_s: int) -> int:
    """CMS glidein ``MaxWallTimeMins``. ``7200`` s → ``120``."""
    if duration_s < 1:
        raise CondorError("job duration must be >= 1s")
    return max(1, math.ceil(duration_s / 60))

LOG_DIR = "logs"
WRAPPER_NAME = "run_xrdhover.sh"
PAYLOAD_NAME = "xrdhover"

JOB_STATUS = {
    1: "Idle",
    2: "Running",
    3: "Removed",
    4: "Completed",
    5: "Held",
    6: "Transferring",
}


class CondorError(RuntimeError):
    """Schedd submit, query, or remove failed."""


@dataclass(frozen=True)
class SubmitSpec:
    executable: Path
    job_dir: Path
    dest: str
    campaign_id: str
    source: str
    run_id: str
    job_id: str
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
    arch: str = DEFAULT_CONDOR_ARCH
    opsys: str = "LINUX"
    xrd_loglevel: str | None = None
    queue_count: int = 1
    max_wall_time_mins: int | None = None


@dataclass(frozen=True)
class SubmitResult:
    cluster: int
    proc: int = 0

    @property
    def cluster_proc(self) -> str:
        return f"{self.cluster}.{self.proc}"


@dataclass(frozen=True)
class CondorJob:
    cluster: int
    proc: int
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
    chirp_wall_s: float | None = None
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
    job_start_date: int | None = None


class CondorBackend(Protocol):
    def submit(self, spec: SubmitSpec) -> SubmitResult: ...

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[CondorJob]: ...

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int: ...


def ad_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def campaign_constraint(
    campaign_id: str,
    source: str | None = None,
    dest: str | None = None,
) -> str:
    parts = [f"TckestrelCampaign == {ad_string(campaign_id)}"]
    if source:
        parts.append(f"TckestrelSource == {ad_string(source)}")
    if dest:
        parts.append(f"TckestrelDest == {ad_string(dest)}")
    return " && ".join(parts)


def submit_items(spec: SubmitSpec) -> dict[str, str]:
    items = {
        "universe": "vanilla",
        "executable": str(spec.executable),
        "transfer_executable": "true",
        "arguments": f"-C {spec.cmssw} -- run job.json",
        "transfer_input_files": (
            f"job.json, files.txt, {spec.payload}"
            if spec.payload is not None
            else "job.json, files.txt"
        ),
        "should_transfer_files": "YES",
        "should_transfer_output": "YES",
        "when_to_transfer_output": "ON_EXIT_OR_EVICT",
        "initialdir": str(spec.job_dir),
        "output": f"{LOG_DIR}/$(Cluster).$(Process).out",
        "error": f"{LOG_DIR}/$(Cluster).$(Process).err",
        "log": str(spec.event_log)
        if spec.event_log is not None
        else f"{LOG_DIR}/$(Cluster).$(Process).log",
        "job_machine_attrs": "GLIDEIN_CMSSite",
        "request_cpus": str(spec.request_cpus),
        "request_memory": f"{spec.request_memory_mb}MB",
        "request_disk": f"{spec.request_disk_mb}MB",
        "keep_claim_idle": str(spec.keep_claim_idle_s),
        "requirements": (
            f"(TARGET.Arch == {ad_string(spec.arch)})"
            f" && (TARGET.OpSys == {ad_string(spec.opsys)})"
        ),
        "+REQUIRED_OS": ad_string(spec.required_os),
        "+DesiredOS": "REQUIRED_OS",
        "+TckestrelCampaign": ad_string(spec.campaign_id),
        "+TckestrelSource": ad_string(spec.source),
        "+TckestrelDest": ad_string(spec.dest),
        "+TckestrelRunId": ad_string(spec.run_id),
        "+TckestrelJobId": (
            ad_string(spec.job_id)[:-1] + '__$(Process)"'
            if spec.queue_count > 1
            else ad_string(spec.job_id)
        ),
        "+DESIRED_Sites": ad_string(spec.dest),
        "want_io_proxy": "true",
    }
    if spec.max_wall_time_mins is not None:
        if spec.max_wall_time_mins < 1:
            raise CondorError("MaxWallTimeMins must be >= 1")
        items["+MaxWallTimeMins"] = str(spec.max_wall_time_mins)
    if spec.queue_count > 1:
        items["transfer_input_files"] = (
            f"job.json, files.txt, stamp_proc.py, {spec.payload}"
            if spec.payload is not None
            else "job.json, files.txt, stamp_proc.py"
        )
        # Last proc to finish must not overwrite another's results/ in initialdir.
        items["transfer_output_remaps"] = '"results=results_$(Process)"'
    if spec.accounting_group:
        items["accounting_group"] = spec.accounting_group
        items["+AccountingGroup"] = ad_string(spec.accounting_group)
    if spec.proxy is not None:
        items["use_x509userproxy"] = "true"
        items["x509userproxy"] = str(spec.proxy)
    env: list[str] = []
    if spec.queue_count > 1:
        env.append("TCKESTREL_INDEX=$(Process)")
    if spec.xrd_loglevel:
        env.append(f"XRD_LOGLEVEL={spec.xrd_loglevel}")
    if env:
        items["environment"] = '"' + " ".join(env) + '"'
    return items


def submit_text(spec: SubmitSpec) -> str:
    if spec.queue_count < 1:
        raise CondorError("queue count must be >= 1")
    lines = [f"{key:24s}= {value}" for key, value in submit_items(spec).items()]
    if spec.queue_count == 1:
        lines.append("queue")
    else:
        lines.append(f"queue {spec.queue_count}")
    return "\n".join(lines) + "\n"


def proxy_path() -> Path | None:
    """xrdhover storage proxy. Independent of Condor client auth (IDTOKENS)."""
    raw = os.environ.get("X509_USER_PROXY")
    if not raw:
        return None
    path = Path(raw)
    return path if path.is_file() else None


def _import_htcondor():
    try:
        import htcondor2 as htcondor  # type: ignore[import-not-found]
    except ImportError:
        try:
            import htcondor  # type: ignore[import-not-found]
        except ImportError as exc:
            raise CondorError(
                "htcondor2 (or htcondor) is not importable; use the submit-host install"
            ) from exc
    return htcondor


def condor_argv(
    tool: str,
    *args: str,
    pool: str | None = None,
    schedd: str | None = None,
) -> list[str]:
    cmd = [tool]
    if pool:
        cmd.extend(["-pool", pool])
    if schedd:
        if tool == "condor_submit":
            cmd.extend(["-remote", schedd])
        else:
            cmd.extend(["-name", schedd])
    cmd.extend(args)
    return cmd


def _run_condor(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(cmd, check=False, capture_output=True, text=True)
    except OSError as exc:
        raise CondorError(f"{cmd[0]} failed: {exc}") from exc


CHIRP_ATTRS = [
    "ChirpXrdhoverAchievedRate",
    "ChirpXrdhoverTargetRate",
    "ChirpXrdhoverBytesTotal",
    "ChirpXrdhoverSessionsOk",
    "ChirpXrdhoverSessionsFail",
    "ChirpXrdhoverErrorsTotal",
    "ChirpXrdhoverInflight",
    "ChirpXrdhoverWallS",
]

Q_IDENTITY_ATTRS = [
    "ClusterId",
    "ProcId",
    "JobStatus",
    "DESIRED_Sites",
    "TckestrelSource",
    "TckestrelCampaign",
    "TckestrelDest",
    "TckestrelRunId",
    "TckestrelJobId",
]

# After chirp so existing identity+chirp ``condor_q -af`` lines still parse.
# HoldReason last: it can contain spaces; ``-af:t`` keeps it one field.
Q_RESOURCE_ATTRS = [
    "MachineAttrGLIDEIN_CMSSite0",
    "MemoryUsage",
    "ResidentSetSize",
    "RequestMemory",
    "CpusUsage",
    "RequestCpus",
    "DiskUsage",
    "RequestDisk",
    "HoldReasonCode",
    "RemoteUserCpu",
    "RemoteSysCpu",
    "RemoteWallClockTime",
    "ExitCode",
    "JobStartDate",
    "HoldReason",
]
Q_AF_ATTRS = [*Q_IDENTITY_ATTRS, *CHIRP_ATTRS, *Q_RESOURCE_ATTRS]


def _cli_undefined(value: str) -> bool:
    return value in ("", "-", "undefined", "undefined.")


def _opt_float(ad: object, key: str) -> float | None:
    v = ad.get(key)
    if v is None or (isinstance(v, str) and _cli_undefined(v)):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _opt_int(ad: object, key: str) -> int | None:
    v = ad.get(key)
    if v is None or (isinstance(v, str) and _cli_undefined(v)):
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _opt_str(ad: object, key: str) -> str | None:
    v = ad.get(key)
    if v is None:
        return None
    text = str(v).strip()
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        text = text[1:-1]
    if _cli_undefined(text):
        return None
    return text


def job_from_q_fields(fields: list[str]) -> CondorJob | None:
    """Parse one ``condor_q -af:t`` line (identity, chirp, then resource attrs)."""
    need = len(Q_AF_ATTRS)
    if len(fields) < len(Q_IDENTITY_ATTRS):
        return None
    padded = fields + ["undefined"] * (need - len(fields))
    ad = dict(zip(Q_AF_ATTRS, padded, strict=False))
    return _job_from_ad(ad)


def _job_from_ad(ad: object) -> CondorJob:
    status = int(ad.get("JobStatus", 0))
    return CondorJob(
        cluster=int(ad.get("ClusterId", 0)),
        proc=int(ad.get("ProcId", 0)),
        status=JOB_STATUS.get(status, str(status)),
        dest=str(ad.get("DESIRED_Sites") or ad.get("TckestrelDest") or ""),
        source=str(ad.get("TckestrelSource") or ""),
        campaign_id=str(ad.get("TckestrelCampaign") or ""),
        run_id=str(ad.get("TckestrelRunId") or ""),
        job_id=str(ad.get("TckestrelJobId") or ""),
        chirp_achieved_rate=_opt_float(ad, "ChirpXrdhoverAchievedRate"),
        chirp_target_rate=_opt_float(ad, "ChirpXrdhoverTargetRate"),
        chirp_bytes_total=_opt_int(ad, "ChirpXrdhoverBytesTotal"),
        chirp_sessions_ok=_opt_int(ad, "ChirpXrdhoverSessionsOk"),
        chirp_sessions_fail=_opt_int(ad, "ChirpXrdhoverSessionsFail"),
        chirp_errors_total=_opt_int(ad, "ChirpXrdhoverErrorsTotal"),
        chirp_inflight=_opt_int(ad, "ChirpXrdhoverInflight"),
        chirp_wall_s=_opt_float(ad, "ChirpXrdhoverWallS"),
        glidein_site=_opt_str(ad, "MachineAttrGLIDEIN_CMSSite0"),
        memory_usage_mb=_opt_float(ad, "MemoryUsage"),
        resident_set_kb=_opt_int(ad, "ResidentSetSize"),
        request_memory_mb=_opt_float(ad, "RequestMemory"),
        cpus_usage=_opt_float(ad, "CpusUsage"),
        request_cpus=_opt_float(ad, "RequestCpus"),
        disk_usage_kb=_opt_float(ad, "DiskUsage"),
        request_disk_kb=_opt_float(ad, "RequestDisk"),
        hold_reason_code=_opt_int(ad, "HoldReasonCode"),
        hold_reason=_opt_str(ad, "HoldReason"),
        remote_user_cpu=_opt_float(ad, "RemoteUserCpu"),
        remote_sys_cpu=_opt_float(ad, "RemoteSysCpu"),
        remote_wall_s=_opt_float(ad, "RemoteWallClockTime"),
        exit_code=_opt_int(ad, "ExitCode"),
        job_start_date=_opt_int(ad, "JobStartDate"),
    )


class LiveCondor:
    def __init__(self, pool: str | None = None, schedd: str | None = None) -> None:
        self.pool = pool or None
        self.schedd = schedd or None

    def submit(self, spec: SubmitSpec) -> SubmitResult:
        # Site condor_submit: the PyPI htcondor2 Submit() API injects a
        # CondorVersion >= 25.12 requirement that CMS glideins do not satisfy.
        # condor_pool is -pool only; -remote/-name need an explicit schedd.
        sub = spec.job_dir / "job.sub"
        if not sub.is_file():
            sub.write_text(submit_text(spec), encoding="utf-8")
        proc = _run_condor(
            condor_argv("condor_submit", str(sub), pool=self.pool, schedd=self.schedd)
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_submit failed ({proc.returncode}): {err}")
        match = _CLUSTER_RE.search(proc.stdout) or _CLUSTER_RE.search(proc.stderr)
        if match is None:
            raise CondorError("condor_submit returned no cluster id")
        cluster = int(match.group(1))
        return SubmitResult(cluster=cluster, proc=0)

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[CondorJob]:
        if self.pool or self.schedd:
            return self._query_cli(campaign_id, source, dest)
        htcondor = _import_htcondor()
        constraint = campaign_constraint(campaign_id, source, dest)
        try:
            ads = htcondor.Schedd().query(constraint=constraint, projection=Q_AF_ATTRS)
        except Exception as exc:
            raise CondorError(str(exc)) from exc
        return [_job_from_ad(ad) for ad in ads]

    def _query_cli(
        self,
        campaign_id: str,
        source: str | None,
        dest: str | None,
    ) -> list[CondorJob]:
        constraint = campaign_constraint(campaign_id, source, dest)
        proc = _run_condor(
            condor_argv(
                "condor_q",
                "-const",
                constraint,
                "-af:t",
                *Q_AF_ATTRS,
                pool=self.pool,
                schedd=self.schedd,
            )
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_q failed ({proc.returncode}): {err}")
        rows: list[CondorJob] = []
        for line in proc.stdout.splitlines():
            job = job_from_q_fields(line.split("\t"))
            if job is not None:
                rows.append(job)
        return rows

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int:
        constraint = campaign_constraint(campaign_id, source, dest)
        if self.pool or self.schedd:
            proc = _run_condor(
                condor_argv(
                    "condor_rm",
                    "-constraint",
                    constraint,
                    pool=self.pool,
                    schedd=self.schedd,
                )
            )
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or "").strip()
                raise CondorError(f"condor_rm failed ({proc.returncode}): {err}")
            return sum(1 for line in proc.stdout.splitlines() if "marked for removal" in line)
        htcondor = _import_htcondor()
        try:
            result = htcondor.Schedd().act(htcondor.JobAction.Remove, constraint)
        except Exception as exc:
            raise CondorError(str(exc)) from exc
        total = getattr(result, "total", None)
        if callable(total):
            return int(total())
        if isinstance(result, dict):
            return int(result.get("TotalSuccess", 0) or result.get("total", 0) or 0)
        return 0

    def history(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
        limit: int = 200,
    ) -> list[CondorJob]:
        """Recent terminal jobs. Empty when ``condor_history`` is unavailable."""
        constraint = campaign_constraint(campaign_id, source, dest)
        proc = _run_condor(
            condor_argv(
                "condor_history",
                "-const",
                constraint,
                "-limit",
                str(limit),
                "-af:t",
                *Q_AF_ATTRS,
                pool=self.pool,
                schedd=self.schedd,
            )
        )
        if proc.returncode != 0:
            return []
        rows: list[CondorJob] = []
        for line in proc.stdout.splitlines():
            job = job_from_q_fields(line.split("\t"))
            if job is not None:
                rows.append(job)
        return rows

    def remove_jobs(self, ids: list[tuple[int, int]]) -> int:
        """``condor_rm`` specific ``cluster.proc`` ids. ``remove`` stays campaign-wide."""
        if not ids:
            return 0
        proc = _run_condor(
            condor_argv(
                "condor_rm",
                *[f"{cluster}.{proc_id}" for cluster, proc_id in ids],
                pool=self.pool,
                schedd=self.schedd,
            )
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_rm failed ({proc.returncode}): {err}")
        return sum(1 for line in proc.stdout.splitlines() if "marked for removal" in line)


class RecordingCondor:
    def __init__(self) -> None:
        self.submitted: list[SubmitSpec] = []
        self.jobs: list[CondorJob] = []
        self.removed: list[str] = []
        self.next_cluster = 100

    def submit(self, spec: SubmitSpec) -> SubmitResult:
        self.submitted.append(spec)
        cluster = self.next_cluster
        self.next_cluster += 1
        count = spec.queue_count if spec.queue_count > 1 else 1
        for proc in range(count):
            job_id = spec.job_id if count == 1 else f"{spec.job_id}__{proc}"
            self.jobs.append(
                CondorJob(
                    cluster=cluster,
                    proc=proc,
                    status="Idle",
                    dest=spec.dest,
                    source=spec.source,
                    campaign_id=spec.campaign_id,
                    run_id=spec.run_id,
                    job_id=job_id,
                )
            )
        return SubmitResult(cluster=cluster, proc=0)

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[CondorJob]:
        rows = [job for job in self.jobs if job.campaign_id == campaign_id]
        if source:
            rows = [job for job in rows if job.source == source]
        if dest:
            rows = [job for job in rows if job.dest == dest]
        return rows

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int:
        self.removed.append(campaign_constraint(campaign_id, source, dest))
        before = len(self.jobs)
        remaining: list[CondorJob] = []
        for job in self.jobs:
            match = job.campaign_id == campaign_id
            if source:
                match = match and job.source == source
            if dest:
                match = match and job.dest == dest
            if not match:
                remaining.append(job)
        self.jobs = remaining
        return before - len(self.jobs)

    def history(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
        limit: int = 200,
    ) -> list[CondorJob]:
        rows = [
            job
            for job in self.jobs
            if job.campaign_id == campaign_id and job.status in ("Completed", "Removed")
        ]
        if source:
            rows = [job for job in rows if job.source == source]
        if dest:
            rows = [job for job in rows if job.dest == dest]
        return rows[:limit]

    def remove_jobs(self, ids: list[tuple[int, int]]) -> int:
        wanted = set(ids)
        before = len(self.jobs)
        self.jobs = [job for job in self.jobs if (job.cluster, job.proc) not in wanted]
        return before - len(self.jobs)
