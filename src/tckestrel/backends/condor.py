"""HTCondor adapter for :class:`tckestrel.scheduler.JobBackend`."""

from __future__ import annotations

import logging
import os
import re
import shlex
import signal
import subprocess

from tckestrel.jdl import ad_string, write_batch
from tckestrel.scheduler import JobRecord, JobSpec, SchedulerError, SubmitResult

_BATCH_LINE = re.compile(r"^(\d+) job\(s\) submitted to cluster (\d+)\.?$")
log = logging.getLogger(__name__)

# Longest wait for one command. A busy schedd is slow, and a submit also reads
# every slot's files, so these only catch a command that is stuck.
_TIMEOUT_S = {"condor_submit": 900.0}
_DEFAULT_TIMEOUT_S = 300.0


JOB_STATUS = {
    1: "Idle",
    2: "Running",
    3: "Removed",
    4: "Completed",
    5: "Held",
    6: "Transferring",
    7: "Suspended",
}


class CondorError(SchedulerError):
    """Schedd submit, query, or remove failed."""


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


def _log_command(argv: list[str]) -> None:
    log.info("%s", shlex.join(argv))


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
    spool: bool = False,
) -> list[str]:
    """Build a site Condor command.

    ``schedd`` selects ``crab3@vocms059`` with ``-name``. ``-remote`` is
    ``-name`` plus ``-spool``, so submit never uses it. ``spool`` copies the
    job directory when the schedd cannot read a laptop initialdir. On
    vocms059 the directory is already ``/home/grid/rchauhan`` and ``spool``
    stays false.
    """
    cmd = [tool]
    if pool:
        cmd.extend(["-pool", pool])
    if schedd:
        cmd.extend(["-name", schedd])
        if tool == "condor_submit" and spool:
            cmd.append("-spool")
    cmd.extend(args)
    return cmd


def _run_condor(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    """Run one command, and stop it with its children when it is stuck.

    Its own session keeps Ctrl-C from cutting a submit in half: the loop
    finishes the pass first. After a timed-out submit the jobs may or may not
    be queued. The next queue query decides.
    """
    timeout = _TIMEOUT_S.get(cmd[0], _DEFAULT_TIMEOUT_S)
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
    except OSError as exc:
        raise CondorError(f"{cmd[0]} failed: {exc}") from exc
    with proc:
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except BaseException as exc:
            _kill_group(proc)
            if isinstance(exc, subprocess.TimeoutExpired):
                raise CondorError(
                    f"{cmd[0]} did not finish in {timeout:g} s and was stopped"
                ) from exc
            raise
    return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)


def _kill_group(proc: subprocess.Popen[str]) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()


def _cluster_line(stdout: str, stderr: str) -> tuple[int, int]:
    """One ``N job(s) submitted to cluster C`` line. Count, then cluster.

    Two cluster lines are a failed submit. Summing them would pin every
    proc on the first cluster and attach the wrong job to the wrong directory.
    """
    found: list[re.Match[str]] = []
    for text in (stdout, stderr):
        for line in text.splitlines():
            match = _BATCH_LINE.match(line.strip())
            if match:
                found.append(match)
    if len(found) != 1:
        raise CondorError(
            f"condor_submit must report one cluster line ({len(found)} found)"
        )
    return int(found[0].group(1)), int(found[0].group(2))


def _rm_output_is_ambiguous(err: str, stdout: str) -> bool:
    """True when ``condor_rm`` printed the empty-queue diagnostic.

    HTCondor uses that same text when a remove is rejected and the jobs are
    still queued, so the text is not proof of an empty queue. A line that
    marked a job for removal is a partial failure and stays an error.
    """
    return (
        "Couldn't find/remove all jobs" in err
        and "marked for removal" not in stdout
    )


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

# HoldReason last: it can contain spaces; ``-af:t`` keeps it one field.
# Rates come from the job's ``.prom`` file, not from this query.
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
    "CompletionDate",
    "JobStartDate",
    "RemoteHost",
    "Iwd",
    "HoldReason",
]
Q_AF_ATTRS = [*Q_IDENTITY_ATTRS, *Q_RESOURCE_ATTRS]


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


def job_from_q_fields(fields: list[str]) -> JobRecord | None:
    """Parse one ``condor_q -af:t`` line (identity, chirp, then resource attrs)."""
    need = len(Q_AF_ATTRS)
    if len(fields) < len(Q_IDENTITY_ATTRS):
        return None
    padded = fields + ["undefined"] * (need - len(fields))
    ad = dict(zip(Q_AF_ATTRS, padded, strict=False))
    return _job_from_ad(ad)


def _job_from_ad(ad: object) -> JobRecord:
    status = int(ad.get("JobStatus", 0))
    cluster = int(ad.get("ClusterId", 0))
    proc = int(ad.get("ProcId", 0))
    return JobRecord(
        id=f"{cluster}.{proc}",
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
        completion_date=_opt_int(ad, "CompletionDate"),
        job_start_date=_opt_int(ad, "JobStartDate"),
        remote_host=_opt_str(ad, "RemoteHost"),
        iwd=_opt_str(ad, "Iwd"),
    )


class LiveCondor:
    def __init__(
        self,
        pool: str | None = None,
        schedd: str | None = None,
        spool: bool = False,
    ) -> None:
        self.pool = pool or None
        self.schedd = schedd or None
        self.spool = spool

    def submit_many(self, specs: list[JobSpec]) -> list[SubmitResult]:
        # Site condor_submit: the PyPI htcondor2 Submit() API injects a
        # CondorVersion >= 25.12 requirement that CMS glideins do not satisfy.
        # condor_pool is -pool only; -name needs an explicit schedd.
        if not specs:
            return []
        sub = write_batch(specs, spool=self.spool)
        argv = condor_argv(
            "condor_submit",
            str(sub),
            pool=self.pool,
            schedd=self.schedd,
            spool=self.spool,
        )
        _log_command(argv)
        proc = _run_condor(argv)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_submit failed ({proc.returncode}): {err}")
        count, cluster = _cluster_line(proc.stdout or "", proc.stderr or "")
        if count != len(specs):
            raise CondorError(
                f"condor_submit reported {count} jobs for {len(specs)} slots"
            )
        return [SubmitResult(id=f"{cluster}.{proc_id}") for proc_id in range(count)]

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[JobRecord]:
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
    ) -> list[JobRecord]:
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
        rows: list[JobRecord] = []
        for line in proc.stdout.splitlines():
            job = job_from_q_fields(line.split("\t"))
            if job is not None:
                rows.append(job)
        return rows

    def _constraint_matches(self, constraint: str) -> bool:
        """True when a job matches ``constraint``. A failed query stays an error."""
        proc = _run_condor(
            condor_argv(
                "condor_q",
                "-const",
                constraint,
                "-af:t",
                "ClusterId",
                pool=self.pool,
                schedd=self.schedd,
            )
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_q failed ({proc.returncode}): {err}")
        return any(line.strip() for line in proc.stdout.splitlines())

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int:
        constraint = campaign_constraint(campaign_id, source, dest)
        if self.pool or self.schedd:
            argv = condor_argv(
                "condor_rm",
                "-constraint",
                constraint,
                pool=self.pool,
                schedd=self.schedd,
            )
            _log_command(argv)
            proc = _run_condor(argv)
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or "").strip()
                stdout = proc.stdout or ""
                if _rm_output_is_ambiguous(err, stdout) and not self._constraint_matches(
                    constraint
                ):
                    return 0
                raise CondorError(f"condor_rm failed ({proc.returncode}): {err}")
            return sum(1 for line in proc.stdout.splitlines() if "marked for removal" in line)
        log.info("removing constraint %s on the local schedd", constraint)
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
    ) -> list[JobRecord]:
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
        rows: list[JobRecord] = []
        for line in proc.stdout.splitlines():
            job = job_from_q_fields(line.split("\t"))
            if job is not None:
                rows.append(job)
        return rows

    def remove_jobs(self, ids: list[str]) -> int:
        """``condor_rm`` specific ``cluster.proc`` ids. ``remove`` stays campaign-wide."""
        if not ids:
            return 0
        argv = condor_argv(
            "condor_rm",
            *ids,
            pool=self.pool,
            schedd=self.schedd,
        )
        _log_command(argv)
        proc = _run_condor(argv)
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "").strip()
            raise CondorError(f"condor_rm failed ({proc.returncode}): {err}")
        return sum(1 for line in proc.stdout.splitlines() if "marked for removal" in line)


class RecordingCondor:
    def __init__(self) -> None:
        self.submitted: list[JobSpec] = []
        self.jobs: list[JobRecord] = []
        self.removed: list[str] = []
        self.batch_sizes: list[int] = []
        self.next_cluster = 100

    def submit_many(self, specs: list[JobSpec]) -> list[SubmitResult]:
        if not specs:
            return []
        self.batch_sizes.append(len(specs))
        self.submitted.extend(specs)
        cluster = self.next_cluster
        self.next_cluster += 1
        results: list[SubmitResult] = []
        for proc, spec in enumerate(specs):
            job_id = f"{cluster}.{proc}"
            self.jobs.append(
                JobRecord(
                    id=job_id,
                    status="Idle",
                    dest=spec.dest,
                    source=spec.source,
                    campaign_id=spec.campaign_id,
                    run_id=spec.run_id,
                    job_id=spec.job_id,
                )
            )
            results.append(SubmitResult(id=job_id))
        return results

    def query(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> list[JobRecord]:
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
        remaining: list[JobRecord] = []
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
    ) -> list[JobRecord]:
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

    def remove_jobs(self, ids: list[str]) -> int:
        wanted = set(ids)
        before = len(self.jobs)
        self.jobs = [job for job in self.jobs if job.id not in wanted]
        return before - len(self.jobs)
