"""Pure HTCondor submit-file text from :class:`tckestrel.scheduler.JobSpec`."""

from __future__ import annotations

import math
import os
from pathlib import Path

from tckestrel.scheduler import JobSpec, scoped_job_id

LOG_DIR = "logs"
WRAPPER_NAME = "run_xrdhover.sh"
PAYLOAD_NAME = "xrdhover"


class JdlError(ValueError):
    """Submit-file text could not be built."""


def wall_time_mins(duration_s: int) -> int:
    """CMS glidein ``MaxWallTimeMins``. ``7200`` s → ``120``."""
    if duration_s < 1:
        raise JdlError("job duration must be >= 1s")
    return max(1, math.ceil(duration_s / 60))


def ad_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def accounting_items(group: str, user: str | None) -> dict[str, str]:
    """Submit keywords for an accounting group.

    ``accounting_group`` plus ``accounting_group_user`` makes condor_submit
    set ``AccountingGroup`` to ``<group>.<user>``. A bare ``highprio`` with
    ``+AccountingGroup = "highprio"`` stays submitter ``highprio@cms``,
    accounting group ``<none>``. A name that already contains a dot is
    pinned with ``+AccountingGroup`` and no user suffix.
    """
    if "." in group:
        return {
            "accounting_group": group,
            "+AccountingGroup": ad_string(group),
        }
    if not user:
        raise JdlError("accounting group requires accounting_group_user")
    return {
        "accounting_group": group,
        "accounting_group_user": user,
    }


def _transfer_inputs(spec: JobSpec) -> str:
    names = f"job.json, files_{spec.proc_index}.txt, stamp_proc.py"
    if spec.payload is not None:
        return f"{names}, {spec.payload}"
    return names


def submit_items(spec: JobSpec) -> dict[str, str]:
    items = {
        "universe": "vanilla",
        "executable": str(spec.executable),
        "transfer_executable": "true",
        "arguments": f"-C {spec.cmssw} -- run job.json",
        "transfer_input_files": _transfer_inputs(spec),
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
            "(TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites)"
            f" && (TARGET.Arch == {ad_string(spec.arch)})"
            f" && (TARGET.OpSys == {ad_string(spec.opsys)})"
        ),
        "+REQUIRED_OS": ad_string(spec.required_os),
        "+DesiredOS": "REQUIRED_OS",
        "+TckestrelCampaign": ad_string(spec.campaign_id),
        "+TckestrelSource": ad_string(spec.source),
        "+TckestrelDest": ad_string(spec.dest),
        "+TckestrelRunId": ad_string(spec.run_id),
        "+TckestrelJobId": ad_string(
            scoped_job_id(spec.run_id, spec.campaign_id, spec.proc_index)
        ),
        "+DESIRED_Sites": ad_string(spec.dest),
        "want_io_proxy": "true",
    }
    if spec.max_wall_time_mins is not None:
        if spec.max_wall_time_mins < 1:
            raise JdlError("MaxWallTimeMins must be >= 1")
        items["+MaxWallTimeMins"] = str(spec.max_wall_time_mins)
    if spec.accounting_group:
        items.update(
            accounting_items(spec.accounting_group, spec.accounting_group_user)
        )
    if spec.proxy is not None:
        items["use_x509userproxy"] = "true"
        items["x509userproxy"] = str(spec.proxy)
    env: list[str] = []
    env.append(f"TCKESTREL_INDEX={spec.proc_index}")
    if spec.xrd_loglevel:
        env.append(f"XRD_LOGLEVEL={spec.xrd_loglevel}")
    if env:
        items["environment"] = '"' + " ".join(env) + '"'
    return items


def submit_text(spec: JobSpec) -> str:
    lines = [f"{key:24s}= {value}" for key, value in submit_items(spec).items()]
    lines.append("queue")
    return "\n".join(lines) + "\n"


def proxy_path() -> Path | None:
    """xrdhover storage proxy. Independent of Condor client auth (IDTOKENS)."""
    raw = os.environ.get("X509_USER_PROXY")
    if not raw:
        return None
    path = Path(raw)
    return path if path.is_file() else None