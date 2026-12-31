"""Pure HTCondor submit-file text from :class:`tckestrel.scheduler.JobSpec`."""

from __future__ import annotations

import hashlib
import math
import os
from pathlib import Path

from tckestrel.scheduler import (
    EXIT_NO_READS,
    FAILED_WAIT_S,
    SETUP_EXITS,
    SETUP_WALL_S,
    JobSpec,
    scoped_job_id,
)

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


# One schedd transaction. The whole pass in one transaction would hold the
# shared queue lock for the entire commit.
SUBMIT_CHUNK = 200

_ROW_VARS = ("idir", "source", "dest", "runid", "jobid", "wall", "idx", "rate")
# Condor splits a queue-from row on comma, space, and tab. A row that
# contains U+001F is split only on that character, so a field can contain
# a space. Leading and trailing whitespace is still trimmed.
_ROW_SEP = "\x1f"

_SHARED_FIELDS = (
    "campaign_id",
    "cmssw",
    "required_os",
    "arch",
    "opsys",
    "proxy",
    "payload",
    "event_log",
    "request_cpus",
    "request_memory_mb",
    "request_disk_mb",
    "keep_claim_idle_s",
    "accounting_group",
    "accounting_group_user",
    "xrd_loglevel",
)


def _row_field(value: str) -> str:
    if value != value.strip(" \t"):
        raise JdlError("batch row field cannot have leading or trailing whitespace")
    if any(char in value for char in "\n\r\"\x1f"):
        raise JdlError("batch row field cannot contain a newline, quote, or unit separator")
    return value


def _classad_field(value: str) -> str:
    """A row value that condor_submit places inside a ClassAd string.

    The header writes ``"$(jobid)"``. A backslash is doubled and a quote is
    written as ``\\"`` so the ClassAd parser yields the original characters.
    ``initialdir`` is not a ClassAd string, so a directory keeps its
    backslashes. A quote in that path is still rejected.
    """
    if value != value.strip(" \t"):
        raise JdlError("batch row field cannot have leading or trailing whitespace")
    if any(char in value for char in "\n\r\x1f"):
        raise JdlError("batch row field cannot contain a newline or unit separator")
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _executable_in_slot(spec: JobSpec) -> None:
    """The batch header names ``$(idir)/<wrapper>``. That file is this slot's executable."""
    expected = (spec.job_dir / spec.executable.name).resolve()
    if spec.executable.resolve() != expected:
        raise JdlError("batch executable must be the wrapper in the slot directory")


def _same_batch(specs: list[JobSpec]) -> None:
    first = specs[0]
    _executable_in_slot(first)
    name = first.executable.name
    for spec in specs[1:]:
        _executable_in_slot(spec)
        if spec.executable.name != name:
            raise JdlError("batch slots must share one executable name")
        for field in _SHARED_FIELDS:
            if getattr(spec, field) != getattr(first, field):
                raise JdlError(f"batch slots must share {field}")


def _batch_row(spec: JobSpec) -> str:
    if spec.max_wall_time_mins is None or spec.max_wall_time_mins < 1:
        raise JdlError("batch slot needs MaxWallTimeMins >= 1")
    job_id = scoped_job_id(spec.run_id, spec.campaign_id, spec.proc_index)
    return _ROW_SEP.join(
        (
            _row_field(str(spec.job_dir)),
            _classad_field(spec.source),
            _classad_field(spec.dest),
            _classad_field(spec.run_id),
            _classad_field(job_id),
            str(spec.max_wall_time_mins),
            str(spec.proc_index),
            f"{spec.rate_gbps:.12g}",
        )
    )


def _batch_header(spec: JobSpec) -> dict[str, str]:
    # Basenames. condor_submit splits this list on commas, then opens each
    # name under initialdir. An absolute $(idir)/job.json would split again
    # if the directory itself contained a comma.
    inputs = "job.json, files_$(idx).txt, stamp_proc.py"
    if spec.payload is not None:
        inputs = f"{inputs}, {spec.payload}"
    items = {
        "universe": "vanilla",
        "executable": f"$(idir)/{spec.executable.name}",
        "transfer_executable": "true",
        "arguments": f"-C {spec.cmssw} -- run job.json",
        "transfer_input_files": inputs,
        "should_transfer_files": "YES",
        "should_transfer_output": "YES",
        "when_to_transfer_output": "ON_EXIT_OR_EVICT",
        "initialdir": "$(idir)",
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
        "+TckestrelSource": '"$(source)"',
        "+TckestrelDest": '"$(dest)"',
        "+TckestrelRunId": '"$(runid)"',
        "+TckestrelJobId": '"$(jobid)"',
        "+DESIRED_Sites": '"$(dest)"',
        "+MaxWallTimeMins": "$(wall)",
        "+TckestrelRateGbps": "$(rate)",
        "want_io_proxy": "true",
    }
    if spec.accounting_group:
        items.update(
            accounting_items(spec.accounting_group, spec.accounting_group_user)
        )
    if spec.proxy is not None:
        items["use_x509userproxy"] = "true"
        items["x509userproxy"] = str(spec.proxy)
    env = ["TCKESTREL_INDEX=$(idx)"]
    if spec.xrd_loglevel:
        env.append(f"XRD_LOGLEVEL={spec.xrd_loglevel}")
    items["environment"] = '"' + " ".join(env) + '"'
    return items


def batch_submit_text(
    specs: list[JobSpec], rows_path: Path, *, spool: bool = False
) -> tuple[str, str]:
    """One submit description and one itemdata row per slot.

    The description lives outside any job directory. ``executable`` expands
    from ``$(idir)`` because that path is not relative to ``initialdir``.
    ``transfer_input_files`` names the slot files without a directory;
    condor_submit opens them in ``initialdir``. The per-slot ClassAds come
    from the row.

    A job that read nothing stays in the queue for a while after it ends, so
    the loop can see its exit code. ``-spool`` already keeps every finished
    job until its output is fetched, and that default is left alone.
    """
    if not specs:
        raise JdlError("batch submit needs at least one slot")
    path = str(rows_path)
    if any(char in path for char in "\n\r"):
        raise JdlError("batch row file path cannot contain a newline")
    if path != path.strip(" \t"):
        raise JdlError("batch row file path cannot have leading or trailing whitespace")
    _same_batch(specs)
    items = _batch_header(specs[0])
    if not spool:
        failed = " || ".join(
            f"ExitCode =?= {code}" for code in (EXIT_NO_READS, *SETUP_EXITS)
        )
        items["leave_in_queue"] = (
            f"JobStatus == 4 && ({failed} || RemoteWallClockTime < {SETUP_WALL_S})"
            f" && time() - CompletionDate < {FAILED_WAIT_S}"
        )
    lines = [f"{key:24s}= {value}" for key, value in items.items()]
    names = ", ".join(_ROW_VARS)
    lines.append(f"queue {names} from {rows_path}")
    rows = "\n".join(_batch_row(spec) for spec in specs) + "\n"
    return "\n".join(lines) + "\n", rows


def _directory_id(job_dir: Path) -> str:
    """Short id of the resolved slot directory.

    The batch file lives beside the event log, so the leaf name is not
    enough to tell ``/tmp/a/job`` from ``/tmp/b/job``.
    """
    return hashlib.sha256(str(job_dir.resolve()).encode()).hexdigest()[:12]


def batch_paths(spec: JobSpec) -> tuple[Path, Path]:
    """``run/batches/<source>__<dest>__<directory>__<id>.sub`` and its row file.

    ``<id>`` is :func:`_directory_id` of the chunk's first slot. ``write_batch``
    and the submit result both use this function.
    """
    if spec.event_log is not None:
        directory = spec.event_log.parent / "batches"
    else:
        directory = spec.job_dir.parent / "batches"
    stem = (
        f"{spec.source}__{spec.dest}__{spec.job_dir.name}__"
        f"{_directory_id(spec.job_dir)}"
    )
    return directory / f"{stem}.sub", directory / f"{stem}.rows"


def write_batch(specs: list[JobSpec], *, spool: bool = False) -> Path:
    """Write one submit description and its itemdata. Return the ``.sub`` path."""
    sub, rows = batch_paths(specs[0])
    description, itemdata = batch_submit_text(specs, rows, spool=spool)
    sub.parent.mkdir(parents=True, exist_ok=True)
    rows.write_text(itemdata, encoding="utf-8")
    sub.write_text(description, encoding="utf-8")
    return sub


def proxy_path() -> Path | None:
    """xrdhover storage proxy. Independent of Condor client auth (IDTOKENS)."""
    raw = os.environ.get("X509_USER_PROXY")
    if not raw:
        return None
    path = Path(raw)
    return path if path.is_file() else None