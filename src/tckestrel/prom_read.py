"""Fill job rate fields from ``xrdhover_{job_id}.prom``.

The control loop and ``tckestrel jobs`` read these files. A missing file
leaves the job's rate fields as they were.
"""

from __future__ import annotations

import logging
import math
import re
from dataclasses import replace
from pathlib import Path

from tckestrel.scheduler import JobRecord

log = logging.getLogger(__name__)

_LINE = re.compile(
    r"^(?P<name>xrdhover_[A-Za-z0-9_]+)(?:\{(?P<labels>[^}]*)\})?\s+(?P<value>\S+)"
)
_LABEL = re.compile(
    r'(?:^|,)(?P<key>[A-Za-z_][A-Za-z0-9_]*)="(?P<value>(?:\\.|[^"\\])*)"'
)


def parse_prom_text(text: str) -> dict[str, float | int | None] | None:
    """Map one exposition file onto ``JobRecord`` chirp fields.

    ``None`` when the file has no achieved-rate sample, or when a number in it
    is cut short or not finite. A parsed file with no
    ``xrdhover_errors_total`` line has zero errors.
    """
    try:
        return _parse(text)
    except ValueError:
        return None


def _number(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"not a finite number: {text}")
    return value


def _parse(text: str) -> dict[str, float | int | None] | None:
    achieved: float | None = None
    target: float | None = None
    bytes_total: int | None = None
    sessions_ok = 0
    sessions_fail = 0
    errors = 0
    inflight: int | None = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _LINE.match(line)
        if match is None:
            continue
        name = match.group("name")
        labels = {
            item.group("key"): item.group("value")
            for item in _LABEL.finditer(match.group("labels") or "")
        }
        value = match.group("value")
        if name == "xrdhover_achieved_rate_bytes":
            achieved = _number(value)
        elif name == "xrdhover_target_rate_bytes":
            target = _number(value)
        elif name == "xrdhover_bytes_read_total":
            bytes_total = int(_number(value))
        elif name == "xrdhover_sessions_total":
            count = int(_number(value))
            if labels.get("result") == "ok":
                sessions_ok = count
            elif labels.get("result") == "fail":
                sessions_fail = count
        elif name == "xrdhover_errors_total":
            errors += int(_number(value))
        elif name == "xrdhover_inflight_reads":
            inflight = int(_number(value))
    if achieved is None:
        return None
    return {
        "chirp_achieved_rate": achieved,
        "chirp_target_rate": target,
        "chirp_bytes_total": 0 if bytes_total is None else bytes_total,
        "chirp_sessions_ok": sessions_ok,
        "chirp_sessions_fail": sessions_fail,
        "chirp_errors_total": errors,
        "chirp_inflight": inflight,
    }


def attach_prom(jobs: list[JobRecord], prom_dir: str | Path) -> list[JobRecord]:
    """Overlay rates from ``xrdhover_{job_id}.prom`` when that file exists."""
    directory = Path(prom_dir).expanduser()
    if not directory.is_dir():
        return list(jobs)
    out: list[JobRecord] = []
    for job in jobs:
        if not job.job_id:
            out.append(job)
            continue
        path = directory / f"xrdhover_{job.job_id}.prom"
        if not path.is_file():
            out.append(job)
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            log.warning("could not read %s: %s", path, exc)
            out.append(job)
            continue
        fields = parse_prom_text(text)
        if fields is None:
            out.append(job)
            continue
        out.append(replace(job, **fields))
    return out


def campaign_run_ids(cells: list[object], jobs: list[JobRecord]) -> tuple[str, ...]:
    """Link ids this campaign may have written a ``.prom`` file for."""
    ids: set[str] = set()
    for cell in cells:
        source = getattr(cell, "source", None)
        dest = getattr(cell, "dest", None)
        if source and dest:
            ids.add(f"{source}__{dest}")
    for job in jobs:
        if job.run_id:
            ids.add(job.run_id)
    return tuple(sorted(ids))
