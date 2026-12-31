"""Delete what finished jobs left under ``run/``.

Each submit writes a new directory, and a full campaign makes tens of
thousands of them a day. They stay for a day, for their logs.
"""

from __future__ import annotations

import logging
import shutil
from collections.abc import Iterator
from pathlib import Path

from tckestrel.home import run_dir
from tckestrel.jdl import LOG_DIR
from tckestrel.scheduler import JobRecord

log = logging.getLogger(__name__)

KEEP_S = 86400
# condor.log and the one before it are each at most about this large.
EVENT_LOG_BYTES = 200_000_000


def clean_run_dir(home: Path, queued: list[JobRecord], now: float) -> int:
    """Delete old job directories and batch files. Return how many went.

    ``queued`` is every job the schedd lists, also a Removed one: their
    directories stay whatever their age. A file that cannot be deleted is
    left for the next time.
    """
    if any(not job.iwd for job in queued):
        log.warning("cleanup skipped: a queued job has no directory in its ClassAd")
        return 0
    in_use = {Path(job.iwd).resolve() for job in queued if job.iwd}
    root = run_dir(home).resolve()
    old = now - KEEP_S
    gone = 0
    for path in _submit_directories(root / "jobs"):
        if path in in_use or _last_used(path) >= old:
            continue
        shutil.rmtree(path, ignore_errors=True)
        gone += not path.exists()
    for path in (root / "batches").glob("*"):
        try:
            if path.stat().st_mtime < old:
                path.unlink()
                gone += 1
        except OSError as exc:
            log.warning("could not remove %s: %s", path, exc)
    _rotate(root / "condor.log")
    if gone:
        log.info("removed %s old job directories and batch files", gone)
    return gone


def _submit_directories(jobs: Path) -> Iterator[Path]:
    """``jobs/<source>__<dest>/<index>/<generation>``."""
    for path in jobs.glob("*/*/*"):
        if path.name.isdigit() and path.is_dir() and not path.is_symlink():
            yield path


def _last_used(path: Path) -> float:
    """Condor writes the job's output into the log directory."""
    times = []
    for item in (path, path / LOG_DIR):
        try:
            times.append(item.stat().st_mtime)
        except OSError:
            continue
    return max(times, default=0.0)


def _rotate(path: Path) -> None:
    """Start a new event log. A running job goes on writing to the old one."""
    try:
        if path.stat().st_size > EVENT_LOG_BYTES:
            path.replace(path.with_name(path.name + ".1"))
    except FileNotFoundError:
        return
    except OSError as exc:
        log.warning("could not rotate %s: %s", path, exc)
