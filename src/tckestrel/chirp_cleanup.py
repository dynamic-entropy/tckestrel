"""Clean up stale .prom files from the node_exporter textfile collector directory.

condor_chirp put writes xrdhover_{job_id}.prom files to the AP
filesystem. When jobs complete, are removed, or get evicted, these files
must be deleted so Prometheus does not keep scraping stale metrics.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

log = logging.getLogger(__name__)

_PROM_RE = re.compile(r"^xrdhover_(.+)\.prom$")


def list_prom_files(directory: str | Path) -> list[Path]:
    """Return all xrdhover_*.prom files in *directory*."""
    d = Path(directory)
    if not d.is_dir():
        return []
    return sorted(d.glob("xrdhover_*.prom"))


def cleanup_prom_files(
    prom_dir: str | Path,
    live_keys: set[str],
) -> list[Path]:
    """Delete .prom files whose stem is not in *live_keys*.

    *live_keys* should contain ``job_id`` (``{run_id}__{index}``) for every job
    still in the schedd queue. Returns the list of deleted files.
    """
    deleted: list[Path] = []
    for path in list_prom_files(prom_dir):
        m = _PROM_RE.match(path.name)
        if m is None:
            continue
        key = m.group(1)
        if key not in live_keys:
            try:
                path.unlink()
                deleted.append(path)
                log.info("removed stale prom file: %s", path)
            except OSError as exc:
                log.warning("could not remove %s: %s", path, exc)
    return deleted
