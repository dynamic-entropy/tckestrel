"""Clean up stale .prom files from the node_exporter textfile collector directory.

condor_chirp put writes xrdhover_{job_id}.prom files to the AP
filesystem. When jobs complete, are removed, or get evicted, these files
must be deleted so Prometheus does not keep scraping stale metrics.
"""

from __future__ import annotations

import logging
from pathlib import Path

from tckestrel.scheduler import campaign_token

log = logging.getLogger(__name__)


def list_prom_files(directory: str | Path) -> list[Path]:
    """Return all xrdhover_*.prom files in *directory*."""
    d = Path(directory)
    if not d.is_dir():
        return []
    return sorted(d.glob("xrdhover_*.prom"))


def cleanup_prom_files(
    prom_dir: str | Path, live_job_ids: set[str], campaign_id: str
) -> list[Path]:
    """Delete this campaign's .prom files whose job has left the queue.

    A file belongs to the campaign when its name ends in
    ``__{campaign}__{index}``, also when its link has left the matrix.
    """
    suffix = f"__{campaign_token(campaign_id)}"
    deleted: list[Path] = []
    for path in list_prom_files(prom_dir):
        job_id = path.name.removeprefix("xrdhover_").removesuffix(".prom")
        run_and_campaign, _, index = job_id.rpartition("__")
        if job_id in live_job_ids or not index.isdigit():
            continue
        if not run_and_campaign.endswith(suffix):
            continue
        try:
            path.unlink()
            deleted.append(path)
            log.info("removed stale prom file: %s", path)
        except OSError as exc:
            log.warning("could not remove %s: %s", path, exc)
    return deleted
