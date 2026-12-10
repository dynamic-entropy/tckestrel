"""Clean up stale .prom files from the node_exporter textfile collector directory.

condor_chirp put writes xrdhover_{job_id}.prom files to the AP
filesystem. When jobs complete, are removed, or get evicted, these files
must be deleted so Prometheus does not keep scraping stale metrics.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

from tckestrel.scheduler import campaign_token

log = logging.getLogger(__name__)

_PROM_RE = re.compile(r"^xrdhover_(.+)\.prom$")


def list_prom_files(directory: str | Path) -> list[Path]:
    """Return all xrdhover_*.prom files in *directory*."""
    d = Path(directory)
    if not d.is_dir():
        return []
    return sorted(d.glob("xrdhover_*.prom"))


def _owned_by_run(key: str, run_ids: tuple[str, ...]) -> bool:
    """True when *key* is a link id or starts with ``{run_id}__``."""
    for run_id in run_ids:
        if key == run_id or key.startswith(run_id + "__"):
            return True
    return False


def _campaign_file(key: str, run_ids: tuple[str, ...], campaign_id: str) -> bool:
    """True for ``{run_id}__{campaign}__{index}`` and no other campaign's token."""
    token = campaign_token(campaign_id)
    if not token:
        return False
    for run_id in run_ids:
        prefix = f"{run_id}__{token}__"
        if key.startswith(prefix) and key[len(prefix) :].isdigit():
            return True
    return False


def cleanup_prom_files(
    prom_dir: str | Path,
    live_keys: set[str],
    *,
    only_run_ids: tuple[str, ...] | None = None,
    campaign_id: str | None = None,
    seen_job_ids: set[str] | None = None,
) -> list[Path]:
    """Delete .prom files this campaign no longer has in the queue.

    *live_keys* are the ``job_id`` values still in this campaign's queue.
    With *campaign_id*, a file is removed when its name is
    ``{run_id}__{campaign}__{index}`` for a link in *only_run_ids* and that
    id is not live. Another campaign's token on the same link stays.
    ``seen_job_ids`` are ids this loop has already observed. A name from
    before the campaign token (``{run_id}__{index}``) is removed only when
    it is in that set and has since left the queue. Without *campaign_id*,
    every non-live key under *only_run_ids* is removed.
    """
    finished = set()
    if seen_job_ids is not None:
        finished = {key for key in seen_job_ids if key not in live_keys}
    deleted: list[Path] = []
    for path in list_prom_files(prom_dir):
        m = _PROM_RE.match(path.name)
        if m is None:
            continue
        key = m.group(1)
        if campaign_id is None:
            if only_run_ids is not None and not _owned_by_run(key, only_run_ids):
                continue
        else:
            scoped = only_run_ids is not None and _campaign_file(
                key, only_run_ids, campaign_id
            )
            if not scoped and key not in finished:
                continue
        if key not in live_keys:
            try:
                path.unlink()
                deleted.append(path)
                log.info("removed stale prom file: %s", path)
            except OSError as exc:
                log.warning("could not remove %s: %s", path, exc)
    return deleted
