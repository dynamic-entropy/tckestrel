"""Write per-job xrdhover workload JSON and PFN filelist."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.config import Config, job_duration_s
from tckestrel.home import job_dir
from tckestrel.plan import PlannedCell, build_plan
from tckestrel.resolve import ResolvedSlice, cache_file, resolve_cell
from tckestrel.rucio_backend import RucioBackend

FILELIST_NAME = "files.txt"
WORKLOAD_NAME = "job.json"
MAX_INFLIGHT = 16
# Slowest rate one in-flight transfer may run and still finish inside its timeout.
MIN_ACCEPT_BPS = 1_000_000
Validator = Callable[[Path, Path], None]


class RenderError(ValueError):
    """job.json / files.txt could not be written."""


@dataclass(frozen=True)
class RenderedJob:
    source: str
    dest: str
    rse: str
    endpoint: str
    job_id: str
    run_id: str
    job_json: Path
    files_txt: Path
    workload: dict[str, object]
    file_lists: tuple[Path, ...] = ()


def format_target_rate(gbps: float) -> str:
    """xrdhover ``target_rate``. ``0`` skips the token bucket."""
    if gbps <= 0:
        return "0"
    return format_si_bit_rate(gbps)


def format_si_bit_rate(gbps: float) -> str:
    bits = gbps * 1e9
    if bits <= 0:
        raise RenderError("job_rate_gbps must be > 0")
    for unit, scale in (("Gbps", 1e9), ("Mbps", 1e6), ("kbps", 1e3)):
        value = bits / scale
        if value >= 1 and abs(value - round(value)) < 1e-6:
            return f"{int(round(value))}{unit}"
    return f"{int(round(bits))}bps"


def timeout_s_at_min_rate(nbytes: int) -> int:
    """Whole seconds to move ``nbytes`` at 1 Mbps, rounded up.

    One in-flight transfer. 512 MB is 4096 s. 16 MiB is 135 s.
    """
    if nbytes < 1:
        raise RenderError("byte count must be >= 1")
    bits = nbytes * 8
    return max(1, (bits + MIN_ACCEPT_BPS - 1) // MIN_ACCEPT_BPS)


def format_duration(seconds: int) -> str:
    if seconds < 1:
        raise RenderError("duration must be >= 1")
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    if seconds % 60 == 0:
        return f"{seconds // 60}m"
    return f"{seconds}s"


def format_size(n: int) -> str:
    if n < 1:
        raise RenderError(
            "plan.max_session_bytes / plan.read_size_bytes must be >= 1"
        )
    for unit, scale in (
        ("GiB", 1024**3),
        ("GB", 10**9),
        ("MiB", 1024**2),
        ("MB", 10**6),
        ("KiB", 1024),
        ("KB", 10**3),
    ):
        if n >= scale and n % scale == 0:
            return f"{n // scale}{unit}"
    return str(n)


def link_id(source: str, dest: str) -> str:
    """Human-readable Prom / job key: SOURCE__DEST."""
    return f"{source}__{dest}"


def run_id_for(source: str, dest: str) -> str:
    """Prom ``src_dst``. Shared by every job on this cell.

    Uniqueness is ``metrics.job_id``, a chirp label, not a Grafana dimension.
    """
    return link_id(source, dest)


def index_filelist_name(index: int) -> str:
    if index < 0:
        raise RenderError("job index must be >= 0")
    return f"files_{index}.txt"


def default_out_dir(config: Config, source: str, dest: str, index: int) -> Path:
    if index < 0:
        raise RenderError("job index must be >= 0")
    return job_dir(config.home, source, dest, index)


def find_planned_cell(config: Config, source: str, dest: str) -> PlannedCell:
    for row in build_plan(config):
        if row.source == source and row.dest == dest:
            if row.missing:
                raise RenderError(f"no links.csv row or job list for {source},{dest}")
            return row
    raise RenderError(f"no matrix cell {source},{dest}")


def workload_seed(job_index: int) -> int:
    """Offset RNG seed. Job k uses seed k+1. The wrapper stamps the proc."""
    if job_index < 0:
        raise RenderError("job index must be >= 0")
    return job_index + 1


def build_workload(
    config: Config,
    cell: PlannedCell,
    resolved: ResolvedSlice,
    job_id: str,
    *,
    seed: int = 1,
    duration_s: int | None = None,
) -> dict[str, object]:
    if not resolved.endpoint.startswith("root://"):
        raise RenderError(f"endpoint is not root:// : {resolved.endpoint}")
    rate = format_target_rate(cell.job_rate_gbps)
    read_size = format_size(config.plan.read_size_bytes)
    session = format_size(config.plan.max_session_bytes)
    name = link_id(resolved.source, resolved.dest)
    workload: dict[str, object] = {
        "schema_version": 1,
        "run_id": run_id_for(resolved.source, resolved.dest),
        "duration": format_duration(
            config.plan.wall_s if duration_s is None else duration_s
        ),
        "seed": seed,
        "auth": {"mode": "x509"},
        "targets": [
            {
                "name": name,
                "endpoint": resolved.endpoint,
                "filelist": FILELIST_NAME,
                "target_rate": rate,
                "read_pattern": {
                    "read_size": read_size,
                    "max_session_bytes": session,
                    "max_inflight": MAX_INFLIGHT,
                },
            }
        ],
        "client_tuning": {
            "session_timeout": format_duration(
                timeout_s_at_min_rate(config.plan.max_session_bytes)
            ),
            "connection_window": 15,
            "connection_retry": 2,
            "request_timeout": timeout_s_at_min_rate(config.plan.read_size_bytes),
        },
        "metrics": {
            "job_id": job_id,
            "interval": format_duration(config.submit.snapshot_interval_s),
            "prom_path": config.submit.prom_path,
        },
    }
    if config.scitag is not None:
        workload["scitag"] = config.scitag
    return workload


def write_filelist(path: Path, lines: list[str]) -> None:
    if not lines:
        raise RenderError("file list is empty")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_index_filelists(
    dest_dir: Path,
    paths: list[str],
    slices: tuple[tuple[int, ...], ...],
    *,
    only_index: int | None = None,
) -> tuple[Path, ...]:
    """One path list per job index. Two jobs never share a path.

    ``only_index`` writes that slice as ``files_<index>.txt`` and skips the rest.
    """
    if not slices:
        raise RenderError("cell has no 100 GB slices to write")
    if only_index is not None and (only_index < 0 or only_index >= len(slices)):
        raise RenderError(
            f"job index {only_index} is outside the {len(slices)} slices"
        )
    selected = (
        ((only_index, slices[only_index]),)
        if only_index is not None
        else tuple(enumerate(slices))
    )
    written: list[Path] = []
    for index, members in selected:
        chosen: list[str] = []
        for member in members:
            if member < 0 or member >= len(paths):
                raise RenderError(
                    f"slice {index} index {member} is outside the resolved file list"
                )
            chosen.append(paths[member])
        path = dest_dir / index_filelist_name(index)
        write_filelist(path, chosen)
        written.append(path)
    return tuple(written)


def validate_workload(job_json: Path, binary: Path) -> None:
    try:
        proc = subprocess.run(
            [str(binary), "validate", str(job_json)],
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError as exc:
        raise RenderError(f"xrdhover validate failed: {exc}") from exc
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise RenderError(f"xrdhover validate failed ({proc.returncode}): {err}")


def render_cell(
    config: Config,
    source: str,
    dest: str,
    *,
    job_id: str | None = None,
    out_dir: Path | None = None,
    backend: RucioBackend | None = None,
    cache: PrefixCache | None = None,
    site_map: Path | None = None,
    validate: Validator | None = None,
    xrdhover: Path | None = None,
    cell: PlannedCell | None = None,
    resolved: ResolvedSlice | None = None,
    seed: int = 1,
    only_index: int | None = None,
) -> RenderedJob:
    planned = cell if cell is not None else find_planned_cell(config, source, dest)
    store = cache if cache is not None else PrefixCache(cache_file(config))
    stamped = resolved if resolved is not None else resolve_cell(
        config,
        source,
        dest,
        backend=backend,
        cache=store,
        site_map=site_map,
    )
    index = 0 if only_index is None else only_index
    issued = job_id or link_id(stamped.source, stamped.dest)
    dest_dir = out_dir if out_dir is not None else default_out_dir(config, source, dest, index)
    dest_dir.mkdir(parents=True, exist_ok=True)
    duration_s = (
        job_duration_s(config.plan.wall_s, only_index, planned.n_jobs)
        if only_index is not None
        else config.plan.wall_s
    )
    workload = build_workload(
        config, planned, stamped, issued, seed=seed, duration_s=duration_s
    )
    job_json = dest_dir / WORKLOAD_NAME
    lists = write_index_filelists(
        dest_dir,
        [pfn.path for pfn in stamped.pfns],
        planned.file_slices,
        only_index=only_index,
    )
    job_json.write_text(json.dumps(workload, indent=2) + "\n", encoding="utf-8")
    if validate is not None:
        if xrdhover is None:
            raise RenderError("xrdhover binary is required to validate")
        validate(job_json, xrdhover)
    return RenderedJob(
        source=stamped.source,
        dest=stamped.dest,
        rse=stamped.rse,
        endpoint=stamped.endpoint,
        job_id=issued,
        run_id=str(workload["run_id"]),
        job_json=job_json,
        files_txt=lists[0],
        workload=workload,
        file_lists=lists,
    )
