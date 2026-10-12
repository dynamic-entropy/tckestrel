"""Write per-job xrdhover workload JSON and PFN filelist."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.config import Config
from tckestrel.plan import PlannedCell, build_plan
from tckestrel.resolve import ResolvedSlice, cache_file, resolve_cell
from tckestrel.rucio_backend import RucioBackend

FILELIST_NAME = "files.txt"
WORKLOAD_NAME = "job.json"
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


def format_target_rate(uncapped: bool, gbps: float) -> str:
    """xrdhover ``target_rate``. ``uncapped`` skips the token bucket."""
    if uncapped:
        return "uncapped"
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


def format_duration(seconds: int) -> str:
    if seconds < 1:
        raise RenderError("job_duration_s must be >= 1")
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    if seconds % 60 == 0:
        return f"{seconds // 60}m"
    return f"{seconds}s"


def format_size(n: int) -> str:
    if n < 1:
        raise RenderError("plan.max_bytes_per_file / plan.read_size_bytes must be >= 1")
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
    """Prom src_dst / Pushgateway grouping. Shared by all N jobs on this cell.

    Uniqueness is sinks.job_id → Pushgateway ``replica`` (not a Grafana
    dimension). See xrdhover include/xrdhover/push_group.hh.
    """
    return link_id(source, dest)


def format_pattern_max_bytes(n: int) -> str:
    """Bytes from one file. ``0`` is xrdhover read-to-EOF, not ``auto``."""
    if n == 0:
        return "0"
    if n < 0:
        raise RenderError("plan.max_bytes_per_file must be >= 0")
    return format_size(n)


def default_out_dir(config: Config, source: str, dest: str, job_id: str) -> Path:
    if config.filelists_dir is None:
        raise RenderError("filelists_dir is required to render a job")
    return config.filelists_dir / ".tckestrel" / "jobs" / f"{source}__{dest}" / job_id


def find_planned_cell(config: Config, source: str, dest: str) -> PlannedCell:
    for row in build_plan(config):
        if row.source == source and row.dest == dest:
            if row.missing:
                raise RenderError(f"no links.csv row or sidecar for {source},{dest}")
            return row
    raise RenderError(f"no matrix cell {source},{dest}")


def workload_seed(job_index: int) -> int:
    """xrdhover RNG seed. Distinct per job so N copies of one filelist diverge."""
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
) -> dict[str, object]:
    if not resolved.endpoint.startswith("root://"):
        raise RenderError(f"endpoint is not root:// : {resolved.endpoint}")
    if config.plan.uncapped and config.plan.max_bytes_per_file < 1:
        raise RenderError(
            "uncapped target_rate requires plan.max_bytes_per_file >= 1; "
            "xrdhover rejects max_bytes 0 and auto in capacity mode"
        )
    rate = format_target_rate(config.plan.uncapped, cell.job_rate_gbps)
    size = format_pattern_max_bytes(config.plan.max_bytes_per_file)
    read_size = format_size(config.plan.read_size_bytes)
    if size == "auto":
        raise RenderError("pattern.max_bytes must not be auto")
    name = link_id(resolved.source, resolved.dest)
    return {
        "schema_version": 1,
        "run_id": run_id_for(resolved.source, resolved.dest),
        "duration": format_duration(config.plan.job_duration_s),
        "seed": seed,
        "auth": {"mode": "x509"},
        "targets": [
            {
                "name": name,
                "endpoint": resolved.endpoint,
                "filelist": FILELIST_NAME,
                "target_rate": rate,
                "max_inflight": 16,
                "pattern": {
                    "type": "sequential",
                    "read_size": read_size,
                    "max_bytes": size,
                },
            }
        ],
        "client_tuning": {
            "session_timeout": "60s",
            "connection_window": 15,
            "connection_retry": 2,
            "request_timeout": 60,
        },
        "sinks": {
            "results_dir": "results",
            "snapshot_interval": format_duration(config.submit.snapshot_interval_s),
            "job_id": job_id,
            "write_results": True,
            "pushgateway": {
                "url": config.submit.pushgateway_url,
                "job": "xrdhover",
                "keep": False,
            },
            **(
                {
                    "chirp": {
                        "classads": True,
                        "prom_path": config.submit.chirp_prom_path,
                    }
                }
                if config.submit.chirp_prom_path
                else {}
            ),
        },
    }


def write_filelist(path: Path, resolved: ResolvedSlice) -> None:
    if not resolved.pfns:
        raise RenderError("resolved slice has no PFNs")
    lines = [pfn.path for pfn in resolved.pfns]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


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
    issued = job_id or link_id(stamped.source, stamped.dest)
    dest_dir = out_dir if out_dir is not None else default_out_dir(config, source, dest, issued)
    dest_dir.mkdir(parents=True, exist_ok=True)
    workload = build_workload(config, planned, stamped, issued, seed=seed)
    job_json = dest_dir / WORKLOAD_NAME
    files_txt = dest_dir / FILELIST_NAME
    write_filelist(files_txt, stamped)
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
        files_txt=files_txt,
        workload=workload,
    )
