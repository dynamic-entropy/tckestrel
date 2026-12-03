"""Load prepare's links.csv and the per-job LFN lists those rows point at."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

LINKS_COLUMNS = (
    "source",
    "dest",
    "rate_gbps",
    "rse",
    "file_list",
    "n_files",
    "selected_bytes",
    "target_bytes",
    "shortfall",
)
SIDECAR_COLUMNS = ("lfn", "bytes", "rse")


class CampaignError(ValueError):
    """Invalid prepared campaign directory."""


@dataclass(frozen=True)
class SidecarRow:
    lfn: str
    size_bytes: int | None
    rse: str | None


@dataclass(frozen=True)
class Link:
    source: str
    dest: str
    rate_gbps: float
    rse: str
    file_list: str
    n_files: int
    selected_bytes: int
    target_bytes: int
    shortfall: bool
    sidecar: Path


def _as_bool(raw: str) -> bool:
    return raw.strip().lower() in {"1", "true", "yes"}


def job_list_paths(directory: Path) -> list[Path]:
    """``job_0.csv``, ``job_1.csv``, ... in index order."""
    numbered: list[tuple[int, Path]] = []
    for path in directory.glob("job_*.csv"):
        suffix = path.stem.removeprefix("job_")
        if suffix.isdigit():
            numbered.append((int(suffix), path))
    return [path for _, path in sorted(numbered)]


def _sidecar_ok(path: Path) -> bool:
    if not path.is_file():
        return False
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
    if header is None:
        return False
    return tuple(name.strip() for name in header) == SIDECAR_COLUMNS


def load_links(filelists_dir: str | Path) -> dict[tuple[str, str], Link]:
    campaign = Path(filelists_dir)
    if not campaign.is_dir():
        raise CampaignError(f"filelists_dir not found: {campaign}")
    links_path = campaign / "links.csv"
    if not links_path.is_file():
        raise CampaignError(f"links.csv not found: {links_path}")

    with links_path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise CampaignError("links.csv has no header")
        missing = [col for col in LINKS_COLUMNS if col not in reader.fieldnames]
        if missing:
            raise CampaignError(f"links.csv missing columns: {', '.join(missing)}")

        links: dict[tuple[str, str], Link] = {}
        for row in reader:
            source = row["source"].strip()
            dest = row["dest"].strip()
            file_list = row["file_list"].strip()
            sidecar = (campaign / file_list).resolve()
            links[(source, dest)] = Link(
                source=source,
                dest=dest,
                rate_gbps=float(row["rate_gbps"]),
                rse=row["rse"].strip(),
                file_list=file_list,
                n_files=int(row["n_files"]),
                selected_bytes=int(row["selected_bytes"]),
                target_bytes=int(row["target_bytes"]),
                shortfall=_as_bool(row["shortfall"]),
                sidecar=sidecar,
            )
    return links


def sidecar_exists(link: Link) -> bool:
    path = link.sidecar
    if path.is_dir():
        jobs = job_list_paths(path)
        return bool(jobs) and all(_sidecar_ok(job) for job in jobs)
    return _sidecar_ok(path)


def load_sidecar_rows(path: str | Path) -> list[SidecarRow]:
    sidecar = Path(path)
    if sidecar.is_dir():
        jobs = job_list_paths(sidecar)
        if not jobs:
            raise CampaignError(f"prepared file list has no job_N.csv: {sidecar}")
        rows: list[SidecarRow] = []
        for job in jobs:
            rows.extend(_read_sidecar_file(job))
        if not rows:
            raise CampaignError(f"prepared file list has no files: {sidecar}")
        return rows
    return _read_sidecar_file(sidecar)


def _read_sidecar_file(sidecar: Path) -> list[SidecarRow]:
    if not sidecar.is_file():
        raise CampaignError(f"file list not found: {sidecar}")
    with sidecar.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        names = [name.strip() for name in (reader.fieldnames or [])]
        if "lfn" in names:
            lfn_key = "lfn"
        elif "file" in names:
            lfn_key = "file"
        else:
            raise CampaignError(f"sidecar needs lfn or file: {sidecar}")
        if "bytes" in names:
            bytes_key = "bytes"
        elif "size" in names:
            bytes_key = "size"
        else:
            bytes_key = None
        rows: list[SidecarRow] = []
        for row in reader:
            lfn = (row.get(lfn_key) or "").strip()
            if not lfn:
                continue
            raw_size = (row.get(bytes_key) or "").strip() if bytes_key else ""
            size = int(raw_size) if raw_size else None
            rse = (row.get("rse") or "").strip() or None
            rows.append(SidecarRow(lfn=lfn, size_bytes=size, rse=rse))
    if not rows:
        raise CampaignError(f"sidecar has no files: {sidecar}")
    return rows
