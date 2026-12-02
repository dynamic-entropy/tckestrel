"""Build per-job LFN lists for a campaign matrix.

The matrix rate is the only throughput control. Each job holds 100 Mbps and
receives its own files, enough to read for a little over two hours.
"""

from __future__ import annotations

import csv
import json
import os
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from tckestrel.config import ConfigError, load_config
from tckestrel.matrix import MatrixError, load_cells

JOB_RATE_GBPS = 0.1
BYTES_PER_JOB = 100_000_000_000
ENV_KEYS = (
    "TCKESTREL_RUCIO_DB_USER",
    "TCKESTREL_RUCIO_DB_PASSWORD",
    "TCKESTREL_RUCIO_DB_DSN",
)


class PrepareError(ValueError):
    """File lists could not be prepared."""


def log_step(message: str) -> None:
    """Write one prepare step to stderr, flushed so a long query still shows it."""
    stamp = time.strftime("%H:%M:%S")
    print(f"{stamp}  {message}", file=sys.stderr, flush=True)


@dataclass(frozen=True)
class FileRecord:
    lfn: str
    size_bytes: int
    rse: str


@dataclass
class JobList:
    files: list[FileRecord]

    @property
    def selected_bytes(self) -> int:
        return sum(row.size_bytes for row in self.files)


@dataclass
class AssignedCell:
    source: str
    dest: str
    rate_gbps: float
    rse: str
    jobs: list[JobList]
    shortfall: bool

    @property
    def n_jobs(self) -> int:
        return len(self.jobs)

    @property
    def selected_bytes(self) -> int:
        return sum(job.selected_bytes for job in self.jobs)

    def target_bytes(self, bytes_per_job: int) -> int:
        return self.n_jobs * bytes_per_job


@dataclass(frozen=True)
class PrepareResult:
    cells: list[AssignedCell]

    @property
    def ok(self) -> bool:
        return bool(self.cells) and not any(cell.shortfall for cell in self.cells)


def job_count(rate_gbps: float) -> int:
    """Jobs for one link: ``100 Mbps * X = R``."""
    if rate_gbps <= 0:
        raise PrepareError(f"matrix rate must be > 0, got {rate_gbps}")
    count = rate_gbps / JOB_RATE_GBPS
    rounded = round(count)
    if rounded < 1 or abs(count - rounded) > 1e-6:
        raise PrepareError(
            f"matrix rate {rate_gbps} Gbps is not a multiple of {JOB_RATE_GBPS} Gbps"
        )
    return int(rounded)


_EXCLUDED_RSE_ROLES = frozenset({"test", "temp", "tape"})


def excluded_rse(name: str, rse_type: str = "", info: str = "") -> bool:
    """True when the name, ``rse_type``, or RSE info marks test, temp, or tape.

    A name matches when ``test``, ``temp``, or ``tape`` is one of its ``_`` parts,
    so ``T2_CH_CERN_Temp`` and ``T2_CH_CERN_Test`` are excluded. ``rse_type`` of
    ``TAPE`` and an info value of ``test``, ``temp``, or ``tape`` are excluded too.
    """
    tokens = {part.lower() for part in name.replace("-", "_").split("_") if part}
    if tokens & _EXCLUDED_RSE_ROLES:
        return True
    if rse_type.strip().lower() in _EXCLUDED_RSE_ROLES:
        return True
    if info.strip().lower() in _EXCLUDED_RSE_ROLES:
        return True
    return False


def choose_disk_rse(site: str, rses: list[str]) -> str:
    """The site's one production disk RSE.

    After test, temp, and tape are removed, one RSE remains. Its name is the
    CMS site (``T2_CH_CERN``) or ``<site>_Disk`` (``T1_US_FNAL_Disk``). A site
    does not have both.
    """
    usable = [rse for rse in rses if not excluded_rse(rse)]
    if len(usable) == 1:
        return usable[0]
    if not usable:
        raise PrepareError(f"no read-available disk RSE for {site}")
    names = ", ".join(sorted(usable))
    raise PrepareError(f"multiple disk RSEs for {site}: {names}")


def load_env_file(path: Path) -> None:
    """Set missing process environment variables from a ``KEY=value`` file.

    A variable that is already set is left alone. ``export`` prefixes, blank
    lines, and ``#`` comments are ignored.
    """
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, sep, value = line.partition("=")
        if not sep:
            continue
        key = key.strip()
        if not key or key in os.environ:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        os.environ[key] = value


def find_env_file(start: Path) -> Path | None:
    """Walk parents of ``start`` for a ``.env`` file."""
    current = start.resolve()
    if current.is_file():
        current = current.parent
    for directory in (current, *current.parents):
        candidate = directory / ".env"
        if candidate.is_file():
            return candidate
    return None


def load_default_env(config_path: Path) -> None:
    found = find_env_file(Path.cwd()) or find_env_file(config_path)
    if found is not None:
        load_env_file(found)


def assign_cells(
    cells: list[tuple[str, str, float]],
    catalog: object,
    *,
    bytes_per_job: int = BYTES_PER_JOB,
) -> list[AssignedCell]:
    """Give every job on a source a disjoint list of at least ``bytes_per_job``."""
    if bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    streams: dict[str, Iterator[FileRecord]] = {}
    rses: dict[str, str] = {}
    try:
        assigned = _fill_cells(cells, catalog, streams, rses, bytes_per_job)
    finally:
        for stream in streams.values():
            close = getattr(stream, "close", None)
            if close is not None:
                close()
    return assigned


def _fill_cells(
    cells: list[tuple[str, str, float]],
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    bytes_per_job: int,
) -> list[AssignedCell]:
    assigned: list[AssignedCell] = []
    for source, dest, rate in cells:
        n_jobs = job_count(rate)
        if source not in rses:
            rses[source] = catalog.disk_rse(source)  # type: ignore[attr-defined]
            log_step(
                f"{source} -> {dest}: {n_jobs} job(s), "
                f"{n_jobs * bytes_per_job} bytes from {rses[source]}"
            )
            streams[source] = catalog.iter_files(rses[source])  # type: ignore[attr-defined]
        rse = rses[source]
        stream = streams[source]
        jobs: list[JobList] = []
        shortfall = False
        for _ in range(n_jobs):
            chosen: list[FileRecord] = []
            total = 0
            while total < bytes_per_job:
                try:
                    record = next(stream)
                except StopIteration:
                    shortfall = True
                    break
                chosen.append(record)
                total += record.size_bytes
            jobs.append(JobList(chosen))
        assigned.append(
            AssignedCell(
                source=source,
                dest=dest,
                rate_gbps=rate,
                rse=rse,
                jobs=jobs,
                shortfall=shortfall,
            )
        )
    return assigned


def _cell_dir(source: str, dest: str) -> str:
    return f"filelists/{source}__{dest}"


def write_prepare(output: Path, cells: list[AssignedCell], bytes_per_job: int) -> None:
    """Write ``links.csv``, per-job lists, and ``prepare_summary.json``."""
    output.mkdir(parents=True, exist_ok=True)
    for cell in cells:
        directory = output / _cell_dir(cell.source, cell.dest)
        directory.mkdir(parents=True, exist_ok=True)
        for index, job in enumerate(cell.jobs):
            path = directory / f"job_{index}.csv"
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(("lfn", "bytes", "rse"))
                for record in job.files:
                    writer.writerow((record.lfn, record.size_bytes, record.rse))

    links = output / "links.csv"
    with links.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            (
                "source",
                "dest",
                "rate_gbps",
                "rse",
                "n_jobs",
                "bytes_per_job",
                "selected_bytes",
                "target_bytes",
                "shortfall",
                "file_list",
            )
        )
        for cell in cells:
            writer.writerow(
                (
                    cell.source,
                    cell.dest,
                    format(cell.rate_gbps, ".12g"),
                    cell.rse,
                    cell.n_jobs,
                    bytes_per_job,
                    cell.selected_bytes,
                    cell.target_bytes(bytes_per_job),
                    "true" if cell.shortfall else "false",
                    _cell_dir(cell.source, cell.dest),
                )
            )

    summary = {
        "job_rate_gbps": JOB_RATE_GBPS,
        "bytes_per_job": bytes_per_job,
        "cells": [
            {
                "source": cell.source,
                "dest": cell.dest,
                "rate_gbps": cell.rate_gbps,
                "rse": cell.rse,
                "n_jobs": cell.n_jobs,
                "bytes_per_job": bytes_per_job,
                "selected_bytes": cell.selected_bytes,
                "target_bytes": cell.target_bytes(bytes_per_job),
                "shortfall": cell.shortfall,
                "n_files": sum(len(job.files) for job in cell.jobs),
                "file_list": _cell_dir(cell.source, cell.dest),
            }
            for cell in cells
        ],
    }
    (output / "prepare_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n",
        encoding="utf-8",
    )


def prepare_campaign(
    config_path: str | Path,
    *,
    catalog: object | None = None,
    bytes_per_job: int = BYTES_PER_JOB,
) -> PrepareResult:
    """Load the campaign and write lists when every cell can be filled."""
    try:
        config = load_config(config_path)
    except ConfigError as exc:
        raise PrepareError(str(exc)) from exc
    if config.filelists_dir is None:
        raise PrepareError("filelists_dir is required to prepare file lists")
    try:
        matrix = load_cells(config.matrix)
    except MatrixError as exc:
        raise PrepareError(str(exc)) from exc
    if not matrix:
        raise PrepareError("matrix has no links")
    log_step(
        f"loaded {config.campaign_id}: {len(matrix)} link(s), "
        f"lists go to {config.filelists_dir}"
    )

    own_connection = False
    if catalog is None:
        load_default_env(Path(config_path))
        from tckestrel.rucio_db import OracleCatalog, connect_rucio

        log_step("connecting to the Rucio database")
        connection = connect_rucio()
        log_step("connected")
        catalog = OracleCatalog(connection, progress=log_step)
        own_connection = True
    try:
        log_step(f"selecting files, {bytes_per_job} bytes per job")
        assigned = assign_cells(
            [(cell.source, cell.dest, cell.rate_gbps) for cell in matrix],
            catalog,
            bytes_per_job=bytes_per_job,
        )
    finally:
        if own_connection:
            log_step("closing the database connection")
            connection.close()  # type: ignore[union-attr]
    result = PrepareResult(assigned)
    if result.ok:
        log_step(f"writing file lists under {config.filelists_dir}")
        write_prepare(config.filelists_dir, assigned, bytes_per_job)
        log_step("wrote file lists")
    else:
        log_step("shortfall: not enough files, wrote nothing")
    return result


def format_prepare(result: PrepareResult, *, bytes_per_job: int = BYTES_PER_JOB) -> str:
    headers = (
        "source",
        "dest",
        "rate_gbps",
        "X",
        "rse",
        "selected_bytes",
        "target_bytes",
        "shortfall",
    )
    body = [
        [
            cell.source,
            cell.dest,
            format(cell.rate_gbps, ".12g"),
            str(cell.n_jobs),
            cell.rse,
            str(cell.selected_bytes),
            str(cell.target_bytes(bytes_per_job)),
            "true" if cell.shortfall else "false",
        ]
        for cell in result.cells
    ]
    widths = [len(header) for header in headers]
    for fields in body:
        for index, field in enumerate(fields):
            widths[index] = max(widths[index], len(field))
    lines = ["  ".join(header.ljust(widths[index]) for index, header in enumerate(headers))]
    for fields in body:
        lines.append("  ".join(field.ljust(widths[index]) for index, field in enumerate(fields)))
    return "\n".join(lines)
