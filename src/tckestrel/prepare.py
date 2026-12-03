"""Build per-job LFN lists for a campaign matrix.

``plan.target_rate_gbps`` sizes the jobs. ``X = R / target_rate_gbps`` when
that rate is positive. ``0`` writes one list per full 100 GB and does not
set a per-job rate. Plan and resolve read these lists.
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

from tckestrel.config import (
    DEFAULT_TARGET_RATE_GBPS,
    SLICE_BYTES,
    ConfigError,
    load_config,
)
from tckestrel.matrix import MatrixError, load_cells
from tckestrel.plan import PlanError, jobs_for_rate
from tckestrel.replicas import FileRecord, ReplicaError

JOB_RATE_GBPS = DEFAULT_TARGET_RATE_GBPS
BYTES_PER_JOB = SLICE_BYTES


class PrepareError(ValueError):
    """File lists could not be prepared."""


def log_step(message: str) -> None:
    """Write one prepare step to stderr, flushed so a long query still shows it."""
    stamp = time.strftime("%H:%M:%S")
    print(f"{stamp}  {message}", file=sys.stderr, flush=True)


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


def job_count(rate_gbps: float, target_rate_gbps: float = JOB_RATE_GBPS) -> int:
    """``X = R / plan.target_rate_gbps``. ``R`` must be a positive integer multiple."""
    try:
        return jobs_for_rate(rate_gbps, target_rate_gbps)
    except PlanError as exc:
        raise PrepareError(str(exc)) from exc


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
    target_rate_gbps: float = JOB_RATE_GBPS,
) -> list[AssignedCell]:
    """Give every job on a source a disjoint list of at least ``bytes_per_job``.

    A positive ``target_rate_gbps`` sets ``X = R / target_rate_gbps``. ``0``
    keeps filling 100 GB lists from the shared source stream until one cannot
    be filled. Cells that share a source take those lists in matrix order.
    """
    if bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    if target_rate_gbps < 0:
        raise PrepareError("plan.target_rate_gbps must be >= 0")
    streams: dict[str, Iterator[FileRecord]] = {}
    rses: dict[str, str] = {}
    try:
        assigned = _fill_cells(
            cells,
            catalog,
            streams,
            rses,
            bytes_per_job,
            target_rate_gbps,
        )
    finally:
        for stream in streams.values():
            close = getattr(stream, "close", None)
            if close is not None:
                close()
    return assigned


def _take_job(
    stream: Iterator[FileRecord], bytes_per_job: int
) -> tuple[list[FileRecord], bool]:
    chosen: list[FileRecord] = []
    total = 0
    while total < bytes_per_job:
        try:
            record = next(stream)
        except StopIteration:
            return chosen, True
        chosen.append(record)
        total += record.size_bytes
    return chosen, False


def _fill_cells(
    cells: list[tuple[str, str, float]],
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    bytes_per_job: int,
    target_rate_gbps: float,
) -> list[AssignedCell]:
    assigned: list[AssignedCell] = []
    for source, dest, rate in cells:
        n_jobs = None if target_rate_gbps == 0 else job_count(rate, target_rate_gbps)
        if source not in rses:
            rses[source] = catalog.disk_rse(source)  # type: ignore[attr-defined]
            if n_jobs is None:
                log_step(
                    f"{source} -> {dest}: 100 GB lists from {rses[source]} "
                    "until one cannot be filled"
                )
            else:
                log_step(
                    f"{source} -> {dest}: {n_jobs} job(s), "
                    f"{n_jobs * bytes_per_job} bytes from {rses[source]}"
                )
            streams[source] = catalog.iter_files(rses[source])  # type: ignore[attr-defined]
        rse = rses[source]
        stream = streams[source]
        jobs: list[JobList] = []
        shortfall = False
        if n_jobs is None:
            while True:
                chosen, ended = _take_job(stream, bytes_per_job)
                if ended:
                    shortfall = not jobs
                    break
                jobs.append(JobList(chosen))
        else:
            for _ in range(n_jobs):
                chosen, ended = _take_job(stream, bytes_per_job)
                if ended:
                    shortfall = True
                jobs.append(JobList(chosen))
                if ended:
                    break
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


def write_prepare(
    output: Path,
    cells: list[AssignedCell],
    bytes_per_job: int,
    *,
    target_rate_gbps: float = JOB_RATE_GBPS,
) -> None:
    """Write ``links.csv``, per-job lists, and ``prepare_summary.json``."""
    output.mkdir(parents=True, exist_ok=True)
    for cell in cells:
        directory = output / _cell_dir(cell.source, cell.dest)
        directory.mkdir(parents=True, exist_ok=True)
        written: set[str] = set()
        for index, job in enumerate(cell.jobs):
            path = directory / f"job_{index}.csv"
            written.add(path.name)
            with path.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(("lfn", "bytes", "rse"))
                for record in job.files:
                    writer.writerow((record.lfn, record.size_bytes, record.rse))
        for stale in directory.glob("job_*.csv"):
            if stale.name not in written:
                stale.unlink()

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
                "n_files",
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
                    sum(len(job.files) for job in cell.jobs),
                    _cell_dir(cell.source, cell.dest),
                )
            )

    summary = {
        "job_rate_gbps": target_rate_gbps,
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
    from tckestrel.rucio_db import RucioDbError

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
        try:
            connection = connect_rucio()
        except RucioDbError as exc:
            raise PrepareError(str(exc)) from exc
        log_step("connected")
        catalog = OracleCatalog(connection, progress=log_step)
        own_connection = True
    try:
        log_step(f"selecting files, {bytes_per_job} bytes per job")
        try:
            assigned = assign_cells(
                [(cell.source, cell.dest, cell.rate_gbps) for cell in matrix],
                catalog,
                bytes_per_job=bytes_per_job,
                target_rate_gbps=config.plan.target_rate_gbps,
            )
        except (ReplicaError, RucioDbError) as exc:
            raise PrepareError(str(exc)) from exc
    finally:
        if own_connection:
            log_step("closing the database connection")
            connection.close()  # type: ignore[union-attr]
    result = PrepareResult(assigned)
    if result.ok:
        log_step(f"writing file lists under {config.filelists_dir}")
        write_prepare(
            config.filelists_dir,
            assigned,
            bytes_per_job,
            target_rate_gbps=config.plan.target_rate_gbps,
        )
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
