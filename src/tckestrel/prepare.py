"""Build per-job LFN lists for a campaign matrix.

``plan.target_rate_gbps`` sizes the jobs. ``X = R / target_rate_gbps`` when
that rate is positive. ``0`` writes one list per full 100 GB and does not
set a per-job rate. Plan and resolve read these lists.
"""

from __future__ import annotations

import csv
import json
import logging
import os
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

log = logging.getLogger(__name__)

JOB_RATE_GBPS = DEFAULT_TARGET_RATE_GBPS
BYTES_PER_JOB = SLICE_BYTES


class PrepareError(ValueError):
    """File lists could not be prepared."""


def log_step(message: str) -> None:
    """Log one prepare step so a long query still shows it."""
    log.info("%s", message)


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


def find_project_root(start: Path) -> Path | None:
    """Nearest directory at or above ``start`` that contains ``pyproject.toml``."""
    current = start.resolve()
    if current.is_file():
        current = current.parent
    for directory in (current, *current.parents):
        if (directory / "pyproject.toml").is_file():
            return directory
    return None


def load_secrets_dir(directory: Path) -> None:
    """Load ``tckestrel.env`` and the proxy in ``directory``.

    A variable that is already set is left alone. ``secrets/x509up`` fills
    ``X509_USER_PROXY`` when that variable is unset and the file exists.
    ``secrets/tokens`` fills ``_condor_SEC_TOKEN_DIRECTORY`` when that
    variable is unset and the directory contains a token file. An empty
    directory is left unused so Condor's own token directory still applies.
    """
    env_file = directory / "tckestrel.env"
    if env_file.is_file():
        load_env_file(env_file)
    proxy = directory / "x509up"
    if not os.environ.get("X509_USER_PROXY") and proxy.is_file():
        os.environ["X509_USER_PROXY"] = str(proxy)
    tokens = directory / "tokens"
    if (
        not os.environ.get("_condor_SEC_TOKEN_DIRECTORY")
        and tokens.is_dir()
        and any(path.is_file() for path in tokens.iterdir())
    ):
        os.environ["_condor_SEC_TOKEN_DIRECTORY"] = str(tokens)


def load_project_secrets(start: Path) -> None:
    """Load ``secrets/`` from the project that contains ``start``."""
    root = find_project_root(start)
    if root is None:
        return
    directory = root / "secrets"
    if directory.is_dir():
        load_secrets_dir(directory)


def load_default_env(config_path: Path) -> None:
    load_project_secrets(Path.cwd())
    load_project_secrets(config_path)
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


def short_cells(
    filelists_dir: Path,
    cells: list[tuple[str, str, float]],
    *,
    bytes_per_job: int = BYTES_PER_JOB,
    target_rate_gbps: float = JOB_RATE_GBPS,
) -> list[tuple[str, str, float]]:
    """Cells whose complete lists are still below ``X``."""
    short: list[tuple[str, str, float]] = []
    for source, dest, rate in cells:
        directory = filelists_dir / "filelists" / f"{source}__{dest}"
        have = _complete_lists(
            directory,
            bytes_per_job,
            limit=1 if target_rate_gbps == 0 else None,
        )
        if target_rate_gbps == 0:
            if have == 0:
                short.append((source, dest, rate))
            continue
        if have < job_count(rate, target_rate_gbps):
            short.append((source, dest, rate))
    return short


def prepare_missing(
    filelists_dir: Path,
    cells: list[tuple[str, str, float]],
    catalog: object,
    *,
    bytes_per_job: int = BYTES_PER_JOB,
    target_rate_gbps: float = JOB_RATE_GBPS,
) -> None:
    """Write lists a cell is still short of. Existing ``job_N.csv`` files stay.

    Enough lists already on disk are recorded in ``links.csv``. A cell that
    cannot be filled writes none of its new lists, returns those files to the
    catalog, and raises ``PrepareError`` after the other cells have been written.
    """
    if bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    if target_rate_gbps < 0:
        raise PrepareError("plan.target_rate_gbps must be >= 0")
    used = _used_lfns(filelists_dir)
    streams: dict[str, Iterator[FileRecord]] = {}
    rses: dict[str, str] = {}
    failures: list[str] = []
    try:
        for source, dest, rate in cells:
            try:
                _prepare_one(
                    filelists_dir,
                    source,
                    dest,
                    rate,
                    catalog,
                    streams,
                    rses,
                    used,
                    bytes_per_job,
                    target_rate_gbps,
                )
            except PrepareError as exc:
                failures.append(str(exc))
    finally:
        for stream in streams.values():
            _close_stream(stream)
    if failures:
        raise PrepareError(failures[0])


def record_complete_links(
    filelists_dir: Path,
    cells: list[tuple[str, str, float]],
    *,
    bytes_per_job: int = BYTES_PER_JOB,
    target_rate_gbps: float = JOB_RATE_GBPS,
) -> None:
    """Write ``links.csv`` rows for cells whose lists are already complete."""
    failures: list[str] = []
    for source, dest, rate in cells:
        try:
            _record_complete(
                filelists_dir,
                source,
                dest,
                rate,
                bytes_per_job,
                target_rate_gbps,
            )
        except PrepareError as exc:
            failures.append(str(exc))
    if failures:
        raise PrepareError(failures[0])


def _prepare_one(
    filelists_dir: Path,
    source: str,
    dest: str,
    rate: float,
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    used: set[str],
    bytes_per_job: int,
    target_rate_gbps: float,
) -> None:
    directory = filelists_dir / "filelists" / f"{source}__{dest}"
    if _record_complete(
        filelists_dir,
        source,
        dest,
        rate,
        bytes_per_job,
        target_rate_gbps,
    ):
        return
    if target_rate_gbps == 0:
        wanted = None
    else:
        wanted = job_count(rate, target_rate_gbps)
    if source not in rses:
        rses[source] = catalog.disk_rse(source)  # type: ignore[attr-defined]
        streams[source] = catalog.iter_files(rses[source])  # type: ignore[attr-defined]
    fresh: list[list[FileRecord]] = []
    try:
        if wanted is None:
            while True:
                chosen, ended = _take_unused(streams[source], bytes_per_job, used)
                if ended:
                    break
                fresh.append(chosen)
            if not fresh:
                raise PrepareError(f"{source},{dest} prepared no 100 GB job lists")
        else:
            existing = _complete_lists(directory, bytes_per_job)
            need = wanted - existing
            for _ in range(need):
                chosen, ended = _take_unused(streams[source], bytes_per_job, used)
                if ended:
                    raise PrepareError(
                        f"{source},{dest} needs {need} more job lists and the catalog ran out"
                    )
                fresh.append(chosen)
    except PrepareError:
        _release(fresh, used)
        _reopen_stream(catalog, streams, rses, source)
        raise
    selected = sum(record.size_bytes for files in fresh for record in files)
    log_step(
        f"writing {len(fresh)} job lists for {source} -> {dest} "
        f"({selected} bytes) under {directory}"
    )
    start = _next_job_index(directory)
    for offset, files in enumerate(fresh):
        _write_job(directory / f"job_{start + offset}.csv", files)
    if start == 0:
        n_files = sum(len(files) for files in fresh)
        _upsert_link(
            filelists_dir,
            source,
            dest,
            rate,
            rses[source],
            bytes_per_job,
            n_jobs=len(fresh),
            n_files=n_files,
            selected_bytes=selected,
        )
    else:
        _upsert_link(
            filelists_dir,
            source,
            dest,
            rate,
            rses[source],
            bytes_per_job,
        )
    log_step(f"wrote {len(fresh)} job lists for {source} -> {dest}")


def _record_complete(
    filelists_dir: Path,
    source: str,
    dest: str,
    rate: float,
    bytes_per_job: int,
    target_rate_gbps: float,
) -> bool:
    """Record a cell whose lists are already complete. Return whether it was."""
    directory = filelists_dir / "filelists" / f"{source}__{dest}"
    existing = _complete_lists(
        directory,
        bytes_per_job,
        limit=1 if target_rate_gbps == 0 else None,
    )
    if target_rate_gbps == 0:
        done = existing > 0
    else:
        done = existing >= job_count(rate, target_rate_gbps)
    if not done:
        return False
    _upsert_link(
        filelists_dir,
        source,
        dest,
        rate,
        _rse_on_disk(directory),
        bytes_per_job,
    )
    return True


def _rse_on_disk(directory: Path) -> str:
    for path in _job_paths(directory):
        with path.open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                rse = (row.get("rse") or "").strip()
                if rse:
                    return rse
    raise PrepareError(f"{directory.name} has no rse")


def _release(fresh: list[list[FileRecord]], used: set[str]) -> None:
    for files in fresh:
        for record in files:
            used.discard(record.lfn)


def _reopen_stream(
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    source: str,
) -> None:
    if source not in streams:
        return
    _close_stream(streams[source])
    streams[source] = catalog.iter_files(rses[source])  # type: ignore[attr-defined]


def _close_stream(stream: Iterator[FileRecord]) -> None:
    close = getattr(stream, "close", None)
    if close is not None:
        close()


def _complete_lists(
    directory: Path, bytes_per_job: int, *, limit: int | None = None
) -> int:
    count = 0
    for path in _job_paths(directory):
        if _list_bytes(path) >= bytes_per_job:
            count += 1
            if limit is not None and count >= limit:
                return count
    return count


def _next_job_index(directory: Path) -> int:
    indexes = [index for index, _ in _numbered_jobs(directory)]
    if not indexes:
        return 0
    return max(indexes) + 1


def _job_paths(directory: Path) -> list[Path]:
    return [path for _, path in _numbered_jobs(directory)]


def _numbered_jobs(directory: Path) -> list[tuple[int, Path]]:
    if not directory.is_dir():
        return []
    numbered: list[tuple[int, Path]] = []
    for path in directory.glob("job_*.csv"):
        suffix = path.stem.removeprefix("job_")
        if suffix.isdigit():
            numbered.append((int(suffix), path))
    return sorted(numbered)


def _list_bytes(path: Path) -> int:
    total = 0
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            raw = (row.get("bytes") or "").strip()
            if raw:
                total += int(raw)
    return total


def _used_lfns(filelists_dir: Path) -> set[str]:
    used: set[str] = set()
    root = filelists_dir / "filelists"
    if not root.is_dir():
        return used
    for path in root.glob("*/job_*.csv"):
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                lfn = (row.get("lfn") or "").strip()
                if lfn:
                    used.add(lfn)
    return used


def _take_unused(
    stream: Iterator[FileRecord], bytes_per_job: int, used: set[str]
) -> tuple[list[FileRecord], bool]:
    chosen: list[FileRecord] = []
    total = 0
    while total < bytes_per_job:
        try:
            record = next(stream)
        except StopIteration:
            return chosen, True
        if record.lfn in used:
            continue
        chosen.append(record)
        total += record.size_bytes
    for record in chosen:
        used.add(record.lfn)
    return chosen, False


def _write_job(path: Path, files: list[FileRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".csv.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("lfn", "bytes", "rse"))
        for record in files:
            writer.writerow((record.lfn, record.size_bytes, record.rse))
    temporary.replace(path)


def _upsert_link(
    filelists_dir: Path,
    source: str,
    dest: str,
    rate: float,
    rse: str,
    bytes_per_job: int,
    *,
    n_jobs: int | None = None,
    n_files: int | None = None,
    selected_bytes: int | None = None,
) -> None:
    directory = filelists_dir / "filelists" / f"{source}__{dest}"
    if n_jobs is None or n_files is None or selected_bytes is None:
        jobs = _job_paths(directory)
        n_jobs = len(jobs)
        n_files = 0
        selected_bytes = 0
        for path in jobs:
            with path.open(encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                for row in reader:
                    n_files += 1
                    raw = (row.get("bytes") or "").strip()
                    if raw:
                        selected_bytes += int(raw)
    row = {
        "source": source,
        "dest": dest,
        "rate_gbps": format(rate, ".12g"),
        "rse": rse,
        "n_jobs": str(n_jobs),
        "bytes_per_job": str(bytes_per_job),
        "selected_bytes": str(selected_bytes),
        "target_bytes": str(n_jobs * bytes_per_job),
        "shortfall": "false",
        "n_files": str(n_files),
        "file_list": f"filelists/{source}__{dest}",
    }
    links_path = filelists_dir / "links.csv"
    fields = (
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
    rows: list[dict[str, str]] = []
    if links_path.is_file():
        with links_path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for existing in reader:
                if existing.get("source") == source and existing.get("dest") == dest:
                    continue
                rows.append({key: existing.get(key, "") or "" for key in fields})
    rows.append(row)
    temporary = links_path.with_suffix(".csv.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(links_path)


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
