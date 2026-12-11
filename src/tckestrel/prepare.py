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
import re
import subprocess
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from tckestrel.config import (
    DEFAULT_TARGET_RATE_GBPS,
    SLICE_BYTES,
    Config,
    ConfigError,
    RateSets,
)
from tckestrel.datasets import DatasetError, resolve_datasets, tier_regexp
from tckestrel.home import HomeError, remember_home
from tckestrel.matrix import Cell, MatrixError, load_cells
from tckestrel.plan import PlanError, assigned_rates, byte_targets, jobs_for_rate, split_rates
from tckestrel.replicas import FileRecord, ReplicaError
from tckestrel.rse_expression import RSESite
from tckestrel.rucio_db import RucioDbError

log = logging.getLogger(__name__)

JOB_RATE_GBPS = DEFAULT_TARGET_RATE_GBPS
BYTES_PER_JOB = SLICE_BYTES


class PrepareError(ValueError):
    """File lists could not be prepared."""

    def __init__(
        self,
        message: str,
        *,
        pairs: tuple[tuple[str, str], ...] = (),
    ) -> None:
        super().__init__(message)
        self.pairs = pairs


def log_step(message: str) -> None:
    """Log one prepare step so a long query still shows it."""
    log.info("%s", message)


def _read_disk(catalog: object, source: str, skipped: set[str]) -> str | None:
    """The site's disk RSE, or None when it has no read-available disk.

    The miss is one warning. Later cells of that source are not read.
    """
    if source in skipped:
        return None
    try:
        return catalog.disk_rse(source)  # type: ignore[attr-defined]
    except ReplicaError as exc:
        if not str(exc).startswith("no read-available disk RSE for "):
            raise
        skipped.add(source)
        log.warning(
            "no read-available disk RSE for %s; not reading from there",
            source,
        )
        return None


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
    datasets: tuple[str, ...] = ()
    # Per-index byte targets. Empty means the caller still passes one size.
    targets: tuple[int, ...] = ()

    @property
    def n_jobs(self) -> int:
        return len(self.jobs)

    @property
    def selected_bytes(self) -> int:
        return sum(job.selected_bytes for job in self.jobs)

    def target_bytes(self, bytes_per_job: int | None = None) -> int:
        if self.targets:
            return sum(self.targets[: self.n_jobs])
        if bytes_per_job is None:
            raise PrepareError("bytes_per_job must be >= 1")
        return self.n_jobs * bytes_per_job

    def bytes_label(self, bytes_per_job: int | None = None) -> int:
        """Index 0's target. A mixed-rate cell does not repeat this size."""
        if self.targets:
            return self.targets[0]
        if bytes_per_job is None:
            raise PrepareError("bytes_per_job must be >= 1")
        return bytes_per_job


@dataclass(frozen=True)
class PrepareResult:
    cells: list[AssignedCell]

    @property
    def ok(self) -> bool:
        return bool(self.cells) and not any(cell.shortfall for cell in self.cells)


def job_count(
    rate_gbps: float,
    target_rate_gbps: float = JOB_RATE_GBPS,
    *,
    rate_sets: RateSets | None = None,
) -> int:
    """How many jobs a cell needs.

    ``rate_sets`` splits the cell across those bands. Otherwise
    ``X = R / target_rate_gbps`` and ``R`` must be a positive integer multiple.
    """
    try:
        if rate_sets is not None:
            return len(split_rates(rate_gbps, rate_sets.for_rate(rate_gbps)))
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


ENV_FILE_NAME = "tckestrel.env"


def resolve_env_file() -> Path | None:
    """``TCKESTREL_ENV`` when it is set, otherwise ``tckestrel.env`` in the home.

    A set ``TCKESTREL_ENV`` that is not a file is an error. A missing file in
    the home is left unset.
    """
    raw = os.environ.get("TCKESTREL_ENV", "").strip()
    if raw:
        path = Path(os.path.expanduser(raw))
        if not path.is_file():
            raise PrepareError(f"TCKESTREL_ENV is not a file: {path}")
        return path
    try:
        home = remember_home()
    except HomeError as exc:
        raise PrepareError(str(exc)) from exc
    candidate = home / ENV_FILE_NAME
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


def discover_user_proxy() -> None:
    """Set ``X509_USER_PROXY`` from ``voms-proxy-info --path`` when it is unset.

    A value already in the environment is left alone. A missing command or a
    path that is not a file leaves the variable unset.
    """
    if os.environ.get("X509_USER_PROXY"):
        return
    try:
        completed = subprocess.run(
            ["voms-proxy-info", "--path"],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return
    if completed.returncode != 0:
        return
    path = completed.stdout.strip()
    if path and Path(path).is_file():
        os.environ["X509_USER_PROXY"] = path


def load_project_secrets() -> None:
    """Load ``TCKESTREL_ENV`` or ``$TCKESTREL_HOME/tckestrel.env``, then the proxy.

    A variable that is already set is left alone. The storage proxy is only
    ``X509_USER_PROXY``. When that is unset, ``voms-proxy-info --path`` fills it.
    """
    path = resolve_env_file()
    if path is not None:
        load_env_file(path)
    discover_user_proxy()


def load_default_env(config_path: Path) -> None:
    del config_path
    load_project_secrets()


def load_selection(
    config: Config,
    rows: list[tuple[str, str, float]],
    universe: list[tuple[str, str, float]] | list[Cell] | None = None,
) -> dict[tuple[str, str], tuple[str, ...]]:
    """Resolve ``prepare.datasets`` against the Rucio database.

    An empty dict means the campaign has no dataset rules. ``universe`` is
    the matrix the expressions are matched against. The running loop passes
    the adopted snapshot. ``rows`` are the pairs this call returns.
    """
    if not config.prepare.datasets:
        return {}
    load_default_env(config.source_path or Path(config.matrix))
    from tckestrel.rucio_db import OracleCatalog, connect_rucio

    log_step("connecting to the Rucio database for dataset rules")
    try:
        connection = connect_rucio()
    except RucioDbError as exc:
        raise PrepareError(str(exc)) from exc
    try:
        catalog = OracleCatalog(connection, progress=log_step)
        try:
            return selection_for(config, catalog, rows, universe=universe)
        except RucioDbError as exc:
            raise PrepareError(str(exc)) from exc
    finally:
        connection.close()


def expand_dataset_selection(
    cells: list[Cell] | list[tuple[str, str, float]],
    selection: dict[tuple[str, str], tuple[str, ...]],
) -> dict[tuple[str, str], tuple[str, ...]]:
    """Turn a missing-rules ``{}`` into unrestricted ``()`` tiers per pair."""
    if selection:
        return selection
    pairs: list[tuple[str, str]] = []
    for cell in cells:
        if isinstance(cell, Cell):
            pairs.append((cell.source, cell.dest))
        else:
            pairs.append((cell[0], cell[1]))
    return dict.fromkeys(pairs, ())


def _pair_sites(
    cells: list[Cell] | list[tuple[str, str, float]],
) -> tuple[list[tuple[str, str]], list[str], list[str]]:
    pairs: list[tuple[str, str]] = []
    sources: list[str] = []
    dests: list[str] = []
    for cell in cells:
        if isinstance(cell, Cell):
            source, dest = cell.source, cell.dest
        else:
            source, dest = cell[0], cell[1]
        pairs.append((source, dest))
        if source not in sources:
            sources.append(source)
        if dest not in dests:
            dests.append(dest)
    return pairs, sources, dests


def selection_for(
    config: Config,
    catalog: object,
    cells: list[Cell] | list[tuple[str, str, float]],
    universe: list[Cell] | list[tuple[str, str, float]] | None = None,
) -> dict[tuple[str, str], tuple[str, ...]]:
    """Tiers for each pair. Empty when the campaign has no dataset rules.

    Expressions match ``universe`` when it is set, and the returned map
    covers ``cells``. The running loop passes the adopted matrix as the
    universe and the cells it is about to submit as ``cells``.
    """
    if not config.prepare.datasets:
        return {}
    pairs, sources, dests = _pair_sites(cells)
    if universe is not None:
        _, sources, dests = _pair_sites(universe)
    try:
        return resolve_datasets(
            config.prepare.datasets,
            pairs,
            _load_sites(catalog, sources),
            _load_sites(catalog, dests),
        )
    except DatasetError as exc:
        raise PrepareError(str(exc)) from exc


def guard_dataset_lists(
    lists: Path, selection: dict[tuple[str, str], tuple[str, ...]]
) -> None:
    """Stop when lists on disk disagree with the rules.

    A missing ``links.csv`` row is an unfinished write. Those files stay when
    every LFN matches the current tier selection, and the next prepare records
    the row. A row that names a different tier still stops, as do unrecorded
    files that do not match.
    """
    if not selection:
        return
    mismatched: list[tuple[str, str]] = []
    details: list[str] = []
    for (source, dest), types in selection.items():
        directory = lists / f"{source}__{dest}"
        if not _job_paths(directory):
            continue
        recorded = _recorded_datasets(lists, source, dest)
        current = ",".join(types)
        if recorded is None:
            if _unrecorded_lists_match(directory, types):
                continue
            mismatched.append((source, dest))
            details.append(
                f"{source},{dest} lists on disk have no datasets row and "
                f"their files are not {_datasets_label(current)}. "
                f"Remove {source}__{dest} and prepare again."
            )
            continue
        if recorded == current:
            continue
        mismatched.append((source, dest))
        details.append(
            f"{source},{dest} lists on disk were prepared as "
            f"{_datasets_label(recorded)}. The rules now select "
            f"{_datasets_label(current)}. Remove {source}__{dest} "
            f"and prepare again."
        )
    if mismatched:
        raise PrepareError(" ".join(details), pairs=tuple(mismatched))


def dataset_column_matches(
    lists: Path, source: str, dest: str, types: tuple[str, ...]
) -> bool:
    """Whether ``links.csv`` names these data tiers.

    A missing row is not a conflict. A column that names a different list is.
    """
    recorded = _recorded_datasets(lists, source, dest)
    if recorded is None:
        return True
    return recorded == ",".join(types)


def drop_job_lists(
    lists: Path, pairs: tuple[tuple[str, str], ...] | list[tuple[str, str]]
) -> None:
    """Unlink ``job_N.csv`` for pairs whose data tiers no longer match.

    ``links.csv`` stays. The next prepare writes the new lists and the column.
    """
    for source, dest in pairs:
        directory = lists / f"{source}__{dest}"
        if not directory.is_dir():
            continue
        for path in list(directory.glob("job_*.csv")) + list(directory.glob("*.csv.tmp")):
            path.unlink()


def _load_sites(catalog: object, names: list[str]) -> list[RSESite]:
    sites: list[RSESite] = []
    for name in names:
        rse = ""
        attributes: dict[str, str] = {}
        try:
            rse = catalog.disk_rse(name)  # type: ignore[attr-defined]
        except (ReplicaError, PrepareError):
            rse = ""
        else:
            getter = getattr(catalog, "rse_attributes", None)
            if getter is not None and rse:
                attributes = {str(key): str(value) for key, value in getter(rse).items()}
        sites.append(RSESite(name=name, rse=rse, attributes=attributes))
    return sites


def _datasets_arg(
    datasets: dict[tuple[str, str], tuple[str, ...]] | None,
    source: str,
    dest: str,
) -> str | None:
    """``None`` keeps the datasets column already on disk."""
    if not datasets:
        return None
    return ",".join(datasets.get((source, dest), ()))


def _datasets_label(text: str) -> str:
    return text or "every available file"


def _row_lfn(row: Mapping[str, str | None]) -> str:
    """LFN from a job row."""
    return (row.get("lfn") or row.get("file") or "").strip()


def _unrecorded_lists_match(directory: Path, types: tuple[str, ...]) -> bool:
    """Whether every LFN already on disk fits this tier selection."""
    pattern = tier_regexp(types)
    if pattern is None:
        return True
    compiled = re.compile(pattern)
    for path in _job_paths(directory):
        with path.open(encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                lfn = _row_lfn(row)
                if lfn and compiled.search(lfn) is None:
                    return False
    return True


def _recorded_datasets(lists: Path, source: str, dest: str) -> str | None:
    path = lists / "links.csv"
    if not path.is_file():
        return None
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if (row.get("source") or "").strip() != source:
                continue
            if (row.get("dest") or "").strip() != dest:
                continue
            return (row.get("datasets") or "").strip()
    return None


def _fill_size(bytes_per_job: int | None) -> int:
    """Uncapped list size. An explicit override wins; otherwise one 100 GB list."""
    if bytes_per_job is None:
        return SLICE_BYTES
    if bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    return bytes_per_job


def _job_targets(
    rate_gbps: float,
    *,
    duration_s: int | None,
    target_rate_gbps: float,
    rate_sets: RateSets | None,
    bytes_per_job: int | None,
) -> list[int] | None:
    """Byte target for each paced index. ``None`` means keep filling uncapped lists.

    An explicit ``bytes_per_job`` is one size for every index. Otherwise each
    index uses the rate ``rate_sets`` (or ``target_rate_gbps``) assigned to it
    and that index's duration.
    """
    if target_rate_gbps == 0 and rate_sets is None:
        return None
    try:
        rates = assigned_rates(
            rate_gbps,
            target_rate_gbps=target_rate_gbps,
            rate_sets=rate_sets,
        )
    except PlanError as exc:
        raise PrepareError(str(exc)) from exc
    if rates is None:
        return None
    if bytes_per_job is not None:
        if bytes_per_job < 1:
            raise PrepareError("bytes_per_job must be >= 1")
        return [bytes_per_job] * len(rates)
    if duration_s is None:
        raise PrepareError("plan.duration_s is required to size job lists")
    try:
        return list(byte_targets(duration_s, rates))
    except PlanError as exc:
        raise PrepareError(str(exc)) from exc


def assign_cells(
    cells: list[tuple[str, str, float]],
    catalog: object,
    *,
    bytes_per_job: int | None = None,
    duration_s: int | None = None,
    target_rate_gbps: float = JOB_RATE_GBPS,
    datasets: dict[tuple[str, str], tuple[str, ...]] | None = None,
    held: dict[str, set[str]] | None = None,
    rate_sets: RateSets | None = None,
    unread: set[str] | None = None,
) -> list[AssignedCell]:
    """Give every job on a source a disjoint list.

    A positive rate sizes each index from the rate assigned to that index and
    ``duration_s``. ``bytes_per_job`` overrides that size for every index.
    A rate of ``0`` keeps filling 100 GB lists until one cannot be filled.
    Cells that share a source take those lists in matrix order. ``held`` LFNs
    are already with a job in the queue and are not assigned.
    """
    if bytes_per_job is not None and bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    if target_rate_gbps < 0:
        raise PrepareError("plan.target_rate_gbps must be >= 0")
    streams: dict[str, Iterator[FileRecord]] = {}
    rses: dict[str, str] = {}
    skipped = set() if unread is None else unread
    try:
        assigned = _fill_cells(
            cells,
            catalog,
            streams,
            rses,
            bytes_per_job,
            duration_s,
            target_rate_gbps,
            datasets or {},
            held or {},
            rate_sets,
            skipped,
        )
    finally:
        for stream in streams.values():
            close = getattr(stream, "close", None)
            if close is not None:
                close()
    return assigned


def _take_job(
    stream: Iterator[FileRecord],
    bytes_per_job: int,
    used: set[str],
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
        used.add(record.lfn)
        chosen.append(record)
        total += record.size_bytes
    return chosen, False


def _fill_cells(
    cells: list[tuple[str, str, float]],
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    bytes_per_job: int | None,
    duration_s: int | None,
    target_rate_gbps: float,
    datasets: dict[tuple[str, str], tuple[str, ...]],
    held: dict[str, set[str]],
    rate_sets: RateSets | None = None,
    skipped: set[str] | None = None,
) -> list[AssignedCell]:
    assigned: list[AssignedCell] = []
    unread = set() if skipped is None else skipped
    # Destinations of one source share a reservation. A replica on another disk is a different read.
    # ``held`` is files a queued job was submitted with. They stay reserved.
    used: dict[str, set[str]] = {
        source: set(lfns) for source, lfns in held.items()
    }
    for source, dest, rate in cells:
        reserved = used.setdefault(source, set())
        tiers = datasets.get((source, dest), ())
        targets = _job_targets(
            rate,
            duration_s=duration_s,
            target_rate_gbps=target_rate_gbps,
            rate_sets=rate_sets,
            bytes_per_job=bytes_per_job,
        )
        key = _stream_key(source, tiers)
        if source in unread:
            continue
        if key not in rses:
            chosen = _read_disk(catalog, source, unread)
            if chosen is None:
                continue
            rses[key] = chosen
            kind = ",".join(tiers) if tiers else "every available file"
            if targets is None:
                log_step(
                    f"{source} -> {dest}: {_fill_size(bytes_per_job)} byte lists of "
                    f"{kind} from {rses[key]} until one cannot be filled"
                )
            else:
                log_step(
                    f"{source} -> {dest}: {len(targets)} job(s) of {kind}, "
                    f"{sum(targets)} bytes from {rses[key]}"
                )
            streams[key] = _open_stream(catalog, rses[key], tiers)
        rse = rses[key]
        stream = streams[key]
        jobs: list[JobList] = []
        shortfall = False
        if targets is None:
            fill = _fill_size(bytes_per_job)
            while True:
                chosen, ended = _take_job(stream, fill, reserved)
                if ended:
                    for record in chosen:
                        reserved.discard(record.lfn)
                    shortfall = not jobs
                    break
                jobs.append(JobList(chosen))
            stored = tuple([fill] * len(jobs))
        else:
            for need in targets:
                chosen, ended = _take_job(stream, need, reserved)
                if ended:
                    shortfall = True
                jobs.append(JobList(chosen))
                if ended:
                    break
            stored = tuple(targets)
        assigned.append(
            AssignedCell(
                source=source,
                dest=dest,
                rate_gbps=rate,
                rse=rse,
                jobs=jobs,
                shortfall=shortfall,
                datasets=tiers,
                targets=stored,
            )
        )
    return assigned


def _stream_key(source: str, tiers: tuple[str, ...]) -> str:
    return source + "\0" + ",".join(tiers)


def _open_stream(
    catalog: object, rse: str, tiers: tuple[str, ...]
) -> Iterator[FileRecord]:
    regexp = tier_regexp(tiers)
    if regexp is None:
        return catalog.iter_files(rse)  # type: ignore[attr-defined]
    return catalog.iter_files(rse, regexp)  # type: ignore[attr-defined]


def _cell_dir(source: str, dest: str) -> str:
    return f"{source}__{dest}"


_LINK_FIELDS = (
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
    "datasets",
)


def _retained_link_rows(
    path: Path, written: set[tuple[str, str]]
) -> list[dict[str, str]]:
    """Rows in ``links.csv`` for pairs this write does not replace."""
    if not path.is_file():
        return []
    kept: list[dict[str, str]] = []
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            source = (row.get("source") or "").strip()
            dest = (row.get("dest") or "").strip()
            if not source or not dest or (source, dest) in written:
                continue
            kept.append({key: row.get(key) or "" for key in _LINK_FIELDS})
    return kept


def _retained_summary_cells(
    path: Path, written: set[tuple[str, str]]
) -> list[dict[str, object]]:
    """Summary cells for pairs this write does not replace."""
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    kept: list[dict[str, object]] = []
    for cell in raw.get("cells", []):
        source = cell.get("source")
        dest = cell.get("dest")
        if not source or not dest or (source, dest) in written:
            continue
        kept.append(cell)
    return kept


def write_prepare(
    output: Path,
    cells: list[AssignedCell],
    bytes_per_job: int | None = None,
    *,
    target_rate_gbps: float = JOB_RATE_GBPS,
    retain_other_rows: bool = False,
) -> None:
    """Write ``links.csv``, per-job lists, and ``prepare_summary.json``.

    ``retain_other_rows`` keeps ``links.csv`` and summary rows for pairs
    that are not in ``cells``. A partial refresh uses that so a source it
    did not rewrite stays visible to the plan.
    """
    output.mkdir(parents=True, exist_ok=True)
    written_pairs = {(cell.source, cell.dest) for cell in cells}
    kept_links = (
        _retained_link_rows(output / "links.csv", written_pairs)
        if retain_other_rows
        else []
    )
    kept_summary = (
        _retained_summary_cells(output / "prepare_summary.json", written_pairs)
        if retain_other_rows
        else []
    )
    staged: list[tuple[Path, set[str]]] = []
    for cell in cells:
        directory = output / _cell_dir(cell.source, cell.dest)
        directory.mkdir(parents=True, exist_ok=True)
        written: set[str] = set()
        for index, job in enumerate(cell.jobs):
            path = directory / f"job_{index}.csv"
            written.add(path.name)
            _stage_job(path, job.files)
        for stale in directory.glob("job_*.csv"):
            if stale.name not in written:
                stale.unlink()
        staged.append((directory, written))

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
                "datasets",
            )
        )
        for cell in cells:
            label = cell.bytes_label(bytes_per_job)
            writer.writerow(
                (
                    cell.source,
                    cell.dest,
                    format(cell.rate_gbps, ".12g"),
                    cell.rse,
                    cell.n_jobs,
                    label,
                    cell.selected_bytes,
                    cell.target_bytes(bytes_per_job),
                    "true" if cell.shortfall else "false",
                    sum(len(job.files) for job in cell.jobs),
                    _cell_dir(cell.source, cell.dest),
                    ",".join(cell.datasets),
                )
            )
        for row in kept_links:
            writer.writerow(tuple(row[key] for key in _LINK_FIELDS))

    for directory, written in staged:
        for name in sorted(written):
            _publish_job(directory / name)

    summary_bytes = (
        bytes_per_job
        if bytes_per_job is not None
        else (cells[0].bytes_label() if cells and cells[0].targets else BYTES_PER_JOB)
    )
    summary = {
        "job_rate_gbps": target_rate_gbps,
        "bytes_per_job": summary_bytes,
        "cells": [
            {
                "source": cell.source,
                "dest": cell.dest,
                "rate_gbps": cell.rate_gbps,
                "rse": cell.rse,
                "n_jobs": cell.n_jobs,
                "bytes_per_job": cell.bytes_label(bytes_per_job),
                "selected_bytes": cell.selected_bytes,
                "target_bytes": cell.target_bytes(bytes_per_job),
                "shortfall": cell.shortfall,
                "n_files": sum(len(job.files) for job in cell.jobs),
                "file_list": _cell_dir(cell.source, cell.dest),
                "datasets": ",".join(cell.datasets),
            }
            for cell in cells
        ]
        + kept_summary,
    }
    (output / "prepare_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n",
        encoding="utf-8",
    )


def prepare_campaign(
    config_path: str | Path | None,
    *,
    catalog: object | None = None,
    bytes_per_job: int | None = None,
) -> PrepareResult:
    """Load the campaign and write lists when every cell can be filled."""
    from tckestrel.desired import DesiredError, open_campaign
    from tckestrel.home import HomeError, prepare_dir
    from tckestrel.rucio_db import RucioDbError

    try:
        config = open_campaign(None if config_path in (None, "") else str(config_path))
    except (ConfigError, DesiredError, HomeError) as exc:
        raise PrepareError(str(exc)) from exc
    lists = prepare_dir(config.home)
    try:
        matrix = load_cells(config.matrix)
    except MatrixError as exc:
        raise PrepareError(str(exc)) from exc
    if not matrix:
        raise PrepareError("matrix has no links")
    log_step(
        f"loaded {config.campaign_id}: {len(matrix)} link(s), "
        f"lists go to {lists}"
    )

    own_connection = False
    if catalog is None:
        load_default_env(config.source_path or Path(config.matrix))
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
        log_step(
            "selecting files"
            if bytes_per_job is None
            else f"selecting files, {bytes_per_job} bytes per job"
        )
        try:
            selection = expand_dataset_selection(
                matrix, selection_for(config, catalog, matrix)
            )
            guard_dataset_lists(lists, selection)
            assigned = assign_cells(
                [(cell.source, cell.dest, cell.rate_gbps) for cell in matrix],
                catalog,
                bytes_per_job=bytes_per_job,
                duration_s=config.plan.duration_s,
                target_rate_gbps=config.plan.target_rate_gbps,
                datasets=selection,
                rate_sets=config.plan.rate_sets,
            )
        except (ReplicaError, RucioDbError, DatasetError) as exc:
            raise PrepareError(str(exc)) from exc
    finally:
        if own_connection:
            log_step("closing the database connection")
            connection.close()  # type: ignore[union-attr]
    result = PrepareResult(assigned)
    if result.ok:
        log_step(f"writing file lists under {lists}")
        write_prepare(
            lists,
            assigned,
            bytes_per_job,
            target_rate_gbps=config.plan.target_rate_gbps,
        )
        log_step("wrote file lists")
    else:
        log_step("shortfall: not enough files, wrote nothing")
    return result


def short_cells(
    lists: Path,
    cells: list[tuple[str, str, float]],
    *,
    bytes_per_job: int | None = None,
    duration_s: int | None = None,
    target_rate_gbps: float = JOB_RATE_GBPS,
    rate_sets: RateSets | None = None,
) -> list[tuple[str, str, float]]:
    """Cells whose complete lists are still below ``X``."""
    short: list[tuple[str, str, float]] = []
    for source, dest, rate in cells:
        directory = lists / f"{source}__{dest}"
        targets = _job_targets(
            rate,
            duration_s=duration_s,
            target_rate_gbps=target_rate_gbps,
            rate_sets=rate_sets,
            bytes_per_job=bytes_per_job,
        )
        if targets is None:
            have = _complete_lists(
                directory, _fill_size(bytes_per_job), limit=1
            )
            if have == 0:
                short.append((source, dest, rate))
            continue
        if _short_indexes(directory, targets):
            short.append((source, dest, rate))
    return short


def prepare_missing(
    lists: Path,
    cells: list[tuple[str, str, float]],
    catalog: object,
    *,
    bytes_per_job: int | None = None,
    duration_s: int | None = None,
    target_rate_gbps: float = JOB_RATE_GBPS,
    datasets: dict[tuple[str, str], tuple[str, ...]] | None = None,
    held: dict[str, set[str]] | None = None,
    rate_sets: RateSets | None = None,
    unread: set[str] | None = None,
) -> None:
    """Write lists a cell is still short of. Existing ``job_N.csv`` files stay.

    Enough lists already on disk are recorded in ``links.csv``. A cell that
    cannot be filled writes none of its new lists, returns those files to the
    catalog, and raises ``PrepareError`` after the other cells have been written.
    A source with no read-available disk is logged once, added to ``unread``,
    and left unread. The other sources are still written.
    """
    if bytes_per_job is not None and bytes_per_job < 1:
        raise PrepareError("bytes_per_job must be >= 1")
    if target_rate_gbps < 0:
        raise PrepareError("plan.target_rate_gbps must be >= 0")
    chosen = datasets or {}
    if chosen:
        guard_dataset_lists(lists, chosen)
    used_by_source: dict[str, set[str]] = {}
    streams: dict[str, Iterator[FileRecord]] = {}
    rses: dict[str, str] = {}
    failures: list[str] = []
    skipped = set() if unread is None else unread
    try:
        for source, dest, rate in cells:
            if source not in used_by_source:
                used_by_source[source] = _used_lfns(lists, source)
                if held:
                    used_by_source[source].update(held.get(source, ()))
            try:
                _prepare_one(
                    lists,
                    source,
                    dest,
                    rate,
                    catalog,
                    streams,
                    rses,
                    used_by_source[source],
                    bytes_per_job,
                    duration_s,
                    target_rate_gbps,
                    chosen.get((source, dest), ()),
                    _datasets_arg(datasets, source, dest),
                    rate_sets,
                    skipped,
                )
            except PrepareError as exc:
                failures.append(str(exc))
    finally:
        for stream in streams.values():
            _close_stream(stream)
    if failures:
        raise PrepareError(failures[0])


def record_complete_links(
    lists: Path,
    cells: list[tuple[str, str, float]],
    *,
    bytes_per_job: int | None = None,
    duration_s: int | None = None,
    target_rate_gbps: float = JOB_RATE_GBPS,
    datasets: dict[tuple[str, str], tuple[str, ...]] | None = None,
    rate_sets: RateSets | None = None,
) -> None:
    """Write ``links.csv`` rows for cells whose lists are already complete."""
    failures: list[str] = []
    for source, dest, rate in cells:
        try:
            _record_complete(
                lists,
                source,
                dest,
                rate,
                bytes_per_job,
                duration_s,
                target_rate_gbps,
                _datasets_arg(datasets, source, dest),
                rate_sets,
            )
        except PrepareError as exc:
            failures.append(str(exc))
    if failures:
        raise PrepareError(failures[0])


def _prepare_one(
    lists: Path,
    source: str,
    dest: str,
    rate: float,
    catalog: object,
    streams: dict[str, Iterator[FileRecord]],
    rses: dict[str, str],
    used: set[str],
    bytes_per_job: int | None,
    duration_s: int | None,
    target_rate_gbps: float,
    tiers: tuple[str, ...],
    datasets_text: str | None,
    rate_sets: RateSets | None = None,
    skipped: set[str] | None = None,
) -> None:
    directory = lists / f"{source}__{dest}"
    if _record_complete(
        lists,
        source,
        dest,
        rate,
        bytes_per_job,
        duration_s,
        target_rate_gbps,
        datasets_text,
        rate_sets,
    ):
        return
    targets = _job_targets(
        rate,
        duration_s=duration_s,
        target_rate_gbps=target_rate_gbps,
        rate_sets=rate_sets,
        bytes_per_job=bytes_per_job,
    )
    unread = set() if skipped is None else skipped
    if source in unread:
        return
    key = _stream_key(source, tiers)
    if key not in rses:
        chosen = _read_disk(catalog, source, unread)
        if chosen is None:
            return
        rses[key] = chosen
        streams[key] = _open_stream(catalog, rses[key], tiers)
    fresh: list[list[FileRecord]] = []
    try:
        if targets is None:
            fill = _fill_size(bytes_per_job)
            while True:
                chosen, ended = _take_unused(streams[key], fill, used)
                if ended:
                    break
                fresh.append(chosen)
            if not fresh:
                raise PrepareError(f"{source},{dest} prepared no 100 GB job lists")
            label = fill
            start = _next_job_index(directory)
            indexes = list(range(start, start + len(fresh)))
            target_total = None
        else:
            holes = _short_indexes(directory, targets)
            for index in holes:
                chosen, ended = _take_unused(streams[key], targets[index], used)
                if ended:
                    raise PrepareError(
                        f"{source},{dest} job_{index}.csv needs {targets[index]} bytes "
                        "and the catalog ran out"
                    )
                fresh.append(chosen)
            label = targets[0]
            indexes = holes
            target_total = sum(targets)
    except PrepareError:
        _release(fresh, used)
        _reopen_stream(catalog, streams, rses, key, tiers)
        raise
    selected = sum(record.size_bytes for files in fresh for record in files)
    log_step(
        f"writing {len(fresh)} job lists for {source} -> {dest} "
        f"({selected} bytes) under {directory}"
    )
    prior_jobs, prior_files, prior_bytes = _visible_totals(directory)
    replaced_jobs = 0
    replaced_files = 0
    replaced_bytes = 0
    for index in indexes:
        path = directory / f"job_{index}.csv"
        if not path.is_file():
            continue
        rows, nbytes = _csv_totals(path)
        replaced_jobs += 1
        replaced_files += rows
        replaced_bytes += nbytes
    paths = [directory / f"job_{index}.csv" for index in indexes]
    for path, files in zip(paths, fresh, strict=True):
        _stage_job(path, files)
    _upsert_link(
        lists,
        source,
        dest,
        rate,
        rses[key],
        label,
        target_bytes=target_total,
        datasets=datasets_text,
    )
    for path in paths:
        _publish_job(path)
    # A replaced list was already in the prior totals. Do not add it again,
    # and do not re-read the file this pass just published.
    _upsert_link(
        lists,
        source,
        dest,
        rate,
        rses[key],
        label,
        n_jobs=prior_jobs - replaced_jobs + len(fresh),
        n_files=prior_files - replaced_files + sum(len(files) for files in fresh),
        selected_bytes=prior_bytes - replaced_bytes + selected,
        target_bytes=target_total,
        datasets=datasets_text,
    )
    log_step(f"wrote {len(fresh)} job lists for {source} -> {dest}")


def _record_complete(
    lists: Path,
    source: str,
    dest: str,
    rate: float,
    bytes_per_job: int | None,
    duration_s: int | None,
    target_rate_gbps: float,
    datasets_text: str | None = None,
    rate_sets: RateSets | None = None,
) -> bool:
    """Record a cell whose lists are already complete. Return whether it was."""
    directory = lists / f"{source}__{dest}"
    targets = _job_targets(
        rate,
        duration_s=duration_s,
        target_rate_gbps=target_rate_gbps,
        rate_sets=rate_sets,
        bytes_per_job=bytes_per_job,
    )
    if targets is None:
        fill = _fill_size(bytes_per_job)
        done = _complete_lists(directory, fill, limit=1) > 0
        label = fill
        target_total = None
    else:
        done = not _short_indexes(directory, targets)
        label = targets[0]
        target_total = sum(targets)
    if not done:
        return False
    _upsert_link(
        lists,
        source,
        dest,
        rate,
        _rse_on_disk(directory),
        label,
        target_bytes=target_total,
        datasets=datasets_text,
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
    key: str,
    tiers: tuple[str, ...],
) -> None:
    if key not in streams:
        return
    _close_stream(streams[key])
    streams[key] = _open_stream(catalog, rses[key], tiers)


def _close_stream(stream: Iterator[FileRecord]) -> None:
    close = getattr(stream, "close", None)
    if close is not None:
        close()


def _short_indexes(directory: Path, targets: list[int]) -> list[int]:
    """Indexes that are absent or below that index's byte target.

    A complete list at a later index stays. Only these indexes are rewritten.
    """
    paths = dict(_numbered_jobs(directory))
    short: list[int] = []
    for index, need in enumerate(targets):
        path = paths.get(index)
        if path is None or _list_bytes(path) < need:
            short.append(index)
    return short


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


def _visible_totals(directory: Path) -> tuple[int, int, int]:
    """Jobs, file rows, and bytes in ``job_N.csv`` files that are already visible."""
    jobs = _job_paths(directory)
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
    return len(jobs), n_files, selected_bytes


def _csv_totals(path: Path) -> tuple[int, int]:
    """Rows and bytes in one visible ``job_N.csv``."""
    n_files = 0
    selected_bytes = 0
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            n_files += 1
            raw = (row.get("bytes") or "").strip()
            if raw:
                selected_bytes += int(raw)
    return n_files, selected_bytes


def _list_bytes(path: Path) -> int:
    _rows, total = _csv_totals(path)
    return total


def _used_lfns(lists: Path, source: str) -> set[str]:
    """LFNs already listed for this source. Another source's lists are not reserved."""
    used: set[str] = set()
    root = lists
    if not root.is_dir():
        return used
    for path in root.glob(f"{source}__*/job_*.csv"):
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                lfn = _row_lfn(row)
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


def _stage_job(path: Path, files: list[FileRecord]) -> None:
    """Write ``job_N.csv.tmp``. ``_numbered_jobs`` ignores that name."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".csv.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("lfn", "bytes", "rse"))
        for record in files:
            writer.writerow((record.lfn, record.size_bytes, record.rse))


def _publish_job(path: Path) -> None:
    path.with_suffix(".csv.tmp").replace(path)


def _upsert_link(
    lists: Path,
    source: str,
    dest: str,
    rate: float,
    rse: str,
    bytes_per_job: int,
    *,
    n_jobs: int | None = None,
    n_files: int | None = None,
    selected_bytes: int | None = None,
    target_bytes: int | None = None,
    datasets: str | None = None,
) -> None:
    directory = lists / f"{source}__{dest}"
    if n_jobs is None or n_files is None or selected_bytes is None:
        n_jobs, n_files, selected_bytes = _visible_totals(directory)
    row = {
        "source": source,
        "dest": dest,
        "rate_gbps": format(rate, ".12g"),
        "rse": rse,
        "n_jobs": str(n_jobs),
        "bytes_per_job": str(bytes_per_job),
        "selected_bytes": str(selected_bytes),
        "target_bytes": str(
            n_jobs * bytes_per_job if target_bytes is None else target_bytes
        ),
        "shortfall": "false",
        "n_files": str(n_files),
        "file_list": f"{source}__{dest}",
        "datasets": "",
    }
    links_path = lists / "links.csv"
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
        "datasets",
    )
    rows: list[dict[str, str]] = []
    kept = ""
    if links_path.is_file():
        with links_path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for existing in reader:
                if existing.get("source") == source and existing.get("dest") == dest:
                    kept = (existing.get("datasets") or "").strip()
                    continue
                rows.append({key: existing.get(key, "") or "" for key in fields})
    row["datasets"] = kept if datasets is None else datasets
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
