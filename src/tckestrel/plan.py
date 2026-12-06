"""Build the per-cell plan: X jobs, each holding plan.target_rate_gbps."""

from __future__ import annotations

from dataclasses import dataclass

from tckestrel.campaign import (
    CampaignError,
    Link,
    job_list_paths,
    load_links,
    load_job_rows,
    job_list_exists,
)
from tckestrel.config import SLICE_BYTES, Config
from tckestrel.home import prepare_dir
from tckestrel.matrix import Cell, load_cells


class PlanError(ValueError):
    """Plan could not be built."""


@dataclass(frozen=True)
class PlannedCell:
    source: str
    dest: str
    rate_gbps: float
    n_jobs: int
    job_rate_gbps: float
    rse: str | None
    n_files: int | None
    shortfall: bool | None
    missing: bool = False
    file_slices: tuple[tuple[int, ...], ...] = ()
    lists_known: bool = False

    @property
    def n(self) -> int:
        return self.n_jobs

    @property
    def hold_rate_gbps(self) -> float:
        """Token-bucket sum. X jobs at ``target_rate_gbps`` equal the cell rate."""
        return self.n_jobs * self.job_rate_gbps


def jobs_for_rate(rate_gbps: float, target_rate_gbps: float) -> int:
    """X = R / plan.target_rate_gbps. R must be a positive integer multiple."""
    if target_rate_gbps <= 0:
        raise PlanError("plan.target_rate_gbps must be > 0 to derive X from the matrix rate")
    if rate_gbps <= 0:
        raise PlanError("matrix rate must be > 0")
    ratio = rate_gbps / target_rate_gbps
    nearest = round(ratio)
    if nearest < 1 or abs(ratio - nearest) > 1e-6:
        raise PlanError(
            f"matrix rate {rate_gbps} Gbps is not a positive integer multiple of "
            f"plan.target_rate_gbps {target_rate_gbps}"
        )
    return int(nearest)


def slice_indexes(sizes: list[int], slice_bytes: int = SLICE_BYTES) -> list[list[int]]:
    """Group job list rows, in order, into disjoint slices of ``slice_bytes``.

    A file larger than the slice is its own slice. A trailing group that does
    not reach the slice is unused.
    """
    if slice_bytes < 1:
        raise PlanError("slice size must be >= 1")
    groups: list[list[int]] = []
    current: list[int] = []
    total = 0
    for index, size in enumerate(sizes):
        if size < 0:
            raise PlanError("job list byte size must be >= 0")
        current.append(index)
        total += size
        if total >= slice_bytes:
            groups.append(current)
            current = []
            total = 0
    return groups


def _prepared_slices(link: Link) -> tuple[tuple[int, ...], ...] | None:
    """One index group per ``job_N.csv``. ``None`` when the list is a single file."""
    if not link.job_list.is_dir():
        return None
    groups: list[tuple[int, ...]] = []
    cursor = 0
    for job in job_list_paths(link.job_list):
        count = len(load_job_rows(job))
        if count < 1:
            raise PlanError(f"prepared job list is empty: {job}")
        groups.append(tuple(range(cursor, cursor + count)))
        cursor += count
    return tuple(groups)


def _sizes(link: Link) -> list[int]:
    try:
        rows = load_job_rows(link.job_list)
    except CampaignError as exc:
        raise PlanError(str(exc)) from exc
    sizes: list[int] = []
    for row in rows:
        if row.size_bytes is None:
            raise PlanError(f"job list row has no byte size: {link.job_list}")
        sizes.append(row.size_bytes)
    return sizes


def _assign(cell_rate: float, config: Config, link: Link | None, *, missing: bool) -> tuple[int, float, tuple[tuple[int, ...], ...]]:
    target = config.plan.target_rate_gbps
    prepared = None if link is None else _prepared_slices(link)
    if prepared is not None:
        if target == 0:
            if not prepared:
                raise PlanError(
                    f"{link.source},{link.dest} prepared no 100 GB job lists"
                )
            return len(prepared), 0.0, prepared
        n_jobs = jobs_for_rate(cell_rate, target)
        if len(prepared) < n_jobs:
            raise PlanError(
                f"{link.source},{link.dest} prepared {len(prepared)} job lists; "
                f"X is {n_jobs}"
            )
        return n_jobs, target, prepared[:n_jobs]
    if target == 0:
        if missing or link is None:
            raise PlanError(
                "plan.target_rate_gbps 0 needs a job list for every cell; "
                "X is how many 100 GB slices that job list yields"
            )
        groups = slice_indexes(_sizes(link))
        if not groups:
            raise PlanError(
                f"{link.source},{link.dest} job list cannot fill a 100 GB slice"
            )
        return len(groups), 0.0, tuple(tuple(group) for group in groups)

    n_jobs = jobs_for_rate(cell_rate, target)
    if missing or link is None:
        return n_jobs, target, ()
    groups = slice_indexes(_sizes(link))
    if len(groups) < n_jobs:
        raise PlanError(
            f"{link.source},{link.dest} job list has {len(groups)} full 100 GB slices; "
            f"X is {n_jobs}"
        )
    assigned = tuple(tuple(group) for group in groups[:n_jobs])
    return n_jobs, target, assigned


def _from_cell(cell_rate: float, source: str, dest: str, config: Config, link: Link | None, *, missing: bool) -> PlannedCell:
    n_jobs, job_rate, slices = _assign(cell_rate, config, link, missing=missing)
    if missing or link is None:
        return PlannedCell(
            source=source,
            dest=dest,
            rate_gbps=cell_rate,
            n_jobs=n_jobs,
            job_rate_gbps=job_rate,
            rse=None,
            n_files=None,
            shortfall=None,
            missing=missing,
            file_slices=slices,
        )
    return PlannedCell(
        source=source,
        dest=dest,
        rate_gbps=cell_rate,
        n_jobs=n_jobs,
        job_rate_gbps=job_rate,
        rse=link.rse,
        n_files=link.n_files,
        shortfall=link.shortfall,
        missing=False,
        file_slices=slices,
    )


def plan_for_cells(config: Config, cells: list[Cell]) -> list[PlannedCell]:
    """Plan adopted matrix cells from the lists already on disk.

    ``n_jobs`` is the desired ``X``. ``file_slices`` is only the lists that
    exist, so a short cell is not asked to submit an index it cannot fill.
    ``lists_known`` tells the tick that an empty slice list is real.
    """
    links: dict[tuple[str, str], Link] = {}
    lists = prepare_dir(config.home)
    if (lists / "links.csv").is_file():
        try:
            links = load_links(lists)
        except CampaignError as exc:
            raise PlanError(str(exc)) from exc
    planned: list[PlannedCell] = []
    target = config.plan.target_rate_gbps
    for cell in cells:
        link = links.get((cell.source, cell.dest))
        slices: tuple[tuple[int, ...], ...] = ()
        if link is not None and link.job_list.is_dir():
            slices = _prepared_slices(link) or ()
        if target > 0:
            n_jobs = jobs_for_rate(cell.rate_gbps, target)
        else:
            n_jobs = len(slices)
        planned.append(
            PlannedCell(
                source=cell.source,
                dest=cell.dest,
                rate_gbps=cell.rate_gbps,
                n_jobs=n_jobs,
                job_rate_gbps=target,
                rse=None if link is None else link.rse,
                n_files=None if link is None else link.n_files,
                shortfall=None if link is None else link.shortfall,
                missing=False,
                file_slices=slices,
                lists_known=True,
            )
        )
    return planned


def build_plan(config: Config) -> list[PlannedCell]:
    cells = load_cells(config.matrix)
    lists = prepare_dir(config.home)
    if not (lists / "links.csv").is_file():
        if config.plan.uncapped:
            raise PlanError(
                "plan.target_rate_gbps 0 needs a job list for every cell; "
                "X is how many 100 GB slices that job list yields"
            )
        return [
            _from_cell(cell.rate_gbps, cell.source, cell.dest, config, None, missing=False)
            for cell in cells
        ]

    try:
        links = load_links(lists)
    except CampaignError as exc:
        raise PlanError(str(exc)) from exc

    planned: list[PlannedCell] = []
    for cell in cells:
        link = links.get((cell.source, cell.dest))
        missing = link is None or not job_list_exists(link)
        planned.append(
            _from_cell(cell.rate_gbps, cell.source, cell.dest, config, link, missing=missing)
        )
    return planned


def has_missing(rows: list[PlannedCell]) -> bool:
    return any(row.missing for row in rows)
