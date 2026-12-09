"""Build the per-cell plan: X jobs, each holding plan.target_rate_gbps.

``plan.rate_sets`` replaces that single rate. A cell smaller than a bound
uses that bound's rates, in equal counts, and the leftover is more jobs at
the smallest rate in the set. ``rest`` is the set for every other cell.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from tckestrel.campaign import (
    CampaignError,
    Link,
    job_list_paths,
    load_links,
    load_job_rows,
    job_list_exists,
)
from tckestrel.config import SLICE_BYTES, Config, job_duration_s, wall_seconds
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
    job_rates: tuple[float, ...] = ()
    missing: bool = False
    file_slices: tuple[tuple[int, ...], ...] = ()
    lists_known: bool = False

    @property
    def n(self) -> int:
        return self.n_jobs

    @property
    def hold_rate_gbps(self) -> float:
        """Token-bucket sum. The jobs in the cell equal the cell rate."""
        if self.job_rates:
            return float(sum((Decimal(str(rate)) for rate in self.job_rates), Decimal(0)))
        return self.n_jobs * self.job_rate_gbps

    def rate_at(self, index: int) -> float:
        if self.job_rates:
            return self.job_rates[index]
        return self.job_rate_gbps

    def duration_s(self, index: int) -> int:
        """Wall for this index. Jobs of one rate spread across 30 minutes.

        A single rate keeps the old rule: index ``k`` of ``X`` runs
        ``wall + k * 1800 / (X - 1)``. Mixed rates spread each rate on its own.
        """
        if not self.job_rates:
            return job_duration_s(wall_seconds(self.job_rate_gbps), index, self.n_jobs)
        rate = self.job_rates[index]
        group = [i for i, value in enumerate(self.job_rates) if value == rate]
        return job_duration_s(wall_seconds(rate), group.index(index), len(group))

    def rate_label(self) -> str:
        """One rate, or ``18x0.4+20x0.1`` when the cell mixes rates."""
        if not self.job_rates or all(rate == self.job_rates[0] for rate in self.job_rates):
            return f"{self.job_rate_gbps:.12g}"
        parts: list[str] = []
        current = self.job_rates[0]
        count = 0
        for rate in self.job_rates:
            if rate == current:
                count += 1
                continue
            parts.append(f"{count}x{current:.12g}")
            current = rate
            count = 1
        parts.append(f"{count}x{current:.12g}")
        return "+".join(parts)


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


def split_rates(cell_gbps: float, rates: tuple[float, ...]) -> tuple[float, ...]:
    """Equal counts of ``rates``, then more jobs at the smallest rate.

    ``n = floor(R / sum(rates))``. Each listed rate gets ``n`` jobs, in that
    order. The leftover Gbps becomes more jobs at ``min(rates)`` and must be
    an integer multiple of it (tolerance ``1e-6``).
    """
    if cell_gbps <= 0:
        raise PlanError("matrix rate must be > 0")
    if not rates or any(rate <= 0 for rate in rates):
        raise PlanError("rate set must be positive")
    cell = Decimal(str(cell_gbps))
    band = [Decimal(str(rate)) for rate in rates]
    bundle = sum(band, Decimal(0))
    count = int(cell // bundle)
    leftover = cell - count * bundle
    smallest = min(band)
    quotient = leftover / smallest
    fill = int(quotient.to_integral_value())
    if fill < 0 or abs(quotient - Decimal(fill)) > Decimal("1e-6"):
        raise PlanError(
            f"matrix rate {cell_gbps} Gbps leaves {leftover} Gbps, "
            f"which is not a multiple of {min(rates)} Gbps"
        )
    if count < 1 and fill < 1:
        raise PlanError(f"matrix rate {cell_gbps} Gbps produces no jobs")
    smallest_rate = min(rates)
    jobs: list[float] = []
    for rate in rates:
        jobs.extend([rate] * count)
    jobs.extend([smallest_rate] * fill)
    return tuple(jobs)


def rates_for_cell(cell_gbps: float, config: Config) -> tuple[float, ...] | None:
    """Per-job rates for one cell. ``None`` is the uncapped list count."""
    if config.plan.rate_sets is not None:
        return split_rates(cell_gbps, config.plan.rate_sets.for_rate(cell_gbps))
    if config.plan.target_rate_gbps == 0:
        return None
    count = jobs_for_rate(cell_gbps, config.plan.target_rate_gbps)
    return tuple([config.plan.target_rate_gbps] * count)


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


def _paced(rates: tuple[float, ...]) -> tuple[int, float, tuple[float, ...]]:
    """``(X, first job's rate, per-job rates)``. A uniform cell repeats one rate."""
    return len(rates), rates[0], rates


def _assign(
    cell_rate: float,
    config: Config,
    link: Link | None,
    *,
    missing: bool,
) -> tuple[int, float, tuple[float, ...], tuple[tuple[int, ...], ...]]:
    rates = rates_for_cell(cell_rate, config)
    prepared = None if link is None else _prepared_slices(link)
    if rates is None:
        if prepared is not None:
            if not prepared:
                raise PlanError(
                    f"{link.source},{link.dest} prepared no 100 GB job lists"
                )
            return len(prepared), 0.0, (), prepared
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
        return len(groups), 0.0, (), tuple(tuple(group) for group in groups)

    n_jobs, job_rate, job_rates = _paced(rates)
    if prepared is not None:
        if len(prepared) < n_jobs:
            raise PlanError(
                f"{link.source},{link.dest} prepared {len(prepared)} job lists; "
                f"X is {n_jobs}"
            )
        return n_jobs, job_rate, job_rates, prepared[:n_jobs]
    if missing or link is None:
        return n_jobs, job_rate, job_rates, ()
    groups = slice_indexes(_sizes(link))
    if len(groups) < n_jobs:
        raise PlanError(
            f"{link.source},{link.dest} job list has {len(groups)} full 100 GB slices; "
            f"X is {n_jobs}"
        )
    assigned = tuple(tuple(group) for group in groups[:n_jobs])
    return n_jobs, job_rate, job_rates, assigned


def _from_cell(cell_rate: float, source: str, dest: str, config: Config, link: Link | None, *, missing: bool) -> PlannedCell:
    n_jobs, job_rate, job_rates, slices = _assign(cell_rate, config, link, missing=missing)
    if missing or link is None:
        return PlannedCell(
            source=source,
            dest=dest,
            rate_gbps=cell_rate,
            n_jobs=n_jobs,
            job_rate_gbps=job_rate,
            job_rates=job_rates,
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
        job_rates=job_rates,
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
    for cell in cells:
        link = links.get((cell.source, cell.dest))
        slices: tuple[tuple[int, ...], ...] = ()
        if link is not None and link.job_list.is_dir():
            slices = _prepared_slices(link) or ()
        rates = rates_for_cell(cell.rate_gbps, config)
        if rates is None:
            n_jobs, job_rate, job_rates = len(slices), 0.0, ()
        else:
            n_jobs, job_rate, job_rates = _paced(rates)
        planned.append(
            PlannedCell(
                source=cell.source,
                dest=cell.dest,
                rate_gbps=cell.rate_gbps,
                n_jobs=n_jobs,
                job_rate_gbps=job_rate,
                job_rates=job_rates,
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
