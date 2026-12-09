"""Build the per-cell plan: X jobs, each holding plan.target_rate_gbps.

``plan.rate_sets`` replaces that single rate. A cell smaller than a bound
uses that bound's rates, in equal counts, and the leftover is more jobs at
the smallest rate in the set. ``rest`` is the set for every other cell.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal

from tckestrel.campaign import (
    CampaignError,
    Link,
    job_list_paths,
    load_links,
    load_job_rows,
    job_list_exists,
)
from tckestrel.config import SLICE_BYTES, Config, RateSets, job_duration_s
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
    base_duration_s: int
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

    def __post_init__(self) -> None:
        if self.job_rates:
            durations = index_durations(self.base_duration_s, self.job_rates)
            targets = byte_targets(self.base_duration_s, self.job_rates)
        else:
            durations = index_durations(
                self.base_duration_s, (), n_jobs=self.n_jobs
            )
            targets = ()
        object.__setattr__(self, "_durations", durations)
        object.__setattr__(self, "_targets", targets)

    def duration_s(self, index: int) -> int:
        """Wall for this index. Jobs of one rate spread across 30 minutes.

        The base is ``plan.duration_s``. A single rate spreads index ``k`` of
        ``X`` across that base through ``base + 1800``. Mixed rates spread
        each assigned rate on its own.
        """
        return self._durations[index]

    def bytes_at(self, index: int) -> int:
        """File-list target for this index. Uncapped cells stay at 100 GB."""
        if not self.job_rates:
            return SLICE_BYTES
        return self._targets[index]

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


def _group_slots(rates: tuple[float, ...]) -> tuple[tuple[int, int], ...]:
    """``(position in the rate group, group size)`` for each index. One pass."""
    members: dict[float, list[int]] = {}
    for index, rate in enumerate(rates):
        members.setdefault(rate, []).append(index)
    slots = [(0, 0)] * len(rates)
    for indexes in members.values():
        size = len(indexes)
        for position, index in enumerate(indexes):
            slots[index] = (position, size)
    return tuple(slots)


def index_durations(
    base_s: int,
    rates: tuple[float, ...],
    *,
    n_jobs: int | None = None,
) -> tuple[int, ...]:
    """Seconds for every index. Jobs of one assigned rate share the spread.

    An empty ``rates`` is uncapped, so ``n_jobs`` is the list count. A uniform
    tuple spreads across the cell. Mixed rates spread each rate on its own.
    """
    if not rates:
        if n_jobs is None:
            raise PlanError("uncapped duration needs a job count")
        return tuple(job_duration_s(base_s, index, n_jobs) for index in range(n_jobs))
    return tuple(
        job_duration_s(base_s, position, size) for position, size in _group_slots(rates)
    )


def index_duration_s(
    base_s: int,
    rates: tuple[float, ...],
    index: int,
    *,
    n_jobs: int | None = None,
) -> int:
    """Seconds for ``index``. See ``index_durations``."""
    return index_durations(base_s, rates, n_jobs=n_jobs)[index]


def _bytes_at_rate(rate_gbps: float, duration_s: int) -> int:
    if rate_gbps <= 0:
        return SLICE_BYTES
    amount = (
        Decimal(str(rate_gbps))
        * Decimal(duration_s)
        * Decimal(1_000_000_000)
        / Decimal(8)
    )
    return int(amount.to_integral_value(rounding=ROUND_HALF_EVEN))


def byte_targets(base_s: int, rates: tuple[float, ...]) -> tuple[int, ...]:
    """Byte target for every index at its assigned rate. One pass over ``rates``."""
    return tuple(
        _bytes_at_rate(rate, duration)
        for rate, duration in zip(rates, index_durations(base_s, rates), strict=True)
    )


def index_bytes(
    base_s: int,
    rates: tuple[float, ...] | None,
    index: int,
) -> int:
    """Bytes that fill this index at its assigned rate.

    ``rates is None`` is uncapped: every index is one 100 GB list.
    """
    if rates is None:
        return SLICE_BYTES
    return byte_targets(base_s, rates)[index]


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


def assigned_rates(
    cell_gbps: float,
    *,
    target_rate_gbps: float,
    rate_sets: RateSets | None,
) -> tuple[float, ...] | None:
    """Per-job rates for one cell. ``None`` is the uncapped list count.

    ``rate_sets`` is the assignment. Otherwise every job holds
    ``target_rate_gbps`` and ``X = R / target_rate_gbps``.
    """
    if rate_sets is not None:
        return split_rates(cell_gbps, rate_sets.for_rate(cell_gbps))
    if target_rate_gbps == 0:
        return None
    count = jobs_for_rate(cell_gbps, target_rate_gbps)
    return tuple([target_rate_gbps] * count)


def rates_for_cell(cell_gbps: float, config: Config) -> tuple[float, ...] | None:
    """Per-job rates for one cell. ``None`` is the uncapped list count."""
    return assigned_rates(
        cell_gbps,
        target_rate_gbps=config.plan.target_rate_gbps,
        rate_sets=config.plan.rate_sets,
    )


def slice_indexes(sizes: list[int], slice_bytes: int = SLICE_BYTES) -> list[list[int]]:
    """Group job list rows, in order, into disjoint slices of ``slice_bytes``.

    A file larger than the slice is its own slice. A trailing group that does
    not reach the slice is unused.
    """
    if slice_bytes < 1:
        raise PlanError("slice size must be >= 1")
    return _slice_rows(sizes, lambda _index: slice_bytes, limit=None)


def slice_index_targets(sizes: list[int], targets: tuple[int, ...]) -> list[list[int]]:
    """Group rows, in order, so group ``k`` meets ``targets[k]``.

    A file larger than the current target is its own group. A trailing group
    that does not reach its target is unused. One target of 100 GB for every
    index matches the leading groups from ``slice_indexes``.
    """
    if not targets or any(target < 1 for target in targets):
        raise PlanError("slice size must be >= 1")
    return _slice_rows(sizes, lambda index: targets[index], limit=len(targets))


def _slice_rows(
    sizes: list[int], target_at: Callable[[int], int], limit: int | None
) -> list[list[int]]:
    groups: list[list[int]] = []
    current: list[int] = []
    total = 0
    for index, size in enumerate(sizes):
        if limit is not None and len(groups) >= limit:
            break
        if size < 0:
            raise PlanError("job list byte size must be >= 0")
        current.append(index)
        total += size
        if total >= target_at(len(groups)):
            groups.append(current)
            current = []
            total = 0
    return groups


def _prepared_slices(link: Link) -> tuple[tuple[int, ...], ...] | None:
    """One index group per ``job_N.csv``. ``None`` when the list is a single file."""
    indexed = _indexed_job_lists(link)
    if indexed is None:
        return None
    return tuple(group for _, (group, _nbytes) in sorted(indexed.items()))


def _indexed_job_lists(
    link: Link,
) -> dict[int, tuple[tuple[int, ...], int]] | None:
    """``job_N`` index to ``(row indexes, byte size)``. ``None`` for one file.

    Row indexes follow ``job_0``, ``job_1``, ... so a missing early file does
    not renumber a later list.
    """
    if not link.job_list.is_dir():
        return None
    indexed: dict[int, tuple[tuple[int, ...], int]] = {}
    cursor = 0
    for path in job_list_paths(link.job_list):
        try:
            rows = load_job_rows(path)
        except CampaignError as exc:
            raise PlanError(str(exc)) from exc
        if not rows:
            raise PlanError(f"prepared job list is empty: {path}")
        total = 0
        for row in rows:
            if row.size_bytes is None:
                raise PlanError(f"job list row has no byte size: {path}")
            total += row.size_bytes
        index = int(path.stem.removeprefix("job_"))
        indexed[index] = (tuple(range(cursor, cursor + len(rows))), total)
        cursor += len(rows)
    return indexed


def _paced_prefix(
    link: Link, targets: tuple[int, ...]
) -> tuple[tuple[int, ...], ...]:
    """Leading lists that each meet that index's byte target.

    A short or missing index stops the prefix. Later lists stay on disk, but
    they are not shifted into the hole.
    """
    indexed = _indexed_job_lists(link)
    if not indexed:
        return ()
    kept: list[tuple[int, ...]] = []
    for index, need in enumerate(targets):
        found = indexed.get(index)
        if found is None or found[1] < need:
            break
        kept.append(found[0])
    return tuple(kept)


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
    indexed = None if link is None else _indexed_job_lists(link)
    prepared = (
        None
        if indexed is None
        else tuple(group for _, (group, _nbytes) in sorted(indexed.items()))
    )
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
    targets = byte_targets(config.plan.duration_s, job_rates)
    if prepared is not None and link is not None and indexed is not None:
        if len(prepared) < n_jobs:
            raise PlanError(
                f"{link.source},{link.dest} prepared {len(prepared)} job lists; "
                f"X is {n_jobs}"
            )
        slices: list[tuple[int, ...]] = []
        for index in range(n_jobs):
            found = indexed.get(index)
            have = 0 if found is None else found[1]
            if found is None or have < targets[index]:
                raise PlanError(
                    f"{link.source},{link.dest} job_{index}.csv has {have} bytes; "
                    f"index {index} needs {targets[index]}"
                )
            slices.append(found[0])
        return n_jobs, job_rate, job_rates, tuple(slices)
    if missing or link is None:
        return n_jobs, job_rate, job_rates, ()
    groups = slice_index_targets(_sizes(link), targets)
    if len(groups) < n_jobs:
        if all(target == SLICE_BYTES for target in targets):
            raise PlanError(
                f"{link.source},{link.dest} job list has {len(groups)} full 100 GB slices; "
                f"X is {n_jobs}"
            )
        need = targets[len(groups)]
        raise PlanError(
            f"{link.source},{link.dest} job list filled {len(groups)} indexes; "
            f"index {len(groups)} needs {need} bytes; X is {n_jobs}"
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
            base_duration_s=config.plan.duration_s,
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
        base_duration_s=config.plan.duration_s,
        missing=False,
        file_slices=slices,
    )


def plan_for_cells(config: Config, cells: list[Cell]) -> list[PlannedCell]:
    """Plan adopted matrix cells from the lists already on disk.

    ``n_jobs`` is the desired ``X``. ``file_slices`` is the leading lists that
    each meet that index's byte target, so a short list is not submitted and
    a later list is not shifted into its place. ``lists_known`` tells the tick
    that an empty slice list is real.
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
        rates = rates_for_cell(cell.rate_gbps, config)
        if rates is None:
            if link is not None and link.job_list.is_dir():
                slices = _prepared_slices(link) or ()
            n_jobs, job_rate, job_rates = len(slices), 0.0, ()
        else:
            n_jobs, job_rate, job_rates = _paced(rates)
            if link is not None and link.job_list.is_dir():
                slices = _paced_prefix(
                    link, byte_targets(config.plan.duration_s, job_rates)
                )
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
                base_duration_s=config.plan.duration_s,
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
