"""One tick's submit and remove decisions.

The caller supplies job records and the clock. This module does not query
the schedd, submit jobs, sleep, or write files.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

from tckestrel.config import Config
from tckestrel.plan import PlannedCell
from tckestrel.render import run_id_for
from tckestrel.scheduler import JobRecord

# Requested Gbps → bytes/s. Chirp gauges are bytes/s.
_BPS_PER_GBPS = 1e9 / 8.0
_NEAR_ZERO = 0.05
_SETUP_EXIT = frozenset({2, 127})
_INFLIGHT = frozenset({"Idle", "Running", "Transferring", "Suspended"})
_SETUP_WALL_S = 90.0
_SETUP_TOKENS = ("libXrdCl", "GLIBC_", "GLIBCXX_", "libssl")


class LoopError(RuntimeError):
    """Control tick could not be applied."""


@dataclass(frozen=True)
class LinkRate:
    """Sum of live series for one ``src_dst``."""

    achieved_bps: float
    n_series: int
    errors: int = 0
    fresh: bool = True


@dataclass
class LoopState:
    """Restart state. Reconcile still reads the schedd; this only remembers policy."""

    started_at: float
    next_index: dict[str, int] = field(default_factory=dict)
    submit_times: list[float] = field(default_factory=list)
    stopped: dict[str, str] = field(default_factory=dict)
    last_errors: dict[str, int] = field(default_factory=dict)

    def to_json(self) -> dict[str, object]:
        return {
            "started_at": self.started_at,
            "next_index": self.next_index,
            "submit_times": self.submit_times,
            "stopped": self.stopped,
            "last_errors": self.last_errors,
        }

    @classmethod
    def from_json(cls, raw: object, now: float) -> LoopState:
        if not isinstance(raw, dict):
            return cls(started_at=now)
        started = raw.get("started_at", now)
        try:
            started_at = float(started)
        except (TypeError, ValueError):
            started_at = now
        return cls(
            started_at=started_at,
            next_index=_int_map(raw.get("next_index")),
            submit_times=_float_list(raw.get("submit_times")),
            stopped=_str_map(raw.get("stopped")),
            last_errors=_int_map(raw.get("last_errors")),
        )


@dataclass(frozen=True)
class CellAction:
    source: str
    dest: str
    run_id: str
    target_gbps: float
    n_target: int
    n_idle: int
    n_running: int
    n_held: int
    n_inflight: int
    achieved_gbps: float
    credited_gbps: float
    submit_n: int
    job_indexes: tuple[int, ...]
    remove: tuple[str, ...]
    stop_reason: str
    reason: str
    errors: int = 0


def bps_to_gbps(bps: float) -> float:
    return bps / _BPS_PER_GBPS


def gbps_to_bps(gbps: float) -> float:
    return gbps * _BPS_PER_GBPS


def cell_key(source: str, dest: str) -> str:
    return f"{source}\n{dest}"


def parse_job_index(job: JobRecord) -> int | None:
    prefix = f"{job.source}__{job.dest}__"
    if not job.job_id.startswith(prefix):
        return None
    tail = job.job_id[len(prefix) :]
    if not tail.isdigit():
        return None
    return int(tail)


def job_age_s(job: JobRecord, now: float) -> float | None:
    if job.job_start_date is not None and job.job_start_date > 0:
        return max(0.0, now - float(job.job_start_date))
    if job.status == "Running" and job.chirp_wall_s is not None:
        return job.chirp_wall_s
    if job.status == "Running" and job.remote_wall_s is not None:
        return job.remote_wall_s
    if job.status == "Completed" and job.remote_wall_s is not None:
        return job.remote_wall_s
    return None


def format_tick(actions: list[CellAction]) -> str:
    if not actions:
        return "no cells"
    lines = []
    for action in actions:
        lines.append(
            "  ".join(
                [
                    action.source,
                    action.dest,
                    f"inflight={action.n_inflight}",
                    f"idle={action.n_idle}",
                    f"running={action.n_running}",
                    f"held={action.n_held}",
                    f"target={action.target_gbps:.6g}",
                    f"achieved={action.achieved_gbps:.6g}",
                    f"credited={action.credited_gbps:.6g}",
                    f"submit={action.submit_n}",
                    f"remove={len(action.remove)}",
                    action.reason,
                ]
            )
        )
    return "\n".join(lines)


def chirp_rate(jobs: list[JobRecord]) -> LinkRate | None:
    """Sum Running chirp gauges. ``None`` when no Running job has reported."""
    reported = [
        job
        for job in jobs
        if job.status == "Running" and job.chirp_achieved_rate is not None
    ]
    if not reported:
        return None
    return LinkRate(
        achieved_bps=sum(job.chirp_achieved_rate or 0.0 for job in reported),
        n_series=len(reported),
        errors=sum(job.chirp_errors_total or 0 for job in reported),
        fresh=True,
    )


def plan_tick(
    cells: list[PlannedCell],
    jobs: list[JobRecord],
    config: Config,
    state: LoopState,
    now: float,
) -> list[CellAction]:
    """Decide submits and removes. Does not touch Condor."""
    by_cell: dict[tuple[str, str], list[JobRecord]] = defaultdict(list)
    for job in jobs:
        if job.source and job.dest:
            by_cell[(job.source, job.dest)].append(job)

    inflight_dest: dict[str, int] = defaultdict(int)
    idle_dest: dict[str, int] = defaultdict(int)
    global_inflight = 0
    for job in jobs:
        if job.status in _INFLIGHT:
            global_inflight += 1
            inflight_dest[job.dest] += 1
        if job.status == "Idle":
            idle_dest[job.dest] += 1

    recent = [stamp for stamp in state.submit_times if now - stamp < 60.0]
    submit_budget = config.loop.submits_per_minute - len(recent)
    grace = float(config.loop.min_job_lifetime_s)
    dest_x: dict[str, int] = defaultdict(int)
    campaign_x = 0
    for cell in cells:
        dest_x[cell.dest] += cell.n_jobs
        campaign_x += cell.n_jobs

    actions: list[CellAction] = []
    for cell in sorted(cells, key=lambda row: (row.source, row.dest)):
        cell_jobs = by_cell.get((cell.source, cell.dest), [])
        action, used_idle, used_jobs = _plan_cell(
            cell,
            cell_jobs,
            config,
            state,
            now,
            chirp_rate(cell_jobs),
            inflight_dest[cell.dest],
            global_inflight,
            submit_budget,
            grace,
            dest_x[cell.dest],
            campaign_x,
        )
        actions.append(action)
        idle_dest[cell.dest] += used_idle
        inflight_dest[cell.dest] += used_jobs
        global_inflight += used_jobs
        submit_budget -= action.submit_n
    return actions


def commit_state(state: LoopState, actions: list[CellAction], now: float) -> None:
    state.submit_times = [stamp for stamp in state.submit_times if now - stamp < 60.0]
    for action in actions:
        key = cell_key(action.source, action.dest)
        if action.job_indexes:
            state.next_index[key] = action.job_indexes[-1] + 1
            state.submit_times.extend([now] * len(action.job_indexes))
        if action.stop_reason:
            state.stopped[key] = action.stop_reason
        else:
            state.stopped.pop(key, None)
        state.last_errors[action.run_id] = action.errors


def _plan_cell(
    cell: PlannedCell,
    jobs: list[JobRecord],
    config: Config,
    state: LoopState,
    now: float,
    rate: LinkRate | None,
    dest_inflight: int,
    global_inflight: int,
    submit_budget: int,
    grace: float,
    dest_ceiling: int,
    campaign_ceiling: int,
) -> tuple[CellAction, int, int]:
    loop = config.loop
    run_id = run_id_for(cell.source, cell.dest)
    key = cell_key(cell.source, cell.dest)
    n_target = cell.n_jobs
    slice_gbps = cell.rate_gbps / n_target if n_target else 0.0
    slice_bps = gbps_to_bps(slice_gbps)

    n_idle = sum(1 for job in jobs if job.status == "Idle")
    n_running = sum(1 for job in jobs if job.status == "Running")
    n_held = sum(1 for job in jobs if job.status == "Held")
    n_transfer = sum(1 for job in jobs if job.status == "Transferring")
    n_suspended = sum(1 for job in jobs if job.status == "Suspended")
    n_inflight = n_idle + n_running + n_transfer + n_suspended

    setup = [job for job in jobs if _is_setup(job)]
    if setup:
        stop_reason = state.stopped.get(key) or _setup_reason(setup[0])
    else:
        stop_reason = ""

    mismatch = [
        job
        for job in jobs
        if _is_mismatch(job, grace, now) and not _is_setup(job)
    ]
    dark = [
        job
        for job in jobs
        if _is_dark(job, slice_bps, grace, now, rate) and job not in mismatch
    ]
    if stop_reason:
        remove = tuple(
            job.id
            for job in jobs
            if job.status in _INFLIGHT or job.status == "Held"
        )
    else:
        seen = {job.id for job in mismatch + dark}
        extra = [job for job in _excess(jobs, n_target) if job.id not in seen]
        remove = tuple(job.id for job in mismatch + dark + extra)

    remove_ids = set(remove)
    kept = [
        job
        for job in jobs
        if job.status in _INFLIGHT and job.id not in remove_ids
    ]
    n_kept = len(kept)

    achieved_gbps = bps_to_gbps(rate.achieved_bps) if rate is not None and rate.fresh else 0.0
    if rate is not None and rate.fresh:
        silent = max(0, n_kept - rate.n_series)
        credited = achieved_gbps + silent * slice_gbps
    else:
        credited = n_kept * slice_gbps
        achieved_gbps = 0.0

    errors = rate.errors if rate is not None else state.last_errors.get(run_id, 0)
    errors_rising = rate is not None and errors > state.last_errors.get(run_id, 0)

    free = _free_indexes(jobs, _submit_limit(cell, n_target), remove_ids)
    reason = "hold"
    submit_n = 0
    indexes: tuple[int, ...] = ()
    if stop_reason:
        reason = "stopped" if key in state.stopped else "setup"
    elif errors_rising and (free or credited < cell.rate_gbps):
        reason = "errors"
    elif free:
        submit_n = min(len(free), loop.ramp_jobs_per_tick)
        submit_n, cap_reason = _cap_submit(
            submit_n,
            cell_room=n_target - n_idle,
            dest_room=dest_ceiling - dest_inflight,
            campaign_room=campaign_ceiling - global_inflight,
            submit_budget=submit_budget,
        )
        indexes = tuple(free[:submit_n])
        if submit_n > 0:
            reason = "replenish"
        elif cap_reason:
            reason = cap_reason
    return (
        CellAction(
            source=cell.source,
            dest=cell.dest,
            run_id=run_id,
            target_gbps=cell.rate_gbps,
            n_target=n_target,
            n_idle=n_idle,
            n_running=n_running,
            n_held=n_held,
            n_inflight=n_inflight,
            achieved_gbps=achieved_gbps,
            credited_gbps=credited,
            submit_n=submit_n,
            job_indexes=indexes,
            remove=remove,
            stop_reason=stop_reason,
            reason=reason,
            errors=errors,
        ),
        submit_n,
        submit_n,
    )


_OCCUPIED = frozenset({"Idle", "Running", "Transferring", "Held", "Suspended"})


def absent_links(
    cells: list[PlannedCell], jobs: list[JobRecord]
) -> list[tuple[str, str]]:
    """Links that still have a live job and are not in the adopted matrix."""
    wanted = {(cell.source, cell.dest) for cell in cells}
    found: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for job in jobs:
        key = (job.source, job.dest)
        if not job.source or not job.dest or key in wanted or key in seen:
            continue
        if job.status in _INFLIGHT or job.status == "Held":
            seen.add(key)
            found.append(key)
    return found


def _submit_limit(cell: PlannedCell, n_target: int) -> int:
    """Indexes the tick may submit.

    A plan built without reading lists leaves ``file_slices`` empty and still
    submits. An adopted snapshot sets ``lists_known``, and then an index is
    submitted only when its list is on disk.
    """
    if cell.lists_known:
        return min(n_target, len(cell.file_slices))
    return n_target


def _excess(jobs: list[JobRecord], n_target: int) -> list[JobRecord]:
    """Live jobs whose index is past the desired ``X``."""
    excess: list[JobRecord] = []
    for job in jobs:
        index = parse_job_index(job)
        if index is None or index < n_target:
            continue
        if job.status in _INFLIGHT or job.status == "Held":
            excess.append(job)
    return excess


def _free_indexes(
    jobs: list[JobRecord],
    n_target: int,
    remove_ids: set[str],
) -> list[int]:
    """Lowest indexes in ``0 .. X-1`` that no live job holds.

    A job removed on this tick keeps its index until the next tick.
    """
    taken: set[int] = set()
    for job in jobs:
        index = parse_job_index(job)
        if index is None or index < 0 or index >= n_target:
            continue
        if job.id in remove_ids or job.status in _OCCUPIED:
            taken.add(index)
    return [index for index in range(n_target) if index not in taken]


def _cap_submit(
    submit_n: int,
    *,
    cell_room: int,
    dest_room: int,
    campaign_room: int,
    submit_budget: int,
) -> tuple[int, str]:
    rooms = [
        (cell_room, "idle-cap"),
        (dest_room, "job-cap"),
        (campaign_room, "job-cap"),
        (submit_budget, "submit-cap"),
    ]
    reason = ""
    for room, name in rooms:
        room = max(0, room)
        if submit_n > room:
            submit_n = room
            reason = name
    return submit_n, reason


def _is_setup(job: JobRecord) -> bool:
    if job.exit_code in _SETUP_EXIT:
        return True
    reason = job.hold_reason or ""
    if any(token in reason for token in _SETUP_TOKENS):
        return True
    if job.status != "Completed":
        return False
    wall = job.remote_wall_s if job.remote_wall_s is not None else job.chirp_wall_s
    if wall is None or wall >= _SETUP_WALL_S:
        return False
    return (job.chirp_bytes_total or 0) == 0 and (job.chirp_achieved_rate or 0.0) == 0.0


def _setup_reason(job: JobRecord) -> str:
    if job.exit_code in _SETUP_EXIT:
        return f"setup exit {job.exit_code}"
    if job.hold_reason and any(token in job.hold_reason for token in _SETUP_TOKENS):
        return "setup hold"
    return "setup completed with no results"


def _is_mismatch(job: JobRecord, grace: float, now: float) -> bool:
    if job.status != "Running" or not job.glidein_site or not job.dest:
        return False
    if job.glidein_site == job.dest:
        return False
    age = job_age_s(job, now)
    return age is not None and age >= grace


def _is_dark(
    job: JobRecord,
    slice_bps: float,
    grace: float,
    now: float,
    rate: LinkRate | None,
) -> bool:
    """Running, past grace, and either its own chirp or the cell series is ~0."""
    if job.status != "Running":
        return False
    age = job_age_s(job, now)
    if age is None or age < grace:
        return False
    if job.chirp_achieved_rate is not None:
        return job.chirp_achieved_rate < _NEAR_ZERO * slice_bps
    if rate is None or not rate.fresh:
        return False
    running_floor = _NEAR_ZERO * slice_bps
    return rate.n_series == 0 or rate.achieved_bps < running_floor


def _int_map(raw: object) -> dict[str, int]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, int] = {}
    for key, value in raw.items():
        try:
            out[str(key)] = int(value)
        except (TypeError, ValueError):
            continue
    return out


def _str_map(raw: object) -> dict[str, str]:
    if not isinstance(raw, dict):
        return {}
    return {str(key): str(value) for key, value in raw.items()}


def _float_list(raw: object) -> list[float]:
    if not isinstance(raw, list):
        return []
    out: list[float] = []
    for value in raw:
        try:
            out.append(float(value))
        except (TypeError, ValueError):
            continue
    return out
