"""One tick's submit and remove decisions.

The caller supplies job records and the clock. This module does not query
the schedd, submit jobs, sleep, or write files.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

from tckestrel.plan import PlannedCell
from tckestrel.render import run_id_for
from tckestrel.scheduler import EXIT_NO_READS, NO_READS_WAIT_S, JobRecord

# Requested Gbps → bytes/s. Chirp gauges are bytes/s.
_BPS_PER_GBPS = 1e9 / 8.0
_SETUP_EXIT = frozenset({2, 127})
# A job still in the queue. Held keeps its index and is not in flight.
# Condor JobStatus 3 (Removed) is the schedd finishing a delete, so it is
# not a job here. JobStatus 4 (Completed) is not a slot either; the setup
# check reads it only while the queue listing has not moved it to history.
QUEUE_STATUS = frozenset({"Idle", "Running", "Transferring", "Held", "Suspended"})
_INFLIGHT = QUEUE_STATUS - {"Held"}
_SETUP_WALL_S = 90.0
_RATE_TOLERANCE_GBPS = 1e-9
_SETUP_TOKENS = ("libXrdCl", "GLIBC_", "GLIBCXX_", "libssl")


class LoopError(RuntimeError):
    """Control tick could not be applied."""


@dataclass(frozen=True)
class LinkRate:
    """Sum of live series for one ``src_dst``."""

    achieved_bps: float
    n_series: int
    errors: int = 0
    # Reporting jobs with more failed than completed sessions.
    n_failing: int = 0
    fresh: bool = True


@dataclass(frozen=True)
class PendingRelease:
    """A queued job marked for removal whose payload may still be running.

    ``condor_rm`` reports that the schedd accepted the delete. The id stays
    here until a later queue query does not list it, including while the
    schedd still shows Removed.
    """

    id: str
    source: str
    dest: str
    index: int


@dataclass
class LoopState:
    """Restart state. Reconcile still reads the schedd; this only remembers policy."""

    started_at: float
    next_index: dict[str, int] = field(default_factory=dict)
    submit_times: list[float] = field(default_factory=list)
    stopped: dict[str, str] = field(default_factory=dict)
    last_errors: dict[str, int] = field(default_factory=dict)
    prepared_at: float | None = None
    pending_release: list[PendingRelease] = field(default_factory=list)
    next_generation: int = 0
    # This pass runs the saved version because the home files do not load.
    # Set on every pass and not saved.
    config_rejected: bool = False

    def to_json(self) -> dict[str, object]:
        return {
            "started_at": self.started_at,
            "next_index": self.next_index,
            "submit_times": self.submit_times,
            "stopped": self.stopped,
            "last_errors": self.last_errors,
            "prepared_at": self.prepared_at,
            "pending_release": [_release_json(item) for item in self.pending_release],
            "next_generation": self.next_generation,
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
        prepared_at = raw.get("prepared_at")
        try:
            prepared = None if prepared_at is None else float(prepared_at)
        except (TypeError, ValueError):
            prepared = None
        return cls(
            started_at=started_at,
            next_index=_int_map(raw.get("next_index")),
            submit_times=_float_list(raw.get("submit_times")),
            stopped=_str_map(raw.get("stopped")),
            last_errors=_int_map(raw.get("last_errors")),
            prepared_at=prepared,
            pending_release=_pending_release(raw.get("pending_release")),
            next_generation=_optional_generation(raw.get("next_generation")),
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
    # Jobs with the wrong rate. They leave after this pass has submitted.
    replaced: tuple[str, ...] = ()

    @property
    def n_remove(self) -> int:
        return len(self.remove) + len(self.replaced)


def bps_to_gbps(bps: float) -> float:
    return bps / _BPS_PER_GBPS


def jobs_in_queue(jobs: list[JobRecord]) -> list[JobRecord]:
    """Drop jobs that have already left.

    ``Removed`` is not a state this loop holds. ``Completed`` stays, because
    a job that finished in a few seconds with no bytes is the setup check,
    and it does not occupy an index.
    """
    return [
        job
        for job in jobs
        if job.status in QUEUE_STATUS or job.status == "Completed"
    ]


def cell_key(source: str, dest: str) -> str:
    return f"{source}\n{dest}"


def parse_job_index(job: JobRecord) -> int | None:
    """Index from ``{source}__{dest}__{campaign}__{index}``."""
    prefix = f"{job.source}__{job.dest}__"
    if not job.job_id.startswith(prefix):
        return None
    index_text = job.job_id[len(prefix) :].rsplit("__", 1)[-1]
    if not index_text.isdigit():
        return None
    return int(index_text)


def stopped_actions(
    cells: list[tuple[str, str, float]],
    jobs: list[JobRecord],
    *,
    stop_reason: str,
) -> list[CellAction]:
    """One ``reason=stopped`` line per matrix cell, plus any pair still in the queue.

    ``remove`` is every live job on that pair. An empty queue is ``remove=0``.
    """
    grouped: dict[tuple[str, str], list[JobRecord]] = defaultdict(list)
    for job in jobs:
        if job.source and job.dest:
            grouped[(job.source, job.dest)].append(job)
    order = [(source, dest) for source, dest, _rate in cells]
    rates = {(source, dest): rate for source, dest, rate in cells}
    for key in sorted(grouped):
        if key not in rates:
            order.append(key)
    return [
        _stopped_action(
            source,
            dest,
            grouped.get((source, dest), []),
            rates.get((source, dest), 0.0),
            stop_reason,
        )
        for source, dest in order
    ]


def _stopped_action(
    source: str,
    dest: str,
    jobs: list[JobRecord],
    target_gbps: float,
    stop_reason: str,
) -> CellAction:
    n_idle = sum(1 for job in jobs if job.status == "Idle")
    n_running = sum(1 for job in jobs if job.status == "Running")
    n_held = sum(1 for job in jobs if job.status == "Held")
    n_transfer = sum(1 for job in jobs if job.status == "Transferring")
    n_suspended = sum(1 for job in jobs if job.status == "Suspended")
    return CellAction(
        source=source,
        dest=dest,
        run_id=run_id_for(source, dest),
        target_gbps=target_gbps,
        n_target=0,
        n_idle=n_idle,
        n_running=n_running,
        n_held=n_held,
        n_inflight=n_idle + n_running + n_transfer + n_suspended,
        achieved_gbps=0.0,
        credited_gbps=0.0,
        submit_n=0,
        job_indexes=(),
        remove=tuple(job.id for job in jobs),
        stop_reason=stop_reason,
        reason="stopped",
    )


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
                    f"inflight={action.n_inflight} jobs",
                    f"idle={action.n_idle} jobs",
                    f"running={action.n_running} jobs",
                    f"held={action.n_held} jobs",
                    f"target={action.target_gbps:.6g} Gbps",
                    f"achieved={action.achieved_gbps:.6g} Gbps",
                    f"credited={action.credited_gbps:.6g} Gbps",
                    f"submit={action.submit_n} jobs",
                    f"remove={action.n_remove} jobs",
                    f"reason={action.reason}",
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
        n_failing=sum(
            1
            for job in reported
            if (job.chirp_sessions_fail or 0) > (job.chirp_sessions_ok or 0)
        ),
        fresh=True,
    )


def plan_tick(
    cells: list[PlannedCell],
    jobs: list[JobRecord],
    state: LoopState,
    now: float,
) -> list[CellAction]:
    """Decide submits and removes. Does not touch Condor."""
    by_cell: dict[tuple[str, str], list[JobRecord]] = defaultdict(list)
    for job in jobs:
        if job.source and job.dest:
            by_cell[(job.source, job.dest)].append(job)

    pending = {item.id for item in state.pending_release}
    wrong = {
        (cell.source, cell.dest): wrong_rate_jobs(
            cell, by_cell.get((cell.source, cell.dest), []), state, pending
        )
        for cell in cells
    }
    # Their replacements are counted when they are submitted.
    leaving = {job.id for found in wrong.values() for job in found}

    inflight_dest: dict[str, int] = defaultdict(int)
    idle_dest: dict[str, int] = defaultdict(int)
    global_inflight = 0
    for job in jobs:
        if job.id in leaving:
            continue
        if job.status in _INFLIGHT:
            global_inflight += 1
            inflight_dest[job.dest] += 1
        if job.status == "Idle":
            idle_dest[job.dest] += 1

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
            state,
            chirp_rate(cell_jobs),
            inflight_dest[cell.dest],
            global_inflight,
            dest_x[cell.dest],
            campaign_x,
            now,
            wrong[(cell.source, cell.dest)],
        )
        actions.append(action)
        idle_dest[cell.dest] += used_idle
        inflight_dest[cell.dest] += used_jobs
        global_inflight += used_jobs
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
    state: LoopState,
    rate: LinkRate | None,
    dest_inflight: int,
    global_inflight: int,
    dest_ceiling: int,
    campaign_ceiling: int,
    now: float,
    wrong: list[JobRecord],
) -> tuple[CellAction, int, int]:
    run_id = run_id_for(cell.source, cell.dest)
    key = cell_key(cell.source, cell.dest)
    n_target = cell.n_jobs
    slice_gbps = cell.rate_gbps / n_target if n_target else 0.0

    n_idle = sum(1 for job in jobs if job.status == "Idle")
    n_running = sum(1 for job in jobs if job.status == "Running")
    n_held = sum(1 for job in jobs if job.status == "Held")
    n_transfer = sum(1 for job in jobs if job.status == "Transferring")
    n_suspended = sum(1 for job in jobs if job.status == "Suspended")
    n_inflight = n_idle + n_running + n_transfer + n_suspended

    stop_reason = setup_stop_reason(jobs, state, cell.source, cell.dest)

    if stop_reason:
        remove = tuple(
            job.id
            for job in jobs
            if job.status in _INFLIGHT or job.status == "Held"
        )
    else:
        remove = tuple(job.id for job in _excess(jobs, n_target))

    replaced = tuple(job.id for job in wrong)
    remove_ids = set(remove).union(replaced)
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
    # Count jobs, not errors: one job stuck on a bad file can fail thousands of
    # times a second, and must not block refills for a link that otherwise works.
    link_failing = (
        rate is not None
        and errors > state.last_errors.get(run_id, 0)
        and rate.n_failing * 2 > rate.n_series
    )

    limit = _submit_limit(cell, n_target)
    waiting = waiting_indexes(jobs, now)
    leaving = set(replaced)
    staying = [job for job in jobs if job.id not in leaving]
    open_indexes = _free_indexes(staying, limit, set(remove))
    # A job with the wrong rate is replaced whatever the caps and errors say:
    # it holds its slot either way.
    wrong_indexes = {parse_job_index(job) for job in wrong}
    again = [index for index in open_indexes if index in wrong_indexes]
    free = [
        index
        for index in open_indexes
        if index not in wrong_indexes and index not in waiting
    ]
    reason = "hold"
    submit_n = 0
    indexes: tuple[int, ...] = ()
    if stop_reason:
        reason = "stopped" if key in state.stopped else "setup"
    elif link_failing and (free or credited < cell.rate_gbps):
        reason = "errors"
    elif free:
        submit_n, cap_reason = _cap_submit(
            len(free),
            cell_room=n_target
            - sum(1 for job in staying if job.status == "Idle")
            - len(again),
            dest_room=dest_ceiling - dest_inflight - len(again),
            campaign_room=campaign_ceiling - global_inflight - len(again),
        )
        indexes = tuple(free[:submit_n])
        if submit_n > 0:
            reason = "replenish"
        elif cap_reason:
            reason = cap_reason
    elif any(index < limit for index in waiting):
        reason = "no-reads"
    if replaced:
        reason = "rate"
        indexes = tuple(sorted([*again, *indexes]))
        submit_n = len(indexes)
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
            replaced=replaced,
        ),
        submit_n,
        submit_n,
    )


_OCCUPIED = QUEUE_STATUS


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


def wrong_rate_jobs(
    cell: PlannedCell, jobs: list[JobRecord], state: LoopState, skip: set[str]
) -> list[JobRecord]:
    """Queued jobs that were submitted with another rate than their index has now.

    A job stays while its index has no new list to submit. ``skip`` is jobs
    already marked for removal, which may no longer have a rate to read.
    """
    if setup_stop_reason(jobs, state, cell.source, cell.dest):
        return []
    limit = _submit_limit(cell, cell.n_jobs)
    wrong: list[JobRecord] = []
    for job in jobs:
        index = parse_job_index(job)
        if job.status not in QUEUE_STATUS or job.rate_gbps is None or job.id in skip:
            continue
        if index is None or index >= limit:
            continue
        if abs(job.rate_gbps - cell.rate_at(index)) > _RATE_TOLERANCE_GBPS:
            wrong.append(job)
    return wrong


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


def waiting_indexes(jobs: list[JobRecord], now: float) -> set[int]:
    """Indexes whose last job read nothing and ended a short time ago.

    The source or the file list is the likely cause, so an immediate submit
    would only fail again. The submit file keeps such a job in the queue as
    Completed. The age is checked here too, because the schedd removes it
    late, and ``submit.spool`` keeps it for days.
    """
    waiting: set[int] = set()
    for job in jobs:
        if job.status != "Completed" or job.exit_code != EXIT_NO_READS:
            continue
        index = parse_job_index(job)
        if index is not None and now - (job.completion_date or 0) < NO_READS_WAIT_S:
            waiting.add(index)
    return waiting


def _cap_submit(
    submit_n: int,
    *,
    cell_room: int,
    dest_room: int,
    campaign_room: int,
) -> tuple[int, str]:
    rooms = [
        (cell_room, "idle-cap"),
        (dest_room, "job-cap"),
        (campaign_room, "job-cap"),
    ]
    reason = ""
    for room, name in rooms:
        room = max(0, room)
        if submit_n > room:
            submit_n = room
            reason = name
    return submit_n, reason


def setup_stop_reason(
    jobs: list[JobRecord], state: LoopState, source: str, dest: str
) -> str:
    """Why this cell stays stopped, or empty when it may run.

    A setup job still in the queue keeps a saved stop. An empty queue does
    not: the next plan clears ``state.stopped`` and refills the cell.
    """
    setup = [job for job in jobs if _is_setup(job)]
    if not setup:
        return ""
    return state.stopped.get(cell_key(source, dest)) or _setup_reason(setup[0])


def _is_setup(job: JobRecord) -> bool:
    if job.exit_code in _SETUP_EXIT:
        return True
    reason = job.hold_reason or ""
    if any(token in reason for token in _SETUP_TOKENS):
        return True
    if job.status != "Completed":
        return False
    wall = job.remote_wall_s
    if wall is None or wall >= _SETUP_WALL_S:
        return False
    return (job.chirp_bytes_total or 0) == 0 and (job.chirp_achieved_rate or 0.0) == 0.0


def _setup_reason(job: JobRecord) -> str:
    if job.exit_code in _SETUP_EXIT:
        return f"setup exit {job.exit_code}"
    if job.hold_reason and any(token in job.hold_reason for token in _SETUP_TOKENS):
        return "setup hold"
    return "setup completed with no results"


def _release_json(item: PendingRelease) -> dict[str, object]:
    return {
        "id": item.id,
        "source": item.source,
        "dest": item.dest,
        "index": item.index,
    }


def _optional_generation(raw: object) -> int:
    if isinstance(raw, bool) or raw is None:
        return 0
    try:
        generation = int(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0
    return generation if generation >= 0 else 0


def _pending_release(raw: object) -> list[PendingRelease]:
    if not isinstance(raw, list):
        return []
    out: list[PendingRelease] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        job_id = item.get("id")
        source = item.get("source")
        dest = item.get("dest")
        index = item.get("index")
        if not isinstance(job_id, str) or not job_id:
            continue
        if not isinstance(source, str) or not source:
            continue
        if not isinstance(dest, str) or not dest:
            continue
        if isinstance(index, bool) or not isinstance(index, int):
            continue
        out.append(PendingRelease(id=job_id, source=source, dest=dest, index=index))
    return out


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
