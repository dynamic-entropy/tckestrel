"""One tick's submit and remove decisions.

The caller supplies job records and the clock. This module does not query
the schedd, submit jobs, sleep, or write files.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field

from tckestrel.plan import PlannedCell
from tckestrel.render import run_id_for
from tckestrel.scheduler import (
    EXIT_NO_READS,
    FAILED_WAIT_S,
    HELD_BY_USER,
    SETUP_EXITS,
    SETUP_WALL_S,
    JobRecord,
    worker_node,
)

# Requested Gbps → bytes/s. Chirp gauges are bytes/s.
_BPS_PER_GBPS = 1e9 / 8.0
# A job still in the queue. Held keeps its index and is not in flight.
# Condor JobStatus 3 (Removed) is the schedd finishing a delete, so it is
# not a job here. JobStatus 4 (Completed) is not a slot either; the setup
# check reads it only while the queue listing has not moved it to history.
QUEUE_STATUS = frozenset({"Idle", "Running", "Transferring", "Held", "Suspended"})
_INFLIGHT = QUEUE_STATUS - {"Held"}
_RATE_TOLERANCE_GBPS = 1e-9
_SETUP_TOKENS = ("libXrdCl", "GLIBC_", "GLIBCXX_", "libssl")
# Setup failures stop a link when they come from this many workers, or are
# this many in all, for a site with one or two workers.
_STOP_WORKERS = 3
_STOP_FAILURES = 10
# An index waits after this many setup failures: its own files may be bad.
_INDEX_FAILURES = 3
# Jobs that test a stopped link once its wait is over.
_PROBE_JOBS = 3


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


@dataclass(frozen=True)
class SetupStop:
    """A link that gets no new jobs, because their setup keeps failing.

    ``FAILED_WAIT_S`` after ``since``, a few probe jobs test it. The first
    one that survives its setup ends the stop. If they fail, it starts again.
    """

    reason: str
    since: float

    def probing(self, now: float) -> bool:
        return now >= self.since + FAILED_WAIT_S


@dataclass
class LoopState:
    """Restart state. Reconcile still reads the schedd; this only remembers policy."""

    started_at: float
    next_index: dict[str, int] = field(default_factory=dict)
    submit_times: list[float] = field(default_factory=list)
    stopped: dict[str, SetupStop] = field(default_factory=dict)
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
            "stopped": {
                key: {"reason": stop.reason, "since": stop.since}
                for key, stop in self.stopped.items()
            },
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
            stopped=_stop_map(raw.get("stopped")),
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
    # When the setup stop in ``stop_reason`` began.
    stopped_at: float = 0.0

    @property
    def n_remove(self) -> int:
        return len(self.remove) + len(self.replaced)


def bps_to_gbps(bps: float) -> float:
    return bps / _BPS_PER_GBPS


def jobs_in_queue(jobs: list[JobRecord]) -> list[JobRecord]:
    """Drop jobs that have already left.

    ``Removed`` is not a state this loop holds. ``Completed`` stays: it is a
    job that failed a short time ago, and it does not occupy an index.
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

    stops = {
        (cell.source, cell.dest): setup_stop(
            cell, by_cell.get((cell.source, cell.dest), []), state, now
        )
        for cell in cells
    }
    pending = {item.id for item in state.pending_release}
    # A stopped link gets no new jobs, so it keeps the ones it has.
    wrong = {
        (cell.source, cell.dest): []
        if stops[(cell.source, cell.dest)]
        else wrong_rate_jobs(cell, by_cell.get((cell.source, cell.dest), []), pending)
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
            stops[(cell.source, cell.dest)],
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
            state.stopped[key] = SetupStop(action.stop_reason, action.stopped_at)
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
    stop: SetupStop | None,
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

    leave = _excess(jobs, n_target)
    leave += [job for job in jobs if job not in leave and _stays_held(job, now)]
    if stop is not None and not stop.probing(now):
        # Running jobs got past their setup, or are about to show that they
        # did not. An Idle job would start with whatever is broken.
        leave += [
            job
            for job in jobs
            if job not in leave
            and (job.status == "Idle" or (job.status == "Held" and _is_setup(job)))
        ]
    remove = tuple(job.id for job in leave)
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
    if stop is not None and not stop.probing(now):
        reason = "setup"
    elif stop is not None:
        reason = "setup-probe"
        testing = sum(
            1
            for job in jobs
            if job.status in _INFLIGHT and _started_after(job, stop.since)
        )
        # Not the same indexes every time: their own files may be bad.
        after = state.next_index.get(key, 0)
        free.sort(key=lambda index: (index < after, index))
        indexes = tuple(sorted(free[: max(0, _PROBE_JOBS - testing)]))
        submit_n = len(indexes)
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
    else:
        reason = next(
            (why for index, why in sorted(waiting.items()) if index < limit), reason
        )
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
            stop_reason="" if stop is None else stop.reason,
            reason=reason,
            errors=errors,
            replaced=replaced,
            stopped_at=0.0 if stop is None else stop.since,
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
    cell: PlannedCell, jobs: list[JobRecord], skip: set[str]
) -> list[JobRecord]:
    """Queued jobs that were submitted with another rate than their index has now.

    A job stays while its index has no new list to submit. ``skip`` is jobs
    already marked for removal, which may no longer have a rate to read.
    """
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


def _stays_held(job: JobRecord, now: float) -> bool:
    """Held for 15 minutes. Nothing releases it, and it would keep its index."""
    return (
        job.status == "Held"
        and job.hold_reason_code != HELD_BY_USER
        and job.status_date is not None
        and now - job.status_date >= FAILED_WAIT_S
    )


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


def waiting_indexes(jobs: list[JobRecord], now: float) -> dict[int, str]:
    """Indexes that are not submitted again yet, and why.

    A job that read nothing points at the source or the file list, so its
    index waits at once. A setup failure is more often the worker, so the
    index waits only when it keeps failing.
    """
    waiting: dict[int, str] = {}
    failures: Counter[int] = Counter()
    for job in jobs:
        index = parse_job_index(job)
        if index is None or not _ended_recently(job, now):
            continue
        if job.exit_code == EXIT_NO_READS:
            waiting[index] = "no-reads"
        elif _is_setup(job):
            failures[index] += 1
            if failures[index] >= _INDEX_FAILURES:
                waiting.setdefault(index, "setup-wait")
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


def setup_stop(
    cell: PlannedCell, jobs: list[JobRecord], state: LoopState, now: float
) -> SetupStop | None:
    """The stop this link is under on this pass, or ``None`` when it may run."""
    failed = [
        job
        for job in jobs
        if _is_setup(job) and (job.status == "Held" or _ended_recently(job, now))
    ]
    saved = state.stopped.get(cell_key(cell.source, cell.dest))
    if saved is None:
        if not _setup_is_broken(cell, jobs, failed, now):
            return None
        return SetupStop(_setup_reason(failed), now)
    if any(
        job.status == "Running"
        and _started_after(job, saved.since)
        and now - (job.job_start_date or now) >= SETUP_WALL_S
        for job in jobs
    ):
        return None
    # The wait removed the jobs that were held before it, so these are probes.
    probes = [
        job
        for job in failed
        if job.status == "Held" or saved.probing(float(job.completion_date or 0))
    ]
    if saved.probing(now) and len(probes) >= _PROBE_JOBS:
        return SetupStop(_setup_reason(probes), now)
    return saved


def _setup_is_broken(
    cell: PlannedCell, jobs: list[JobRecord], failed: list[JobRecord], now: float
) -> bool:
    """Whether the failures point at the link, not at a worker or an index.

    One bad worker can fail many jobs and one bad file list can fail on many
    workers, so both are counted once. Only jobs that started lately are the
    other side: an older one may run with files from before an edit.
    """
    workers = {worker_node(job.remote_host) or job.id for job in failed}
    indexes = {parse_job_index(job) for job in failed}
    healthy = {
        worker_node(job.remote_host) or job.id
        for job in jobs
        if job.status == "Running" and (job.job_start_date or 0) > now - FAILED_WAIT_S
    }
    return (
        len(indexes) >= min(_STOP_WORKERS, cell.n_jobs)
        and len(workers) > len(healthy)
        and (len(workers) >= _STOP_WORKERS or len(failed) >= _STOP_FAILURES)
    )


def _started_after(job: JobRecord, since: float) -> bool:
    """Idle counts: it has yet to start."""
    if job.status == "Idle":
        return True
    return job.job_start_date is not None and job.job_start_date >= since


def _ended_recently(job: JobRecord, now: float) -> bool:
    """The schedd drops a failed job late, and ``submit.spool`` keeps it for days."""
    return (
        job.status == "Completed" and now - (job.completion_date or 0) < FAILED_WAIT_S
    )


def _is_setup(job: JobRecord) -> bool:
    if job.status == "Held":
        return any(token in (job.hold_reason or "") for token in _SETUP_TOKENS)
    if job.status != "Completed":
        return False
    if job.exit_code in SETUP_EXITS:
        return True
    if job.remote_wall_s is None or job.remote_wall_s >= SETUP_WALL_S:
        return False
    return not job.chirp_bytes_total and not job.chirp_achieved_rate


def _setup_reason(failed: list[JobRecord]) -> str:
    """The most common failure, and how widely it was seen."""
    kinds = Counter(
        "setup hold"
        if job.status == "Held"
        else f"setup exit {job.exit_code}"
        if job.exit_code in SETUP_EXITS
        else "setup ended at once, nothing read"
        for job in failed
    )
    workers = {worker_node(job.remote_host) or job.id for job in failed}
    return (
        f"{kinds.most_common(1)[0][0]} ({len(failed)} jobs, {len(workers)} workers)"
    )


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


def _stop_map(raw: object) -> dict[str, SetupStop]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, SetupStop] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not isinstance(value, dict):
            continue
        reason, since = value.get("reason"), value.get("since")
        if isinstance(reason, str) and reason and isinstance(since, (int, float)):
            out[key] = SetupStop(reason, float(since))
    return out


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
