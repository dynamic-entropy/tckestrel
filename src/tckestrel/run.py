"""Reconcile one tick and keep the foreground process alive."""

from __future__ import annotations

import fcntl
import json
import logging
import signal
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.chirp_cleanup import cleanup_prom_files
from tckestrel.campaign import CampaignError
from tckestrel.config import Config
from tckestrel.controller import (
    QUEUE_STATUS,
    CellAction,
    LoopError,
    LoopState,
    PendingRelease,
    absent_links,
    cell_key,
    commit_state,
    format_tick,
    jobs_in_queue,
    parse_job_index,
    plan_tick,
    setup_stop_reason,
    stopped_actions,
    waiting_indexes,
)
from tckestrel.desired import DesiredError, DesiredState, LiveConfig
from tckestrel.home import (
    HomeError,
    controller_path,
    job_dir,
    prepare_dir,
    remember_home,
    run_dir,
)
from tckestrel.matrix import MatrixError
from tckestrel.metrics import write_health_metrics, write_tick_metrics
from tckestrel.payload import Payload, PayloadError, ensure_payload
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing, plan_for_cells
from tckestrel.prepare import PrepareError, prepare_missing
from tckestrel.prom_read import attach_prom, campaign_run_ids
from tckestrel.render import RenderError, link_id, workload_seed
from tckestrel.resolve import ResolveError, cache_file, default_backend
from tckestrel.scheduler import (
    JobBackend,
    JobRecord,
    JobSpec,
    SchedulerError,
    open_backend,
    scoped_job_id,
)
from tckestrel.submit import (
    SubmitError,
    format_submit,
    iter_chunks,
    render_slot,
    submit_plan,
)

log = logging.getLogger(__name__)

# Flat pause after a pass. The next pass starts when this sleep ends.
RECONCILE_SLEEP_S = 60.0
# Rewrite every list this long after the last rewrite, even when nothing changed.
PREPARE_INTERVAL_S = 3600.0


def _log_tick(actions: list[CellAction]) -> None:
    for line in format_tick(actions).splitlines():
        log.info("%s", line)


def state_path(config: Config) -> Path:
    return run_dir(config.home) / "loop_state.json"


def load_state(path: Path, now: float) -> LoopState:
    if not path.is_file():
        return LoopState(started_at=now)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return LoopState(started_at=now)
    return LoopState.from_json(raw, now)


def save_state(path: Path, state: LoopState) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state.to_json(), indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


@dataclass(frozen=True)
class TickResult:
    """One reconcile. ``live_jobs`` is the queue, without schedd history."""

    actions: list[CellAction]
    live_jobs: list[JobRecord]


_RATE_TOLERANCE = 1e-9


def submit_directory(
    state: LoopState, home: Path, source: str, dest: str, index: int
) -> Path:
    """A fresh initialdir for one submit. The previous directory stays put."""
    state.next_generation += 1
    return job_dir(home, source, dest, index) / str(state.next_generation)


def _rate_differs(state: LoopState, target_rate_gbps: float) -> bool:
    saved = state.applied_target_rate_gbps
    if saved is None:
        return True
    return abs(saved - target_rate_gbps) > _RATE_TOLERANCE


def _rate_handoff_due(state: LoopState, config: Config) -> bool:
    return bool(state.reset_ids) or _rate_differs(state, config.plan.target_rate_gbps)


def run_tick(
    config: Config,
    cells: list[PlannedCell],
    condor: object,
    state: LoopState,
    now: float,
    submit_one: Callable[[str, str, int], JobSpec],
) -> TickResult:
    """Reconcile the live queue, decide, remove faults, submit the deficit."""
    queued = _queue(condor, config.campaign_id)
    pending = list(state.reset_ids)
    present = {job.id for job in queued}
    state.reset_ids = [item for item in pending if item.id in present]
    if pending and not state.reset_ids:
        if state.handoff_rate_gbps is not None:
            state.applied_target_rate_gbps = state.handoff_rate_gbps
        state.handoff_rate_gbps = None
    live = attach_prom(
        _hold_pending(jobs_in_queue(queued), state, config.campaign_id),
        config.submit.prom_path,
    )
    _remove_absent(condor, config.campaign_id, cells, live)
    absent = set(absent_links(cells, live))
    visible = [job for job in live if (job.source, job.dest) not in absent]
    # Before submit. A job started during this pass can put its .prom file
    # before the pass ends, and that id is not in the queue snapshot yet.
    live_ids = {job.job_id for job in live if job.job_id}
    prom_dir = Path(config.submit.prom_path)
    cleanup_prom_files(
        prom_dir,
        live_ids,
        only_run_ids=campaign_run_ids(cells, live),
        campaign_id=config.campaign_id,
        seen_job_ids=set(state.prom_job_ids),
    )
    # A legacy id is remembered until its file is gone. A failed unlink would
    # otherwise drop the id, and the next tick would no longer select it.
    stuck = [
        key
        for key in state.prom_job_ids
        if key not in live_ids and (prom_dir / f"xrdhover_{key}.prom").is_file()
    ]
    state.prom_job_ids = sorted(live_ids.union(stuck))
    if _rate_handoff_due(state, config):
        actions = _rate_handoff(config, cells, visible, state, now, condor, submit_one)
    else:
        actions = plan_tick(cells, visible, state, now)
        _apply(condor, actions, state, now, submit_one)
    return TickResult(actions=actions, live_jobs=live)


def _rate_handoff(
    config: Config,
    cells: list[PlannedCell],
    visible: list[JobRecord],
    state: LoopState,
    now: float,
    condor: object,
    submit_one: Callable[[str, str, int], JobSpec],
) -> list[CellAction]:
    """Submit the new indexes, then remove the jobs saved before that submit.

    A failed submit leaves ``handoff_rate_gbps`` set. The next pass then
    continues: a queued job that was not saved is one this handoff submitted.

    A same-pass replenish would see the pre-submit queue and submit again.
    The rate those jobs were submitted with is stored once the saved ids
    have left the schedd. A newer config rate waits until that store.
    """
    from tckestrel.render import run_id_for

    started = (
        state.handoff_rate_gbps is not None
        and abs(state.handoff_rate_gbps - config.plan.target_rate_gbps)
        <= _RATE_TOLERANCE
    )
    if (
        _rate_differs(state, config.plan.target_rate_gbps)
        and not state.reset_ids
        and not started
    ):
        state.handoff_rate_gbps = config.plan.target_rate_gbps
        for job in visible:
            if job.status not in QUEUE_STATUS:
                continue
            index = parse_job_index(job)
            state.reset_ids.append(
                PendingRelease(
                    id=job.id,
                    source=job.source,
                    dest=job.dest,
                    index=index if index is not None else -1,
                )
            )
        save_state(state_path(config), state)
    reset_ids = {item.id for item in state.reset_ids}
    kept: set[tuple[str, str, int]] = set()
    for job in visible:
        if job.id in reset_ids or job.status not in QUEUE_STATUS:
            continue
        index = parse_job_index(job)
        if index is None or index < 0:
            continue
        kept.add((job.source, job.dest, index))
    held = {
        (item.source, item.dest, item.index)
        for item in state.pending_release
        if item.index >= 0
    }
    actions: list[CellAction] = []
    for cell in cells:
        jobs = [
            job
            for job in visible
            if job.source == cell.source and job.dest == cell.dest
        ]
        key = cell_key(cell.source, cell.dest)
        stop_reason = state.stopped.get(key) or setup_stop_reason(
            jobs, state, cell.source, cell.dest
        )
        if stop_reason:
            indexes: tuple[int, ...] = ()
        else:
            waiting = waiting_indexes(jobs, now)
            indexes = tuple(
                index
                for index in range(_submit_limit_for(cell))
                if (cell.source, cell.dest, index) not in kept
                and (cell.source, cell.dest, index) not in held
                and index not in waiting
            )
        remove = tuple(
            item.id
            for item in state.reset_ids
            if item.source == cell.source and item.dest == cell.dest
        )
        actions.append(
            CellAction(
                source=cell.source,
                dest=cell.dest,
                run_id=run_id_for(cell.source, cell.dest),
                target_gbps=cell.rate_gbps,
                n_target=cell.n_jobs,
                n_idle=sum(1 for job in jobs if job.status == "Idle"),
                n_running=sum(1 for job in jobs if job.status == "Running"),
                n_held=sum(1 for job in jobs if job.status == "Held"),
                n_inflight=sum(
                    1
                    for job in jobs
                    if job.status in QUEUE_STATUS and job.status != "Held"
                ),
                achieved_gbps=0.0,
                credited_gbps=0.0,
                submit_n=len(indexes),
                job_indexes=indexes,
                remove=remove,
                stop_reason=stop_reason,
                reason="stopped" if stop_reason else "rate",
            )
        )
    _apply(condor, actions, state, now, submit_one, submit_first=True)
    if not state.reset_ids and state.handoff_rate_gbps is not None:
        state.applied_target_rate_gbps = state.handoff_rate_gbps
        state.handoff_rate_gbps = None
    return actions


def _submit_limit_for(cell: PlannedCell) -> int:
    """Indexes this handoff may submit. Matches the replenish list check."""
    if cell.lists_known:
        return min(cell.n_jobs, len(cell.file_slices))
    return cell.n_jobs


def _remove_absent(
    condor: object,
    campaign_id: str,
    cells: list[PlannedCell],
    jobs: list[JobRecord],
) -> None:
    remover = getattr(condor, "remove", None)
    for source, dest in absent_links(cells, jobs):
        if remover is None:
            raise LoopError("job backend cannot remove a link")
        remover(campaign_id, source, dest)


def _queue(condor: object, campaign_id: str) -> list[JobRecord]:
    """Every job the schedd still lists, including Removed."""
    query = getattr(condor, "query", None)
    if query is None:
        raise LoopError("job backend has no query")
    return list(query(campaign_id))


def _reconcile(condor: object, campaign_id: str) -> list[JobRecord]:
    """Return jobs that still hold a slot, plus a Completed job not yet in history.

    ``condor_q`` can still list a job as Removed while the schedd finishes
    ``condor_rm``. That status is not a slot. A job removed because its
    submitted list could not be read stays in ``pending_release`` until this
    query no longer lists its id.
    """
    return jobs_in_queue(_queue(condor, campaign_id))


def _drop_finished_releases(state: LoopState, queued: list[JobRecord]) -> None:
    """Forget a marked job once the schedd no longer lists it."""
    present = {job.id for job in queued}
    state.pending_release = [
        item for item in state.pending_release if item.id in present
    ]


def _hold_pending(
    live: list[JobRecord], state: LoopState, campaign_id: str
) -> list[JobRecord]:
    """Keep a marked index occupied while its id is still pending.

    The queue read may already have dropped Removed, or the remove may have
    taken the id out of a test backend. The index stays taken either way.
    """
    occupying = {job.id for job in live if job.status in QUEUE_STATUS}
    held: list[JobRecord] = []
    for item in state.pending_release:
        if item.id in occupying:
            continue
        held.append(
            JobRecord(
                id=item.id,
                status="Running",
                dest=item.dest,
                source=item.source,
                campaign_id=campaign_id,
                run_id=f"{item.source}__{item.dest}",
                job_id=(
                    scoped_job_id(
                        f"{item.source}__{item.dest}", campaign_id, item.index
                    )
                    if item.index >= 0
                    else f"{item.source}__{item.dest}__{item.index}"
                ),
            )
        )
    return live + held


def _commit_slots(
    state: LoopState,
    slots: list[tuple[CellAction, int]],
    now: float,
) -> None:
    """Stamp only the slots whose chunk has returned."""
    grouped: dict[int, tuple[CellAction, list[int]]] = {}
    order: list[int] = []
    for action, index in slots:
        key = id(action)
        if key not in grouped:
            grouped[key] = (action, [])
            order.append(key)
        grouped[key][1].append(index)
    partials = [
        replace(action, job_indexes=tuple(indexes))
        for action, indexes in (grouped[key] for key in order)
    ]
    if partials:
        commit_state(state, partials, now)


def _apply(
    condor: object,
    actions: list[CellAction],
    state: LoopState,
    now: float,
    submit_one: Callable[[str, str, int], JobSpec],
    *,
    submit_first: bool = False,
) -> None:
    """Remove, then submit, across the whole pass.

    A rate handoff (``submit_first``) submits every chunk before any
    ``condor_rm``. A same-pass read of the queue must not see the old jobs
    gone and submit those slots again.
    """
    remover = getattr(condor, "remove_jobs", None)

    def remove_all() -> None:
        ids = [job_id for action in actions for job_id in action.remove]
        if not ids:
            return
        if remover is None:
            raise LoopError("job backend cannot remove individual jobs")
        remover(ids)

    def collect() -> list[tuple[CellAction, int, JobSpec]]:
        return [
            (action, index, submit_one(action.source, action.dest, index))
            for action in actions
            for index in action.job_indexes
        ]

    def flush(slots: list[tuple[CellAction, int, JobSpec]]) -> None:
        if not slots:
            return
        submit_many = getattr(condor, "submit_many", None)
        if submit_many is None:
            raise LoopError("job backend cannot submit a batch")
        for chunk in iter_chunks(slots):
            submit_many([spec for _action, _index, spec in chunk])
            _commit_slots(
                state,
                [(action, index) for action, index, _spec in chunk],
                now,
            )

    def finish() -> None:
        idle = [action for action in actions if not action.job_indexes]
        if idle:
            commit_state(state, idle, now)

    if submit_first:
        flush(collect())
        finish()
        remove_all()
    else:
        remove_all()
        flush(collect())
        finish()


@dataclass
class PassHealth:
    """Whether passes finish. Written after each pass for alerts and ``status``."""

    failures: int = 0
    error: str = ""
    finished_at: float = 0.0
    succeeded_at: float | None = None


def health_path(home: Path) -> Path:
    return run_dir(home) / "last_pass.json"


def load_health(home: Path) -> PassHealth | None:
    try:
        raw = json.loads(health_path(home).read_text(encoding="utf-8"))
        return PassHealth(
            failures=int(raw["failures"]),
            error=str(raw["error"]),
            finished_at=float(raw["finished_at"]),
            succeeded_at=None if raw["succeeded_at"] is None else float(raw["succeeded_at"]),
        )
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _record_pass(
    config: Config, health: PassHealth, now: float, exc: Exception | None
) -> None:
    """Count this pass, and write the result. A failed write is only logged."""
    health.finished_at = now
    if exc is None:
        if health.failures:
            log.info("pass succeeded after %s failed", health.failures)
        health.failures = 0
        health.error = ""
        health.succeeded_at = now
    else:
        health.failures += 1
        health.error = str(exc) or exc.__class__.__name__
    try:
        path = health_path(config.home)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(asdict(health)) + "\n", encoding="utf-8")
        tmp.replace(path)
        write_health_metrics(
            config, failures=health.failures, succeeded_at=health.succeeded_at
        )
    except OSError as error:
        log.warning("pass result was not written: %s", error)


# Failures a pass expects from the schedd, the catalog, or the disk. Anything
# else is a bug, so its traceback is logged too.
_PASS_ERRORS = (
    SchedulerError,
    SubmitError,
    ResolveError,
    RenderError,
    PayloadError,
    PlanError,
    LoopError,
    CampaignError,
    OSError,
)


class _Stop(Exception):
    """SIGTERM or SIGINT arrived outside a tick."""


def _one_pass(
    config: Config,
    cells: list[PlannedCell],
    backend: JobBackend,
    *,
    validate: bool,
    clock: Callable[[], float],
    desired: DesiredState | None = None,
    config_rejected: bool = False,
) -> None:
    active = desired.config if desired is not None and desired.config is not None else config
    now = clock()
    path = state_path(active)
    state = load_state(path, now)
    state.config_rejected = config_rejected
    if desired is not None and desired.state == "paused":
        _record(active, backend, state, now, [])
        return
    if desired is not None and desired.state == "stopped":
        stop_reason = desired.reason or "stopped"
        try:
            live = _reconcile(backend, active.campaign_id)
        except (SchedulerError, LoopError, OSError) as exc:
            removed = _stop_campaign(backend, active.campaign_id)
            log.warning("queue query failed (%s); removed %s jobs", exc, removed)
            actions = stopped_actions(
                [(cell.source, cell.dest, cell.rate_gbps) for cell in desired.cells],
                [],
                stop_reason=stop_reason,
            )
            save_state(path, state)
            _write_queue_metrics(active, [], actions, state, now)
            return
        actions = stopped_actions(
            [(cell.source, cell.dest, cell.rate_gbps) for cell in desired.cells],
            live,
            stop_reason=stop_reason,
        )
        if live:
            _stop_campaign(backend, active.campaign_id)
            try:
                live = _reconcile(backend, active.campaign_id)
            except (SchedulerError, LoopError, OSError) as exc:
                log.warning("queue query failed after remove (%s)", exc)
                live = []
        save_state(path, state)
        _emit(active, live, actions, state, now)
        return
    binary: Payload | None = None
    catalog = None
    store = None
    site = None

    def submit_one(source: str, dest: str, index: int) -> JobSpec:
        nonlocal binary, catalog, store
        cell = next(row for row in cells if row.source == source and row.dest == dest)
        if binary is None:
            binary = ensure_payload(active)
        if catalog is None or store is None:
            catalog = default_backend()
            store = PrefixCache(cache_file(active))
        out_dir = submit_directory(state, active.home, source, dest, index)
        save_state(state_path(active), state)
        prepared = render_slot(
            active,
            source,
            dest,
            job_id=scoped_job_id(link_id(source, dest), active.campaign_id, index),
            out_dir=out_dir,
            backend=catalog,
            cache=store,
            site_map=site,
            payload=binary,
            validate=validate,
            cell=cell,
            seed=workload_seed(index),
            index=index,
        )
        return prepared.spec

    refresh = desired is not None and _refresh_due(state, now)
    prepared_before = state.prepared_at
    with _prepare_lock(active.home):
        held: dict[str, set[str]] = {}
        blocked: set[str] = set()
        if desired is not None:
            queued = _queue(backend, active.campaign_id)
            pending_before = [item.id for item in state.pending_release]
            _drop_finished_releases(state, queued)
            held, lost = _held_lfns(active.home, jobs_in_queue(queued))
            blocked = _release_unreadable(backend, lost, state)
            if [item.id for item in state.pending_release] != pending_before:
                save_state(path, state)
            blocked.update(item.source for item in state.pending_release)
            cells = _running_cells(
                active,
                desired,
                refresh=refresh,
                state=state,
                now=now,
                held=held,
                blocked_sources=blocked,
            )
        else:
            cells = build_plan(active)
        if state.prepared_at != prepared_before:
            save_state(path, state)
        try:
            tick = run_tick(active, cells, backend, state, now, submit_one)
        except Exception:
            # Chunks that did land are already recorded. Keep that record.
            try:
                save_state(path, state)
            except OSError as exc:
                log.warning("loop state was not saved: %s", exc)
            raise
    save_state(path, state)
    _emit(active, tick.live_jobs, tick.actions, state, now)


@contextmanager
def _instance_lock(home: Path) -> Iterator[None]:
    """Hold the run for the life of this process.

    A second ``tckestrel run`` finds the lock busy and exits.
    """
    directory = run_dir(home)
    directory.mkdir(parents=True, exist_ok=True)
    handle = (directory / "tckestrel.lock").open("a", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        handle.close()
        raise LoopError("tckestrel run is already running") from exc
    try:
        yield
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


@contextmanager
def _prepare_lock(home: Path) -> Iterator[None]:
    """Hold this campaign until the pass has finished submitting.

    One process cannot delete ``job_N.csv`` while another is still reading
    those files into a submit. The queue is read inside this lock, so that
    submit's files are reserved before any list is replaced.
    """
    directory = run_dir(home)
    directory.mkdir(parents=True, exist_ok=True)
    handle = (directory / "prepare.lock").open("a", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


def _lfn_from_submitted_path(text: str) -> str:
    """LFN inside a ``files_<index>.txt`` path.

    The submitted line is a pinned path such as ``/eos/cms/store/...``.
    The catalog key is the ``/store/...`` suffix.
    """
    line = text.strip()
    if not line or line.startswith("#"):
        return ""
    at = line.find("/store/")
    if at >= 0:
        return line[at:]
    return line if line.startswith("/") else ""


def _held_lfns(
    home: Path, jobs: list[JobRecord]
) -> tuple[dict[str, set[str]], list[JobRecord]]:
    """LFNs a job still in the queue was submitted with, by source.

    Completed jobs are not included. Their files can be assigned again.
    The list is queued jobs whose ``files_<index>.txt`` is missing or
    unreadable. The caller marks those jobs for removal. Their source stays
    unprepared, and the index stays occupied, until a later queue query no
    longer lists the id. A ``job_N.csv`` on disk is not a substitute for
    that file.
    """
    from tckestrel.controller import QUEUE_STATUS, parse_job_index
    from tckestrel.home import job_dir

    held: dict[str, set[str]] = {}
    lost: list[JobRecord] = []
    for job in jobs:
        if job.status not in QUEUE_STATUS:
            continue
        index = parse_job_index(job)
        if index is None:
            continue
        root = Path(job.iwd) if job.iwd else job_dir(home, job.source, job.dest, index)
        path = root / f"files_{index}.txt"
        if not path.is_file():
            lost.append(job)
            log.warning(
                "prepare: %s,%s index %s is in the queue and has no %s",
                job.source,
                job.dest,
                index,
                path.name,
            )
            continue
        bucket = held.setdefault(job.source, set())
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            lost.append(job)
            log.warning(
                "prepare: %s,%s index %s is in the queue and %s could not be read (%s)",
                job.source,
                job.dest,
                index,
                path.name,
                exc,
            )
            continue
        for line in text.splitlines():
            lfn = _lfn_from_submitted_path(line)
            if lfn:
                bucket.add(lfn)
    return held, lost


def _remember_pending(state: LoopState, jobs: list[JobRecord]) -> set[str]:
    """Record each id. A later pass drops it once the queue no longer lists it.

    The returned set is sources whose index could not be parsed. Those stay
    blocked for this pass only.
    """
    from tckestrel.controller import parse_job_index

    known = {item.id for item in state.pending_release}
    blocked_now: set[str] = set()
    for job in jobs:
        index = parse_job_index(job)
        if index is None or job.id in known:
            if index is None:
                blocked_now.add(job.source)
            continue
        state.pending_release.append(
            PendingRelease(
                id=job.id, source=job.source, dest=job.dest, index=index
            )
        )
        known.add(job.id)
    return blocked_now


def _release_unreadable(
    backend: object, jobs: list[JobRecord], state: LoopState
) -> set[str]:
    """Mark queued jobs whose submitted file list cannot be read.

    The returned set is sources that still have such a job. Prepare skips
    those sources. Once ``remove_jobs`` has been called, every requested id
    is recorded, including when the count is short or the call raises: the
    schedd may already have accepted some of them. The caller writes that
    record before prepare or the next queue query, and keeps the source
    unprepared and the index occupied until a later query no longer lists
    the id.
    """
    if not jobs:
        return set()
    sources = {job.source for job in jobs}
    remover = getattr(backend, "remove_jobs", None)
    if remover is None:
        log.warning(
            "prepare: cannot remove %s jobs whose submitted file list could not be read",
            len(jobs),
        )
        return sources
    try:
        removed = remover([job.id for job in jobs])
    except (SchedulerError, LoopError, OSError) as exc:
        _remember_pending(state, jobs)
        log.warning(
            "prepare: could not remove jobs whose submitted file list could not be read (%s)",
            exc,
        )
        return sources
    blocked_now = _remember_pending(state, jobs)
    if not isinstance(removed, int) or removed < len(jobs):
        log.warning(
            "prepare: marked %s of %s jobs for removal; leaving those sources unprepared",
            removed if isinstance(removed, int) else 0,
            len(jobs),
        )
        return sources
    from tckestrel.controller import parse_job_index

    for job in jobs:
        log.warning(
            "prepare: removed %s,%s index %s; its submitted file list could not be read",
            job.source,
            job.dest,
            parse_job_index(job),
        )
    return blocked_now


def _refresh_due(state: LoopState, now: float) -> bool:
    """Whether this pass rewrites every list.

    An edit does not. Only the links it leaves short of files are prepared:
    a new link, a higher rate, longer jobs, or different data tiers.
    """
    return state.prepared_at is None or now - state.prepared_at >= PREPARE_INTERVAL_S


def _drop_removed_links(lists: Path, rows: list[tuple[str, str, float]]) -> None:
    """Delete the lists of links that left the matrix.

    A link that comes back is then prepared from the catalog, and not from
    lists that stopped being refreshed. A queued job reads its own copy.
    """
    from tckestrel.prepare import drop_job_lists

    wanted = {f"{source}__{dest}" for source, dest, _rate in rows}
    if not lists.is_dir():
        return
    removed = [
        tuple(child.name.split("__", 1))
        for child in lists.iterdir()
        if child.is_dir() and "__" in child.name and child.name not in wanted
    ]
    drop_job_lists(lists, removed)


def _running_cells(
    config: Config,
    desired: DesiredState,
    *,
    refresh: bool = False,
    state: LoopState | None = None,
    now: float = 0.0,
    held: dict[str, set[str]] | None = None,
    assign_lists: bool = True,
    blocked_sources: set[str] | None = None,
) -> list[PlannedCell]:
    rows = [(cell.source, cell.dest, cell.rate_gbps) for cell in desired.cells]
    blocked = blocked_sources or set()
    open_rows = [row for row in rows if row[0] not in blocked]
    unread: set[str] = set()
    selection: dict | None = None
    unresolved = False
    if assign_lists:
        _drop_removed_links(prepare_dir(config.home), rows)
    from tckestrel.prepare import (
        drop_job_lists,
        expand_dataset_selection,
        guard_dataset_lists,
        load_selection,
        record_complete_links,
        short_cells,
    )

    try:
        resolved: dict[tuple[str, str], tuple[str, ...]] = {}
        if config.prepare.datasets:
            from tckestrel.matrix import MatrixError, load_cells

            try:
                universe = [
                    (cell.source, cell.dest, cell.rate_gbps)
                    for cell in load_cells(config.matrix)
                ]
            except MatrixError as exc:
                raise PrepareError(str(exc)) from exc
            resolved = load_selection(config, rows, universe=universe)
        selection = expand_dataset_selection(rows, resolved)
        guard_dataset_lists(prepare_dir(config.home), selection)
    except PrepareError as exc:
        log.warning("prepare: %s", exc)
        if exc.pairs and selection:
            drop_job_lists(prepare_dir(config.home), exc.pairs)
        else:
            selection = None
            unresolved = True
    if refresh and not unresolved and assign_lists and open_rows:
        log.info("prepare: refreshing file lists")
        try:
            if selection:
                _prepare_refresh(config, open_rows, selection, held or {}, unread)
        except PrepareError as exc:
            log.warning("prepare: %s", exc)
        else:
            # A blocked source has not been rewritten. Leave the marker due
            # so the next pass still refreshes it. Stamping here would make
            # that source wait until the following hour.
            if state is not None and not blocked:
                state.prepared_at = now
    if selection and assign_lists and open_rows:
        try:
            record_complete_links(
                prepare_dir(config.home),
                open_rows,
                duration_s=config.plan.duration_s,
                target_rate_gbps=config.plan.target_rate_gbps,
                datasets=selection,
                rate_sets=config.plan.rate_sets,
            )
        except PrepareError as exc:
            log.warning("prepare: %s", exc)
        try:
            pending = short_cells(
                prepare_dir(config.home),
                open_rows,
                duration_s=config.plan.duration_s,
                target_rate_gbps=config.plan.target_rate_gbps,
                rate_sets=config.plan.rate_sets,
            )
        except PrepareError as exc:
            log.warning("prepare: %s", exc)
            pending = []
        # A source with no read disk was skipped during refresh. Do not open
        # another database connection to look it up again.
        pending = [row for row in pending if row[0] not in unread]
        if pending:
            try:
                _prepare_short(
                    config, pending, datasets=selection, held=held, unread=unread
                )
            except PrepareError as exc:
                log.warning("prepare: %s", exc)
    planned = plan_for_cells(config, list(desired.cells))
    if unresolved:
        return [replace(cell, file_slices=()) for cell in planned]
    if selection:
        from tckestrel.prepare import dataset_column_matches

        planned = [
            cell
            if dataset_column_matches(
                prepare_dir(config.home),
                cell.source,
                cell.dest,
                selection.get((cell.source, cell.dest), ()),
            )
            else replace(cell, file_slices=())
            for cell in planned
        ]
    if unread:
        planned = [
            replace(cell, file_slices=()) if cell.source in unread else cell
            for cell in planned
        ]
    return planned


def _ensure_file_lists(config: Config) -> None:
    """Replace job lists from the database.

    Lists already on disk are removed without being opened.
    """
    from tckestrel.matrix import load_cells
    from tckestrel.prepare import expand_dataset_selection, log_step

    rows = [
        (cell.source, cell.dest, cell.rate_gbps) for cell in load_cells(config.matrix)
    ]
    prepare_dir(config.home).mkdir(parents=True, exist_ok=True)
    resolved: dict[tuple[str, str], tuple[str, ...]] = {}
    if config.prepare.datasets:
        from tckestrel.prepare import load_selection

        resolved = load_selection(config, rows)
    selection = expand_dataset_selection(rows, resolved)
    log_step(
        f"querying the Rucio database; lists already in {prepare_dir(config.home)} "
        "are removed unread"
    )
    _discard_job_lists(prepare_dir(config.home), rows)
    _prepare_short(config, rows, datasets=selection)


def _discard_job_lists(
    lists: Path, rows: list[tuple[str, str, float]]
) -> None:
    """Unlink job lists and links.csv. Directory names only; file bodies stay unread."""
    for source, dest, _rate in rows:
        directory = lists / f"{source}__{dest}"
        if not directory.is_dir():
            continue
        for path in list(directory.glob("job_*.csv")) + list(directory.glob("*.csv.tmp")):
            path.unlink()
    for name in ("links.csv", "links.csv.tmp"):
        path = lists / name
        if path.is_file():
            path.unlink()


def _prepare_refresh(
    config: Config,
    rows: list[tuple[str, str, float]],
    datasets: dict,
    held: dict[str, set[str]] | None = None,
    unread: set[str] | None = None,
) -> None:
    """Replace on-disk lists from the database. Jobs already queued stay as they are.

    A running, idle, or held job keeps the list it was submitted with. This
    does not remove jobs and does not edit a job in the queue. The next
    submit of an index reads the new file.

    The query finishes before any ``job_N.csv`` is replaced. LFNs in
    ``held`` stay with the job that was submitted with them and are not
    written into any index. When the catalog cannot fill a link, every link
    of that source keeps the lists it has, because links of one source share
    files. Other sources are rewritten. The short source is tried again at
    the next refresh.
    """
    from tckestrel.prepare import (
        BYTES_PER_JOB,
        assign_cells,
        load_default_env,
        log_step,
        write_prepare,
    )
    from tckestrel.rucio_db import OracleCatalog, RucioDbError, connect_rucio

    load_default_env(config.source_path or Path(config.matrix))
    log_step("connecting to the Rucio database")
    try:
        connection = connect_rucio()
    except RucioDbError as exc:
        raise PrepareError(str(exc)) from exc
    log_step("connected")
    try:
        catalog = OracleCatalog(connection, progress=log_step)
        assigned = assign_cells(
            rows,
            catalog,
            duration_s=config.plan.duration_s,
            target_rate_gbps=config.plan.target_rate_gbps,
            datasets=datasets,
            held=held,
            rate_sets=config.plan.rate_sets,
            unread=unread,
        )
    except Exception as exc:
        raise PrepareError(str(exc)) from exc
    finally:
        connection.close()
    short = [cell for cell in assigned if cell.shortfall]
    if short:
        names = ", ".join(f"{cell.source},{cell.dest}" for cell in short)
        kept = {cell.source for cell in short}
        log.warning(
            "prepare: shortfall for %s; left the lists of %s on disk",
            names,
            ", ".join(sorted(kept)),
        )
        assigned = [cell for cell in assigned if cell.source not in kept]
        if not assigned:
            return
    lists = prepare_dir(config.home)
    log_step(f"writing file lists under {lists}")
    label = (
        assigned[0].bytes_label()
        if assigned and assigned[0].targets
        else BYTES_PER_JOB
    )
    write_prepare(
        lists,
        assigned,
        label,
        target_rate_gbps=config.plan.target_rate_gbps,
        retain_other_rows=True,
    )
    log_step("wrote file lists")


def _prepare_short(
    config: Config,
    rows: list[tuple[str, str, float]],
    datasets: dict | None = None,
    held: dict[str, set[str]] | None = None,
    unread: set[str] | None = None,
) -> None:
    from tckestrel.prepare import load_default_env, log_step, selection_for
    from tckestrel.rucio_db import OracleCatalog, RucioDbError, connect_rucio

    load_default_env(config.source_path or Path(config.matrix))
    log_step("connecting to the Rucio database")
    try:
        connection = connect_rucio()
    except RucioDbError as exc:
        raise PrepareError(str(exc)) from exc
    log_step("connected")
    try:
        catalog = OracleCatalog(connection, progress=log_step)
        chosen = datasets if datasets is not None else selection_for(config, catalog, rows)
        prepare_missing(
            prepare_dir(config.home),
            rows,
            catalog,
            duration_s=config.plan.duration_s,
            target_rate_gbps=config.plan.target_rate_gbps,
            datasets=chosen,
            held=held,
            rate_sets=config.plan.rate_sets,
            unread=unread,
        )
    except PrepareError:
        raise
    except Exception as exc:
        # The database can fail while rows are being read. The lists already
        # on disk stay in use.
        raise PrepareError(f"{exc.__class__.__name__}: {exc}") from exc
    finally:
        connection.close()


def _stop_campaign(backend: JobBackend, campaign_id: str) -> int:
    remover = getattr(backend, "remove", None)
    if remover is None:
        raise LoopError("job backend cannot remove a campaign")
    removed = remover(campaign_id)
    return removed if isinstance(removed, int) else 0


def _record(
    config: Config,
    backend: JobBackend,
    state: LoopState,
    now: float,
    actions: list[CellAction],
) -> None:
    live = _reconcile(backend, config.campaign_id)
    save_state(state_path(config), state)
    _emit(config, live, actions, state, now)


def _write_queue_metrics(
    config: Config,
    live: list[JobRecord],
    actions: list[CellAction],
    state: LoopState,
    now: float,
) -> None:
    """Write the queue gauges without a cell line.

    A failed query has no per-cell counts to log. The file still has to drop
    the statuses those jobs no longer hold.
    """
    try:
        inventory, decision = write_tick_metrics(config, live, actions, state, now)
    except OSError as exc:
        log.warning("metrics: %s", exc)
    else:
        log.info("metrics %s", inventory)
        log.info("metrics %s", decision)


def _emit(
    config: Config,
    live: list[JobRecord],
    actions: list[CellAction],
    state: LoopState,
    now: float,
) -> None:
    _write_queue_metrics(config, live, actions, state, now)
    _log_tick(actions)


def _fail(exc: BaseException, code: int) -> int:
    log.error("%s", exc)
    return code


def _prepare_plan(config: Config) -> list[PlannedCell] | int:
    """Replace the job lists and build the plan. An int is an exit code."""
    try:
        _ensure_file_lists(config)
        cells = build_plan(config)
    except (PlanError, MatrixError, CampaignError, PrepareError) as exc:
        return _fail(exc, 2)
    if not cells:
        log.error("plan has no cells")
        return 2
    if has_missing(cells):
        log.error("one or more cells have no links.csv row or job list")
        return 2
    return cells




def run_command(
    config_path: str | None,
    *,
    run_once: bool,
    dry_run: bool,
    validate: bool,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> int:
    try:
        home = remember_home()
    except HomeError as exc:
        return _fail(exc, 2)
    live = LiveConfig(home, controller_path(home, config_path))
    if run_once:
        try:
            adopted_once = live.start()
        except DesiredError as exc:
            return _fail(exc, 2)
        active = adopted_once.config
        assert active is not None
        if adopted_once.state == "paused":
            log.info("paused %s %s", adopted_once.name, adopted_once.reason)
            print("queued 0  written 0")
            return 0
        if adopted_once.state == "stopped":
            if dry_run:
                log.info("stopped %s %s", adopted_once.name, adopted_once.reason)
                print("removed 0")
                return 0
            try:
                removed = _stop_campaign(open_backend(active), active.campaign_id)
            except (SchedulerError, LoopError, OSError) as exc:
                return _fail(exc, 1)
            log.info("stopped %s %s", adopted_once.name, adopted_once.reason)
            print(f"removed {removed}")
            return 0
        with _prepare_lock(active.home):
            prepared = _prepare_plan(active)
            if isinstance(prepared, int):
                return prepared
            try:
                condor = None if dry_run else open_backend(active)
                jobs = submit_plan(
                    active,
                    condor=condor,
                    validate=validate,
                    submit=not dry_run,
                )
            except (
                SubmitError,
                SchedulerError,
                ResolveError,
                RenderError,
                PayloadError,
                OSError,
            ) as exc:
                return _fail(exc, 1)
        print("\n".join(format_submit(job) for job in jobs))
        queued = sum(1 for job in jobs if job.result is not None)
        print(f"queued {queued}  written {len(jobs)}")
        return 0

    cells: list[PlannedCell] = []

    try:
        instance = _instance_lock(home)
        instance.__enter__()
    except LoopError as exc:
        return _fail(exc, 2)

    in_pass = False
    stop = False

    def _handle(signum: int, frame: object) -> None:
        nonlocal stop
        stop = True
        if not in_pass:
            raise _Stop
        log.info("stopping when this pass ends")

    previous_term = signal.signal(signal.SIGTERM, _handle)
    previous_int = signal.signal(signal.SIGINT, _handle)
    try:
        # A signal waits while a version is being saved.
        in_pass = True
        try:
            adopted = live.start()
        except DesiredError as exc:
            return _fail(exc, 2)
        finally:
            in_pass = False
        if stop:
            return 0
        config = adopted.config
        assert config is not None
        try:
            backend = open_backend(config)
        except _Stop:
            return 0
        log.info("desired %s %s", adopted.name, adopted.state)
        previous_run = load_health(home)
        health = PassHealth(
            succeeded_at=previous_run.succeeded_at if previous_run else None
        )
        first = True
        while True:
            in_pass = True
            try:
                if not first:
                    previous = adopted.name
                    adopted = live.poll()
                    if adopted.name != previous:
                        log.info("desired %s %s", adopted.name, adopted.state)
                first = False
                _one_pass(
                    config,
                    cells,
                    backend,
                    validate=validate,
                    clock=clock,
                    desired=adopted,
                    config_rejected=bool(live.error),
                )
                _record_pass(adopted.config or config, health, clock(), None)
            except _Stop:
                return 0
            except Exception as exc:
                # Jobs already queued keep running. The next pass reads the
                # queue again, so nothing is submitted twice.
                _record_pass(adopted.config or config, health, clock(), exc)
                log.error(
                    "pass failed (%s in a row), next try in %g s: %s",
                    health.failures,
                    RECONCILE_SLEEP_S,
                    health.error,
                    exc_info=not isinstance(exc, _PASS_ERRORS),
                )
            finally:
                in_pass = False
            if stop:
                return 0
            try:
                sleep(RECONCILE_SLEEP_S)
            except _Stop:
                return 0
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_int)
        instance.__exit__(None, None, None)
