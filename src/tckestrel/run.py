"""Reconcile one tick and keep the foreground process alive."""

from __future__ import annotations

import fcntl
import json
import logging
import signal
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.campaign import CampaignError
from tckestrel.config import Config, ConfigError, load_config
from tckestrel.controller import (
    CellAction,
    LoopError,
    LoopState,
    absent_links,
    commit_state,
    format_tick,
    plan_tick,
)
from tckestrel.desired import DesiredError, DesiredState, load_desired
from tckestrel.matrix import MatrixError
from tckestrel.metrics import write_tick_metrics
from tckestrel.payload import Payload, PayloadError, ensure_payload
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing, plan_for_cells
from tckestrel.prepare import PrepareError, prepare_missing
from tckestrel.render import RenderError, link_id, workload_seed
from tckestrel.resolve import ResolveError, cache_file, default_backend
from tckestrel.scheduler import JobBackend, JobRecord, SchedulerError, open_backend
from tckestrel.submit import SubmitError, format_submit, submit_cell, submit_plan

log = logging.getLogger(__name__)

# Flat pause after a pass. The next pass starts when this sleep ends.
RECONCILE_SLEEP_S = 60.0


def _log_tick(actions: list[CellAction]) -> None:
    for line in format_tick(actions).splitlines():
        log.info("%s", line)


def loop_runtime_dir(config: Config) -> Path:
    """Per-campaign loop state, pid, and log.

    Two campaigns can share ``filelists_dir``. The campaign id keeps their
    loops from sharing one pid file.
    """
    name = config.campaign_id or "campaign"
    if config.filelists_dir is not None:
        return config.filelists_dir / ".tckestrel" / name
    if config.source_path is not None:
        return config.source_path.parent / ".tckestrel" / name
    return Path.cwd() / ".tckestrel" / name


def state_path(config: Config) -> Path | None:
    if config.filelists_dir is None:
        return None
    return loop_runtime_dir(config) / "loop_state.json"


def load_state(path: Path | None, now: float) -> LoopState:
    if path is None or not path.is_file():
        return LoopState(started_at=now)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return LoopState(started_at=now)
    return LoopState.from_json(raw, now)


def save_state(path: Path | None, state: LoopState) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state.to_json(), indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


@dataclass(frozen=True)
class TickResult:
    """One reconcile. ``live_jobs`` is the queue, without schedd history."""

    actions: list[CellAction]
    live_jobs: list[JobRecord]


def run_tick(
    config: Config,
    cells: list[PlannedCell],
    condor: object,
    state: LoopState,
    now: float,
    submit_one: Callable[[str, str, int], None],
) -> TickResult:
    """Reconcile the live queue, decide, remove faults, submit the deficit."""
    live = _reconcile(condor, config.campaign_id)
    _remove_absent(condor, config.campaign_id, cells, live)
    absent = set(absent_links(cells, live))
    visible = [job for job in live if (job.source, job.dest) not in absent]
    actions = plan_tick(cells, visible, config, state, now)
    _apply(condor, actions, state, now, submit_one)
    return TickResult(actions=actions, live_jobs=live)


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


def _reconcile(condor: object, campaign_id: str) -> list[JobRecord]:
    """Return the live queue. A job that has left ``condor_q`` is not a slot."""
    query = getattr(condor, "query", None)
    if query is None:
        raise LoopError("job backend has no query")
    return list(query(campaign_id))


def _apply(
    condor: object,
    actions: list[CellAction],
    state: LoopState,
    now: float,
    submit_one: Callable[[str, str, int], None],
) -> None:
    remover = getattr(condor, "remove_jobs", None)
    for action in actions:
        if action.remove:
            if remover is None:
                raise LoopError("job backend cannot remove individual jobs")
            remover(list(action.remove))
        for index in action.job_indexes:
            submit_one(action.source, action.dest, index)
        commit_state(state, [action], now)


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
) -> None:
    active = desired.config if desired is not None and desired.config is not None else config
    now = clock()
    path = state_path(active)
    state = load_state(path, now)
    if desired is not None and desired.state == "paused":
        _record(active, backend, state, now, [])
        return
    if desired is not None and desired.state == "stopped":
        _stop_campaign(backend, active.campaign_id)
        _record(active, backend, state, now, [])
        return
    binary: Payload | None = None
    catalog = None
    store = None
    site = None

    def submit_one(source: str, dest: str, index: int) -> None:
        nonlocal binary, catalog, store
        cell = next(row for row in cells if row.source == source and row.dest == dest)
        if binary is None:
            binary = ensure_payload(active)
        if catalog is None or store is None:
            catalog = default_backend()
            store = PrefixCache(cache_file(active))
        submit_cell(
            active,
            source,
            dest,
            job_id=f"{link_id(source, dest)}__{index}",
            backend=catalog,
            cache=store,
            site_map=site,
            condor=backend,
            payload=binary,
            submit=True,
            validate=validate,
            cell=cell,
            seed=workload_seed(index),
            index=index,
        )

    with _filelists_lock(active.filelists_dir):
        if desired is not None:
            cells = _running_cells(active, desired)
        else:
            cells = build_plan(active)
        tick = run_tick(active, cells, backend, state, now, submit_one)
    save_state(path, state)
    _emit(active, tick.live_jobs, tick.actions, state, now)


@contextmanager
def _filelists_lock(filelists_dir: Path | None) -> Iterator[None]:
    """Hold the list directory until this pass has finished submitting.

    Two campaigns that share ``filelists_dir`` take this lock. One cannot
    delete ``job_N.csv`` while the other is still reading those files into
    a submit.
    """
    if filelists_dir is None:
        yield
        return
    directory = filelists_dir / ".tckestrel"
    directory.mkdir(parents=True, exist_ok=True)
    handle = (directory / "filelists.lock").open("a", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


def _running_cells(config: Config, desired: DesiredState) -> list[PlannedCell]:
    rows = [(cell.source, cell.dest, cell.rate_gbps) for cell in desired.cells]
    selection: dict | None = None
    unresolved = False
    if config.filelists_dir is None:
        log.warning("prepare: filelists_dir is required")
    else:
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
            guard_dataset_lists(config.filelists_dir, selection)
        except PrepareError as exc:
            log.warning("prepare: %s", exc)
            if exc.pairs and selection:
                drop_job_lists(config.filelists_dir, exc.pairs)
            else:
                selection = None
                unresolved = True
        if selection:
            try:
                record_complete_links(
                    config.filelists_dir,
                    rows,
                    target_rate_gbps=config.plan.target_rate_gbps,
                    datasets=selection,
                )
            except PrepareError as exc:
                log.warning("prepare: %s", exc)
            try:
                pending = short_cells(
                    config.filelists_dir,
                    rows,
                    target_rate_gbps=config.plan.target_rate_gbps,
                )
            except PrepareError as exc:
                log.warning("prepare: %s", exc)
                pending = []
            if pending:
                try:
                    _prepare_short(config, pending, datasets=selection)
                except PrepareError as exc:
                    log.warning("prepare: %s", exc)
    planned = plan_for_cells(config, list(desired.cells))
    if unresolved:
        return [replace(cell, file_slices=()) for cell in planned]
    if selection and config.filelists_dir is not None:
        from tckestrel.prepare import dataset_column_matches

        planned = [
            cell
            if dataset_column_matches(
                config.filelists_dir,
                cell.source,
                cell.dest,
                selection.get((cell.source, cell.dest), ()),
            )
            else replace(cell, file_slices=())
            for cell in planned
        ]
    return planned


def _ensure_file_lists(config: Config, *, reuse_cache: bool) -> None:
    """Write the matrix's job lists from the database.

    Lists already on disk are removed without being opened. ``--reuse-cache``
    keeps complete lists and queries only the cells that are still short.
    """
    if config.filelists_dir is None:
        return
    from tckestrel.matrix import load_cells
    from tckestrel.prepare import log_step

    rows = [
        (cell.source, cell.dest, cell.rate_gbps) for cell in load_cells(config.matrix)
    ]
    config.filelists_dir.mkdir(parents=True, exist_ok=True)
    if not reuse_cache:
        from tckestrel.prepare import expand_dataset_selection

        resolved: dict[tuple[str, str], tuple[str, ...]] = {}
        if config.prepare.datasets:
            from tckestrel.prepare import load_selection

            resolved = load_selection(config, rows)
        selection = expand_dataset_selection(rows, resolved)
        log_step(
            f"querying the Rucio database; lists already in {config.filelists_dir} "
            "are removed unread"
        )
        _discard_job_lists(config.filelists_dir, rows)
        _prepare_short(config, rows, datasets=selection)
        return
    from tckestrel.campaign import load_links
    from tckestrel.prepare import (
        expand_dataset_selection,
        guard_dataset_lists,
        load_selection,
        record_complete_links,
        short_cells,
    )

    log_step(f"checking existing lists in {config.filelists_dir}")
    resolved = load_selection(config, rows) if config.prepare.datasets else {}
    selection = expand_dataset_selection(rows, resolved)
    guard_dataset_lists(config.filelists_dir, selection)
    try:
        links = load_links(config.filelists_dir)
    except CampaignError:
        links = {}
    pending = [
        row
        for row in short_cells(
            config.filelists_dir,
            rows,
            target_rate_gbps=config.plan.target_rate_gbps,
        )
        if not _sidecar_ready(links, row[0], row[1])
    ]
    short = {(source, dest) for source, dest, _rate in pending}
    unrecorded = [
        row
        for row in rows
        if (row[0], row[1]) not in short and not _sidecar_ready(links, row[0], row[1])
    ]
    if unrecorded:
        log_step("recording links.csv from lists already on disk")
        record_complete_links(
            config.filelists_dir,
            unrecorded,
            target_rate_gbps=config.plan.target_rate_gbps,
            datasets=selection,
        )
    if pending:
        _prepare_short(config, pending, datasets=selection)


def _discard_job_lists(
    filelists_dir: Path, rows: list[tuple[str, str, float]]
) -> None:
    """Unlink job lists and links.csv. Directory names only; file bodies stay unread."""
    for source, dest, _rate in rows:
        directory = filelists_dir / "filelists" / f"{source}__{dest}"
        if not directory.is_dir():
            continue
        for path in list(directory.glob("job_*.csv")) + list(directory.glob("*.csv.tmp")):
            path.unlink()
    for name in ("links.csv", "links.csv.tmp"):
        path = filelists_dir / name
        if path.is_file():
            path.unlink()


def _sidecar_ready(links: dict, source: str, dest: str) -> bool:
    from tckestrel.campaign import sidecar_exists

    link = links.get((source, dest))
    return link is not None and sidecar_exists(link)


def _prepare_short(
    config: Config,
    rows: list[tuple[str, str, float]],
    datasets: dict | None = None,
) -> None:
    from tckestrel.prepare import load_default_env, log_step, selection_for
    from tckestrel.rucio_db import OracleCatalog, RucioDbError, connect_rucio

    assert config.filelists_dir is not None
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
            config.filelists_dir,
            rows,
            catalog,
            target_rate_gbps=config.plan.target_rate_gbps,
            datasets=chosen,
        )
    finally:
        connection.close()


def _stop_campaign(backend: JobBackend, campaign_id: str) -> None:
    remover = getattr(backend, "remove", None)
    if remover is None:
        raise LoopError("job backend cannot remove a campaign")
    remover(campaign_id)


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


def _emit(
    config: Config,
    live: list[JobRecord],
    actions: list[CellAction],
    state: LoopState,
    now: float,
) -> None:
    try:
        inventory, decision = write_tick_metrics(config, live, actions, state, now)
    except OSError as exc:
        log.warning("metrics: %s", exc)
    else:
        log.info("metrics %s", inventory)
        log.info("metrics %s", decision)
    _log_tick(actions)


def _fail(exc: BaseException, code: int) -> int:
    log.error("%s", exc)
    return code


def _prepare_plan(config: Config, *, reuse_cache: bool) -> list[PlannedCell] | int:
    """Write any missing lists and build the plan. An int is an exit code."""
    try:
        _ensure_file_lists(config, reuse_cache=reuse_cache)
        cells = build_plan(config)
    except (PlanError, MatrixError, CampaignError, PrepareError) as exc:
        return _fail(exc, 2)
    if not cells:
        log.error("plan has no cells")
        return 2
    if has_missing(cells):
        log.error("one or more cells have no links.csv row or sidecar")
        return 2
    return cells


def run_command(
    config_path: str,
    *,
    run_once: bool,
    dry_run: bool,
    validate: bool,
    reuse_cache: bool = False,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> int:
    try:
        config = load_config(config_path)
    except ConfigError as exc:
        return _fail(exc, 2)
    if run_once:
        with _filelists_lock(config.filelists_dir):
            prepared = _prepare_plan(config, reuse_cache=reuse_cache)
            if isinstance(prepared, int):
                return prepared
            try:
                condor = None if dry_run else open_backend(config)
                jobs = submit_plan(
                    config,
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
    if config.loop.desired_dir is None:
        with _filelists_lock(config.filelists_dir):
            prepared = _prepare_plan(config, reuse_cache=reuse_cache)
        if isinstance(prepared, int):
            return prepared
        cells = prepared

    in_pass = False
    stop = False

    def _handle(signum: int, frame: object) -> None:
        nonlocal stop
        stop = True
        if not in_pass:
            raise _Stop

    previous_term = signal.signal(signal.SIGTERM, _handle)
    previous_int = signal.signal(signal.SIGINT, _handle)
    try:
        try:
            backend = open_backend(config)
        except _Stop:
            return 0
        adopted: DesiredState | None = None
        while True:
            if config.loop.desired_dir is not None:
                try:
                    loaded = load_desired(config.loop.desired_dir, config)
                except DesiredError as exc:
                    if adopted is None:
                        log.error("desired state rejected: %s", exc)
                        return 2
                    log.warning("desired state rejected: %s", exc)
                else:
                    if adopted is None or loaded.name != adopted.name:
                        adopted = loaded
                        log.info("desired %s %s", adopted.name, adopted.state)
            in_pass = True
            try:
                _one_pass(
                    config,
                    cells,
                    backend,
                    validate=validate,
                    clock=clock,
                    desired=adopted,
                )
            except _Stop:
                return 0
            except (
                SchedulerError,
                SubmitError,
                ResolveError,
                RenderError,
                PayloadError,
                PlanError,
                LoopError,
                CampaignError,
                OSError,
            ) as exc:
                log.error("%s", exc)
                return 1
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
