"""Reconcile one tick and keep the foreground process alive."""

from __future__ import annotations

import json
import signal
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.campaign import CampaignError
from tckestrel.config import Config, ConfigError, load_config
from tckestrel.controller import (
    CellAction,
    LoopError,
    LoopState,
    commit_state,
    format_tick,
    plan_tick,
)
from tckestrel.matrix import MatrixError
from tckestrel.metrics import write_tick_metrics
from tckestrel.payload import Payload, PayloadError, ensure_payload
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing
from tckestrel.render import RenderError, link_id, workload_seed
from tckestrel.resolve import ResolveError, cache_file, default_backend
from tckestrel.scheduler import JobBackend, JobRecord, SchedulerError, open_backend
from tckestrel.submit import SubmitError, format_submit, submit_cell, submit_plan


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
    """Reconcile, decide, remove faults, submit the deficit."""
    live, jobs = _reconcile(condor, config.campaign_id)
    actions = plan_tick(cells, jobs, config, state, now)
    _apply(condor, actions, state, now, submit_one)
    return TickResult(actions=actions, live_jobs=live)


def _reconcile(
    condor: object, campaign_id: str
) -> tuple[list[JobRecord], list[JobRecord]]:
    """Return ``(live queue, live queue plus schedd history)``."""
    query = getattr(condor, "query", None)
    if query is None:
        raise LoopError("job backend has no query")
    live = list(query(campaign_id))
    history = getattr(condor, "history", None)
    if history is None:
        return live, list(live)
    try:
        extra = list(history(campaign_id))
    except SchedulerError:
        return live, list(live)
    merged = list(live)
    seen = {job.id for job in merged}
    for job in extra:
        if job.id not in seen:
            merged.append(job)
            seen.add(job.id)
    return live, merged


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
) -> None:
    now = clock()
    path = state_path(config)
    state = load_state(path, now)
    binary: Payload | None = None
    catalog = None
    store = None
    site = None

    def submit_one(source: str, dest: str, index: int) -> None:
        nonlocal binary, catalog, store
        cell = next(row for row in cells if row.source == source and row.dest == dest)
        if binary is None:
            binary = ensure_payload(config)
        if catalog is None or store is None:
            catalog = default_backend()
            store = PrefixCache(cache_file(config))
        submit_cell(
            config,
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

    tick = run_tick(config, cells, backend, state, now, submit_one)
    save_state(path, state)
    try:
        inventory, decision = write_tick_metrics(
            config, tick.live_jobs, tick.actions, state, now
        )
    except OSError as exc:
        print(f"tckestrel run: metrics: {exc}", flush=True)
    else:
        print(f"metrics {inventory}", flush=True)
        print(f"metrics {decision}", flush=True)
    print(format_tick(tick.actions), flush=True)


def _fail(exc: BaseException, code: int) -> int:
    print(f"tckestrel run: {exc}", file=sys.stderr)
    return code


def run_command(
    config_path: str,
    *,
    run_once: bool,
    dry_run: bool,
    validate: bool,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.time,
) -> int:
    try:
        config = load_config(config_path)
    except ConfigError as exc:
        return _fail(exc, 2)
    try:
        cells = build_plan(config)
    except (PlanError, MatrixError, CampaignError) as exc:
        return _fail(exc, 2)
    if not cells:
        print("tckestrel run: plan has no cells", file=sys.stderr)
        return 2
    if has_missing(cells):
        print(
            "tckestrel run: one or more cells have no links.csv row or sidecar",
            file=sys.stderr,
        )
        return 2

    if run_once:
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
        queued = sum(job.spec.queue_count for job in jobs if job.result is not None)
        print(f"queued {queued}  written {len(jobs)}")
        return 0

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
        while True:
            in_pass = True
            try:
                _one_pass(config, cells, backend, validate=validate, clock=clock)
            except _Stop:
                return 0
            except (
                SchedulerError,
                SubmitError,
                ResolveError,
                RenderError,
                PayloadError,
                LoopError,
                CampaignError,
                OSError,
            ) as exc:
                print(f"tckestrel run: {exc}", file=sys.stderr)
                return 1
            finally:
                in_pass = False
            if stop:
                return 0
            try:
                sleep(float(config.submit.snapshot_interval_s))
            except _Stop:
                return 0
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_int)
