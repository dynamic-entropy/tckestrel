"""Reconcile one tick and store loop state."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from tckestrel.config import Config
from tckestrel.controller import CellAction, LoopError, LoopState, commit_state, plan_tick
from tckestrel.plan import PlannedCell
from tckestrel.scheduler import JobRecord, SchedulerError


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
