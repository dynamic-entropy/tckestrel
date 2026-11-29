"""Delay-aware hold: one tick per matrix cell.

Reconcile Condor, read achieved rate, then submit only the deficit that
in-flight jobs have not already covered. Idle counts as in-flight and
contributes zero rate, so a queue that has not matched yet is not a reason
to add jobs.

Running jobs keep the ``target_rate`` they were submitted with. The tick
changes ``N``.
"""

from __future__ import annotations

import json
import math
import re
import time
import urllib.error
import urllib.request
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from tckestrel.config import Config
from tckestrel.scheduler import JobRecord, SchedulerError
from tckestrel.plan import PlannedCell
from tckestrel.render import run_id_for

# Requested Gbps → bytes/s. Chirp and Pushgateway gauges are bytes/s.
_BPS_PER_GBPS = 1e9 / 8.0
_NEAR_ZERO = 0.05
_SETUP_EXIT = frozenset({2, 127})
_SESSION_EXIT = 1
_INFLIGHT = frozenset({"Idle", "Running", "Transferring"})
_SETUP_WALL_S = 90.0
_SETUP_TOKENS = ("libXrdCl", "GLIBC_", "GLIBCXX_", "libssl")

_SAMPLE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)"
)
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


class LoopError(RuntimeError):
    """Control tick could not be applied."""


class RateSource(Protocol):
    def scrape(self) -> dict[str, LinkRate]:
        """Fresh achieved bytes/s keyed by Prom ``src_dst`` (``run_id``)."""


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


def loop_pid_path(config: Config) -> Path:
    return loop_runtime_dir(config) / "loop.pid"


def loop_log_path(config: Config) -> Path:
    return loop_runtime_dir(config) / "loop.log"


LOOP_METRICS_FILENAME = "tckestrel_loop.prom"


def loop_metrics_filename(campaign_id: str) -> str:
    safe = campaign_id.replace("/", "_") or "campaign"
    return f"tckestrel_loop_{safe}.prom"


def loop_metrics_path(config: Config) -> Path:
    """Prometheus textfile Alloy scrapes. One file per campaign.

    Schedd chirp dir when that path exists, else the laptop collector.
    """
    filename = loop_metrics_filename(config.campaign_id)
    chirp = config.submit.chirp_prom_path
    if chirp:
        directory = Path(chirp).expanduser()
        if directory.is_dir():
            return directory / filename
    return Path.home() / "alloy" / "textfile_collector" / filename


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


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _loop_labels(**fields: str) -> str:
    parts = [f'{key}="{_escape_label(value)}"' for key, value in fields.items()]
    return "{" + ",".join(parts) + "}"


def encode_loop_metrics(
    actions: list[CellAction],
    campaign_id: str,
    *,
    submits_last_minute: int,
) -> str:
    """Prometheus text for one control tick. One series per matrix cell."""
    lines: list[str] = []

    def cell_labels(action: CellAction) -> str:
        return _loop_labels(
            campaign_id=campaign_id,
            source=action.source,
            dest=action.dest,
            run_id=action.run_id,
        )

    def emit(name: str, help_text: str, samples: list[str]) -> None:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} gauge")
        lines.extend(samples)

    gauges = (
        ("tckestrel_loop_n_target", "Planned N for the cell.", "n_target"),
        ("tckestrel_loop_inflight", "Idle + Running + Transferring.", "n_inflight"),
        ("tckestrel_loop_idle", "Idle jobs. Zero rate, still in-flight.", "n_idle"),
        ("tckestrel_loop_running", "Running jobs.", "n_running"),
        ("tckestrel_loop_held", "Held jobs.", "n_held"),
        ("tckestrel_loop_target_gbps", "Requested cell rate.", "target_gbps"),
        ("tckestrel_loop_achieved_gbps", "Fresh achieved rate.", "achieved_gbps"),
        ("tckestrel_loop_credited_gbps", "Achieved plus in-flight jobs not yet reporting.", "credited_gbps"),
        ("tckestrel_loop_submit", "Jobs this tick decided to submit.", "submit_n"),
    )
    for name, help_text, attr in gauges:
        samples = []
        for action in actions:
            value = getattr(action, attr)
            rendered = value if isinstance(value, int) else f"{float(value):.6g}"
            samples.append(f"{name}{cell_labels(action)} {rendered}")
        emit(name, help_text, samples)
    emit(
        "tckestrel_loop_remove",
        "Jobs this tick decided to remove.",
        [f"tckestrel_loop_remove{cell_labels(action)} {len(action.remove)}" for action in actions],
    )
    emit(
        "tckestrel_loop_stopped",
        "1 when the cell is stopped.",
        [
            f"tckestrel_loop_stopped{cell_labels(action)} {1 if action.stop_reason else 0}"
            for action in actions
        ],
    )
    emit(
        "tckestrel_loop_reason",
        "1 for the reason chosen on this tick.",
        [
            "tckestrel_loop_reason"
            + _loop_labels(
                campaign_id=campaign_id,
                source=action.source,
                dest=action.dest,
                run_id=action.run_id,
                reason=action.reason or "hold",
            )
            + " 1"
            for action in actions
        ],
    )
    emit(
        "tckestrel_loop_submits_per_minute",
        "Submits in the last 60s.",
        [
            f"tckestrel_loop_submits_per_minute{_loop_labels(campaign_id=campaign_id)} {submits_last_minute}"
        ],
    )
    return "\n".join(lines) + "\n"


def write_loop_metrics(
    config: Config,
    actions: list[CellAction],
    state: LoopState,
    now: float,
) -> Path:
    from tckestrel.metrics import write_metrics_file

    recent = sum(1 for stamp in state.submit_times if now - stamp < 60.0)
    path = loop_metrics_path(config)
    write_metrics_file(
        path,
        encode_loop_metrics(
            actions, config.campaign_id, submits_last_minute=recent
        ),
    )
    return path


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


class PushgatewayRates:
    """HTTPS GET of the Pushgateway ``/metrics`` text. No SSH to xrdprom."""

    def __init__(
        self,
        base_url: str,
        *,
        now: Callable[[], float] = time.time,
        freshness_s: float = 120.0,
        fetch: Callable[[str], str] | None = None,
        timeout_s: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.now = now
        self.freshness_s = freshness_s
        self.fetch = fetch
        self.timeout_s = timeout_s

    def scrape(self) -> dict[str, LinkRate]:
        if not self.base_url:
            raise LoopError("submit.pushgateway_url is empty")
        body = self._fetch(self.base_url + "/metrics")
        return rates_from_exposition(body, now=self.now(), freshness_s=self.freshness_s)

    def _fetch(self, url: str) -> str:
        if self.fetch is not None:
            return self.fetch(url)
        try:
            with urllib.request.urlopen(url, timeout=self.timeout_s) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise LoopError(f"pushgateway scrape failed: {exc}") from exc


def rates_from_exposition(
    body: str, *, now: float, freshness_s: float
) -> dict[str, LinkRate]:
    """Sum fresh ``xrdhover_achieved_rate_bytes`` by ``src_dst``."""
    achieved: dict[tuple[str, str], float] = {}
    push_time: dict[tuple[str, str], float] = {}
    errors: dict[tuple[str, str], float] = {}
    for line in body.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _SAMPLE_RE.match(stripped)
        if match is None:
            continue
        name, label_text, value_text = match.group(1), match.group(2) or "", match.group(3)
        labels = _parse_labels(label_text)
        src = labels.get("src_dst")
        if not src:
            continue
        series = labels.get("job_id") or labels.get("replica") or ""
        key = (src, series)
        try:
            value = float(value_text)
        except ValueError:
            continue
        if name == "xrdhover_achieved_rate_bytes":
            achieved[key] = value
        elif name in ("xrdhover_push_time_seconds", "push_time_seconds"):
            push_time[key] = value
        elif name == "xrdhover_errors_total":
            errors[key] = value

    sums: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
    for key, bps in achieved.items():
        stamped = push_time.get(key)
        if stamped is not None and now - stamped > freshness_s:
            continue
        bucket = sums[key[0]]
        bucket[0] += bps
        bucket[1] += 1.0
        bucket[2] += errors.get(key, 0.0)
    return {
        src: LinkRate(
            achieved_bps=bucket[0],
            n_series=int(bucket[1]),
            errors=int(bucket[2]),
            fresh=True,
        )
        for src, bucket in sums.items()
    }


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
    scraped: dict[str, LinkRate] | None,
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

    actions: list[CellAction] = []
    for cell in sorted(cells, key=lambda row: (row.source, row.dest)):
        cell_jobs = by_cell.get((cell.source, cell.dest), [])
        action, used_idle, used_jobs = _plan_cell(
            cell,
            cell_jobs,
            config,
            state,
            now,
            _cell_rate(cell, cell_jobs, scraped),
            idle_dest[cell.dest],
            inflight_dest[cell.dest],
            global_inflight,
            submit_budget,
            grace,
        )
        actions.append(action)
        idle_dest[cell.dest] += used_idle
        inflight_dest[cell.dest] += used_jobs
        global_inflight += used_jobs
        submit_budget -= action.submit_n
    return actions


def run_tick(
    config: Config,
    cells: list[PlannedCell],
    condor: object,
    state: LoopState,
    now: float,
    submit_one: Callable[[str, str, int], None],
    scraped: dict[str, LinkRate] | None = None,
    *,
    rate_source: RateSource | None = None,
) -> list[CellAction]:
    """Reconcile, decide, remove faults, submit the deficit."""
    jobs = _reconcile(condor, config.campaign_id)
    if scraped is None and rate_source is not None:
        try:
            scraped = rate_source.scrape()
        except LoopError:
            scraped = None
    actions = plan_tick(cells, jobs, config, state, now, scraped)
    _apply(condor, actions, state, now, submit_one)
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
        state.last_errors[action.run_id] = action.errors


def _reconcile(condor: object, campaign_id: str) -> list[JobRecord]:
    query = getattr(condor, "query", None)
    if query is None:
        raise LoopError("job backend has no query")
    jobs = list(query(campaign_id))
    history = getattr(condor, "history", None)
    if history is None:
        return jobs
    try:
        extra = list(history(campaign_id))
    except SchedulerError:
        return jobs
    seen = {job.id for job in jobs}
    for job in extra:
        if job.id not in seen:
            jobs.append(job)
            seen.add(job.id)
    return jobs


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


def _plan_cell(
    cell: PlannedCell,
    jobs: list[JobRecord],
    config: Config,
    state: LoopState,
    now: float,
    rate: LinkRate | None,
    dest_idle: int,
    dest_inflight: int,
    global_inflight: int,
    submit_budget: int,
    grace: float,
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
    n_inflight = n_idle + n_running + n_transfer

    setup = [job for job in jobs if _is_setup(job)]
    stop_reason = state.stopped.get(key, "")
    if setup and not stop_reason:
        stop_reason = _setup_reason(setup[0])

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
    exit1 = [job for job in jobs if job.status == "Completed" and job.exit_code == _SESSION_EXIT]

    if stop_reason:
        remove = tuple(
            job.id
            for job in jobs
            if job.status in _INFLIGHT or job.status == "Held"
        )
        withheld = len(remove) + len(exit1)
    else:
        remove_jobs = mismatch + dark
        remove = tuple(job.id for job in remove_jobs)
        withheld = len(remove_jobs) + len(exit1)

    remove_ids = set(remove)
    kept = [
        job
        for job in jobs
        if job.status in _INFLIGHT and job.id not in remove_ids
    ]
    n_kept = len(kept)
    occupied = n_kept + n_held
    # Slots we are deleting, and exit-1 completions, stay empty this tick.
    job_deficit = max(0, n_target - occupied - withheld)

    achieved_gbps = bps_to_gbps(rate.achieved_bps) if rate is not None and rate.fresh else 0.0
    if rate is not None and rate.fresh:
        silent = max(0, n_kept - rate.n_series)
        credited = achieved_gbps + silent * slice_gbps
    else:
        credited = n_kept * slice_gbps
        achieved_gbps = 0.0

    errors = rate.errors if rate is not None else state.last_errors.get(run_id, 0)
    errors_rising = rate is not None and errors > state.last_errors.get(run_id, 0)

    recycle_blocked = bool(cell.shortfall) and (now - state.started_at) < loop.recycle_lfn_after_s
    healthy = _sessions_healthy(jobs)

    reason = "hold"
    submit_n = 0
    if stop_reason:
        reason = "stopped" if key in state.stopped else "setup"
    elif recycle_blocked and job_deficit > 0:
        reason = "recycle"
    elif errors_rising and (job_deficit > 0 or credited < cell.rate_gbps):
        reason = "errors"
    else:
        submit_n = job_deficit
        # Uncapped N is min_jobs_per_cell. A low achieved rate is line rate,
        # not a gap to fill with more jobs.
        if (
            not config.plan.uncapped
            and submit_n == 0
            and n_kept >= n_target
            and healthy
            and not errors_rising
            and _rate_settled(kept, grace, now)
        ):
            floor = cell.rate_gbps * (1.0 - loop.rate_deadband_frac)
            if credited < floor and slice_gbps > 0:
                submit_n = max(1, math.ceil((cell.rate_gbps - credited) / slice_gbps))
                reason = "undershoot"
        elif submit_n > 0:
            reason = "replenish"
        submit_n = min(submit_n, loop.ramp_jobs_per_tick)
        capped = _cap_submit(
            submit_n,
            n_idle=n_idle,
            dest_idle=dest_idle,
            dest_inflight=dest_inflight,
            global_inflight=global_inflight,
            submit_budget=submit_budget,
            config=config,
        )
        submit_n, cap_reason = capped
        if submit_n == 0 and reason in ("replenish", "undershoot") and cap_reason:
            reason = cap_reason
        elif submit_n == 0 and job_deficit == 0 and reason == "hold":
            reason = "hold"

    nxt = _next_index(state, jobs, key)
    indexes = tuple(range(nxt, nxt + submit_n))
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


def _cap_submit(
    submit_n: int,
    *,
    n_idle: int,
    dest_idle: int,
    dest_inflight: int,
    global_inflight: int,
    submit_budget: int,
    config: Config,
) -> tuple[int, str]:
    loop = config.loop
    rooms = [
        (loop.max_idle_jobs_per_cell - n_idle, "idle-cap"),
        (loop.max_idle_jobs_per_dest - dest_idle, "idle-cap"),
        (loop.max_jobs_per_dest - dest_inflight, "job-cap"),
        (loop.max_jobs_global - global_inflight, "job-cap"),
        (submit_budget, "submit-cap"),
    ]
    reason = ""
    for room, name in rooms:
        room = max(0, room)
        if submit_n > room:
            submit_n = room
            reason = name
    return submit_n, reason


def _next_index(state: LoopState, jobs: list[JobRecord], key: str) -> int:
    observed = state.next_index.get(key, 0)
    for job in jobs:
        index = parse_job_index(job)
        if index is not None:
            observed = max(observed, index + 1)
    return observed


def _cell_rate(
    cell: PlannedCell,
    jobs: list[JobRecord],
    scraped: dict[str, LinkRate] | None,
) -> LinkRate | None:
    run_id = run_id_for(cell.source, cell.dest)
    if scraped is not None:
        sample = scraped.get(run_id)
        if sample is not None and sample.fresh:
            return sample
        if sample is None:
            return LinkRate(achieved_bps=0.0, n_series=0, fresh=True)
        return None
    return chirp_rate(jobs)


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


def _rate_settled(jobs: list[JobRecord], grace: float, now: float) -> bool:
    """True once every in-flight job is Running and past the scrape-lag grace.

    A young job at ~0 is the token-bucket burst, not a reason to raise ``N``.
    """
    if not jobs:
        return False
    for job in jobs:
        if job.status != "Running":
            return False
        age = job_age_s(job, now)
        if age is None or age < grace:
            return False
    return True


def _sessions_healthy(jobs: list[JobRecord]) -> bool:
    fails = 0
    oks = 0
    for job in jobs:
        if job.status != "Running":
            continue
        fails += job.chirp_sessions_fail or 0
        oks += job.chirp_sessions_ok or 0
    if fails == 0:
        return True
    return oks > fails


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


def _parse_labels(text: str) -> dict[str, str]:
    labels: dict[str, str] = {}
    for match in _LABEL_RE.finditer(text):
        labels[match.group(1)] = match.group(2).replace('\\"', '"').replace("\\\\", "\\")
    return labels
