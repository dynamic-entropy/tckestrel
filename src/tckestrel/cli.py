"""tckestrel command-line interface."""

from __future__ import annotations

import argparse
import logging
import math
import sys
import time
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

from tckestrel.log import LogConfigError, configure, resolve_level
from tckestrel.campaign import CampaignError
from tckestrel.backends.condor import CondorError
from tckestrel.scheduler import FAILED_WAIT_S, JobRecord, open_backend, worker_node
from tckestrel.config import Config, ConfigError
from tckestrel.desired import (
    DesiredError,
    DesiredState,
    controller_settings,
    latest_name,
    load_live,
    load_version,
    open_campaign,
    read_live,
    read_version,
    restore_version,
    version_names,
)
from tckestrel.home import HomeError, controller_path, controlroom, remember_home
from tckestrel.controller import bps_to_gbps, cell_key, chirp_rate, jobs_in_queue
from tckestrel.run import load_health, load_state, run_command, state_path
from tckestrel.matrix import MatrixError
from tckestrel.plan import (
    PlanError,
    PlannedCell,
    build_plan,
    has_missing,
    rates_for_cell,
)
from tckestrel.prom_read import attach_prom

HEADERS = (
    "source",
    "dest",
    "rate_gbps",
    "N",
    "job_rate_gbps",
    "rse",
    "n_files",
    "shortfall",
)


def _cell_fields(row: PlannedCell, *, uncapped: bool = False) -> list[str]:
    if row.missing:
        rse = "MISSING"
        n_files = ""
        shortfall = "MISSING"
    else:
        rse = row.rse or ""
        n_files = "" if row.n_files is None else str(row.n_files)
        if row.shortfall is None:
            shortfall = ""
        else:
            shortfall = "true" if row.shortfall else "false"
    return [
        row.source,
        row.dest,
        f"{row.rate_gbps:.12g}",
        str(row.n_jobs),
        "uncapped" if uncapped else row.rate_label(),
        rse,
        n_files,
        shortfall,
    ]


def _log_error(command: str, exc: BaseException) -> None:
    logging.getLogger(f"tckestrel.{command}").error("%s", exc)


def format_table(rows: list[PlannedCell], *, uncapped: bool = False) -> str:
    body = [_cell_fields(row, uncapped=uncapped) for row in rows]
    widths = [len(h) for h in HEADERS]
    for fields in body:
        for i, field in enumerate(fields):
            widths[i] = max(widths[i], len(field))
    lines = ["  ".join(h.ljust(widths[i]) for i, h in enumerate(HEADERS))]
    for fields in body:
        lines.append("  ".join(fields[i].ljust(widths[i]) for i in range(len(HEADERS))))
    return "\n".join(lines)


def _campaign(config_path: str | None) -> Config:
    """The version in force, or the home files before the first run."""
    return open_campaign(config_path)


def _fmt_opt(value: float | int | None, spec: str) -> str:
    if value is None:
        return "-"
    return format(value, spec)


def _fmt_ok_fail(ok: int | None, fail: int | None) -> str:
    if ok is None and fail is None:
        return "-"
    left = "-" if ok is None else str(ok)
    right = "-" if fail is None else str(fail)
    return f"{left}/{right}"


def format_jobs(rows: list[JobRecord]) -> str:
    headers = (
        "cluster",
        "status",
        "source",
        "dest",
        "job_id",
        "achieved",
        "target",
        "bytes",
        "ok/fail",
        "wall_s",
    )
    body = [
        [
            row.id,
            row.status,
            row.source,
            row.dest,
            row.job_id,
            _fmt_opt(row.chirp_achieved_rate, ".4g"),
            _fmt_opt(row.chirp_target_rate, ".4g"),
            _fmt_opt(row.chirp_bytes_total, "d"),
            _fmt_ok_fail(row.chirp_sessions_ok, row.chirp_sessions_fail),
            _fmt_opt(row.remote_wall_s, ".1f"),
        ]
        for row in rows
    ]
    widths = [len(h) for h in headers]
    for fields in body:
        for i, field in enumerate(fields):
            widths[i] = max(widths[i], len(field))
    lines = ["  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))]
    for fields in body:
        lines.append("  ".join(fields[i].ljust(widths[i]) for i in range(len(headers))))
    return "\n".join(lines)


def format_workers(rows: list[JobRecord]) -> str:
    """Running jobs grouped by asked dest and worker hostname.

    ``RemoteHost`` is ``slotN@host``. Idle jobs are omitted (no slot yet).
    """
    on_worker: Counter[tuple[str, str]] = Counter()
    for row in rows:
        if row.status != "Running":
            continue
        machine = worker_node(row.remote_host)
        if machine is None:
            continue
        on_worker[(row.dest or "unknown", machine)] += 1
    if not on_worker:
        return "workers  nodes 0"

    by_dest: dict[str, list[tuple[str, int]]] = {}
    for (dest, machine), jobs in on_worker.items():
        by_dest.setdefault(dest, []).append((machine, jobs))

    lines = ["workers", "dest  nodes  jobs  machine"]
    for dest in sorted(by_dest):
        machines = sorted(by_dest[dest], key=lambda item: (-item[1], item[0]))
        job_count = sum(count for _machine, count in machines)
        lines.append(f"{dest}  {len(machines)}  {job_count}")
        for machine, count in machines:
            lines.append(f"  {machine}  {count}")
    return "\n".join(lines)


def _cmd_jobs(config_path: str | None) -> int:
    try:
        config = _campaign(config_path)
        rows = attach_prom(
            open_backend(config).query(config.campaign_id),
            config.submit.prom_path,
        )
    except (ConfigError, HomeError, DesiredError, CondorError) as exc:
        _log_error("jobs", exc)
        return 1
    print(format_jobs(rows))
    print(format_workers(rows))
    return 0


def _live_campaign(config_path: str | None) -> Config:
    """The home files as they are now, whether or not they are in force."""
    home = remember_home()
    active = latest_name(controlroom(home))
    current = None if active is None else open_campaign(config_path)
    config = load_live(home, controller_path(home, config_path), current).config
    assert config is not None
    return config


def _table(rows: list[tuple[str, ...]]) -> str:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    return "\n".join(
        "  ".join(field.ljust(widths[i]) for i, field in enumerate(row)).rstrip()
        for row in rows
    )


def _link_jobs(desired: DesiredState | None) -> dict[tuple[str, str], tuple[float, int | None]]:
    """Rate and job count of each link. The count is ``None`` when uncapped."""
    if desired is None or desired.config is None:
        return {}
    links: dict[tuple[str, str], tuple[float, int | None]] = {}
    for cell in desired.cells:
        rates = rates_for_cell(cell.rate_gbps, desired.config)
        links[(cell.source, cell.dest)] = (
            cell.rate_gbps,
            None if rates is None else len(rates),
        )
    return links


def _jobs_changing_rate(old: DesiredState, new: DesiredState) -> int | None:
    """Queued jobs the loop will replace. ``None`` when a job count is unknown."""
    assert old.config is not None and new.config is not None
    before = {(cell.source, cell.dest): cell.rate_gbps for cell in old.cells}
    changing = 0
    for cell in new.cells:
        if (cell.source, cell.dest) not in before:
            continue
        rates = (
            rates_for_cell(before[(cell.source, cell.dest)], old.config),
            rates_for_cell(cell.rate_gbps, new.config),
        )
        if rates == (None, None):
            continue
        if rates[0] is None or rates[1] is None:
            return None
        changing += sum(1 for was, now in zip(*rates, strict=False) if was != now)
    return changing


def format_diff(
    old: DesiredState | None,
    new: DesiredState,
    old_settings: dict[str, object],
    new_settings: dict[str, object],
) -> str:
    before, after = _link_jobs(old), _link_jobs(new)
    lines: list[str] = []
    rows: list[tuple[str, ...]] = []
    for link in sorted(before.keys() | after.keys()):
        if before.get(link) == after.get(link):
            continue
        old_rate, old_jobs = before.get(link, (0.0, 0))
        new_rate, new_jobs = after.get(link, (0.0, 0))
        mark = "+" if link not in before else "-" if link not in after else "~"
        jobs = (
            f"{'?' if old_jobs is None else old_jobs} -> "
            f"{'?' if new_jobs is None else new_jobs}"
        )
        rows.append(
            (mark, link[0], link[1], f"{old_rate:.12g} -> {new_rate:.12g} Gbps", f"{jobs} jobs")
        )
    if rows:
        lines.append(_table(rows))
    changed = [
        key
        for key in sorted(old_settings.keys() | new_settings.keys())
        if old_settings.get(key) != new_settings.get(key)
    ]
    for key in changed:
        lines.append(f"~ {key}: {old_settings.get(key, 'unset')} -> {new_settings.get(key, 'unset')}")
    if not lines:
        return "no changes"
    totals = [
        "?" if any(jobs is None for _rate, jobs in links.values())
        else str(sum(jobs or 0 for _rate, jobs in links.values()))
        for links in (before, after)
    ]
    rate = [sum(rate for rate, _jobs in links.values()) for links in (before, after)]
    lines.append(
        f"total: {len(before)} -> {len(after)} links, "
        f"{rate[0]:.12g} -> {rate[1]:.12g} Gbps, {totals[0]} -> {totals[1]} jobs"
    )
    if old is not None:
        changing = _jobs_changing_rate(old, new)
        if changing is None:
            lines.append("jobs replaced because their rate changes: ?")
        elif changing:
            lines.append(f"jobs replaced because their rate changes: {changing}")
        elif any(key.split(".")[0] not in ("state", "reason") for key in changed):
            lines.append("queued jobs keep their settings; new jobs use the new ones")
    if new.state != "running":
        lines.append(
            "state is paused: nothing is submitted or removed"
            if new.state == "paused"
            else "state is stopped: every job is removed"
        )
    return "\n".join(lines)


def _cmd_diff(config_path: str | None) -> int:
    """Compare the home files with the version in force."""
    try:
        home = remember_home()
        controller = controller_path(home, config_path)
        root = controlroom(home)
        name = latest_name(root)
        old = None if name is None else load_version(root, name, home=home)
        new = load_live(home, controller, None if old is None else old.config)
        settings = (
            {} if name is None else controller_settings(read_version(root, name).controller)
        )
        text = format_diff(
            old, new, settings, controller_settings(read_live(home, controller).controller)
        )
    except (ConfigError, HomeError, DesiredError) as exc:
        _log_error("diff", exc)
        return 2
    print(text)
    return 0


def _cmd_rollback(version: str | None, config_path: str | None) -> int:
    try:
        home = remember_home()
        name, backups = restore_version(home, controller_path(home, config_path), version)
        state = load_version(controlroom(home), name, home=home).state
    except (ConfigError, HomeError, DesiredError) as exc:
        _log_error("rollback", exc)
        return 2
    for path in backups:
        print(f"kept your unsaved edit as {path.name}")
    print(f"restored {name} (state {state}); a running controller adopts it in about two passes")
    return 0


def _live_state(home: Path, controller: Path, name: str, current: Config | None) -> str:
    try:
        if read_live(home, controller) == read_version(controlroom(home), name):
            return "in force"
        load_live(home, controller, current)
    except (ConfigError, DesiredError) as exc:
        return f"REJECTED: {exc}"
    return "edited, not in force yet (see tckestrel diff)"


def format_links(
    desired: DesiredState, jobs: list[JobRecord], notes: dict[str, str]
) -> str:
    """One row per matrix link, with what the queue holds for it."""
    by_link: dict[tuple[str, str], list[JobRecord]] = {}
    for job in jobs_in_queue(jobs):
        by_link.setdefault((job.source, job.dest), []).append(job)
    rows: list[tuple[str, ...]] = [
        ("source", "dest", "target_gbps", "achieved_gbps", "X", "running", "idle", "held", "note")
    ]
    for (source, dest), (target, count) in sorted(_link_jobs(desired).items()):
        queued = by_link.get((source, dest), [])
        status = Counter(job.status for job in queued)
        rate = chirp_rate(queued)
        rows.append(
            (
                source,
                dest,
                f"{target:.12g}",
                "-" if rate is None else f"{bps_to_gbps(rate.achieved_bps):.3g}",
                "?" if count is None else str(count),
                str(status["Running"]),
                str(status["Idle"]),
                str(status["Held"]),
                notes.get(cell_key(source, dest), ""),
            )
        )
    return _table(rows)


def _cmd_status(config_path: str | None) -> int:
    try:
        home = remember_home()
        root = controlroom(home)
        name = latest_name(root)
        if name is None:
            print("no version in force; tckestrel run has not started here")
            return 0
        desired = load_version(root, name, home=home)
        config = desired.config
        assert config is not None
        live = _live_state(home, controller_path(home, config_path), name, config)
        print(f"version  {name}  {desired.state}  {desired.reason}".rstrip())
        print(f"files    {live}")
        health = load_health(home)
        if health is not None:
            age = max(0, int(time.time() - health.finished_at))
            result = (
                f"FAILED, {health.failures} in a row: {health.error}"
                if health.failures
                else "ok"
            )
            print(f"last pass  {age} s ago  {result}")
        print("history  " + "  ".join(version_names(root)[-5:]))
        jobs = attach_prom(
            open_backend(config).query(config.campaign_id), config.submit.prom_path
        )
    except (ConfigError, HomeError, DesiredError, CondorError, OSError) as exc:
        _log_error("status", exc)
        return 1
    print()
    now = time.time()
    notes = {
        key: f"{stop.reason}; "
        + (
            "probing"
            if stop.probing(now)
            else f"probe in {math.ceil((stop.since + FAILED_WAIT_S - now) / 60)} min"
        )
        for key, stop in load_state(state_path(config), now).stopped.items()
    }
    print(format_links(desired, jobs, notes))
    return 0


def _cmd_dry_run(config_path: str | None) -> int:
    """Print the plan for the home files. Do not query the database or submit."""
    try:
        config = _live_campaign(config_path)
        rows = build_plan(config)
    except (ConfigError, HomeError, DesiredError, MatrixError, CampaignError, PlanError) as exc:
        _log_error("run", exc)
        return 1
    print(format_table(rows, uncapped=config.plan.uncapped))
    if has_missing(rows):
        logging.getLogger("tckestrel.run").error(
            "one or more cells have no links.csv row or job list"
        )
        return 1
    return 0


def _cmd_test(config_path: str | None) -> int:
    """Open the Rucio database and query the schedd. Do not submit."""
    from tckestrel.rucio_db import RucioDbError, connect_rucio

    try:
        config = _campaign(config_path)
    except (ConfigError, HomeError, DesiredError) as exc:
        _log_error("run", exc)
        return 1
    try:
        connection = connect_rucio()
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1 FROM dual")
            row = cursor.fetchone()
        finally:
            connection.close()
        if row is None or row[0] != 1:
            raise RucioDbError("database query failed")
    except (RucioDbError, OSError) as exc:
        _log_error("run", exc)
        return 1
    except Exception as exc:
        _log_error(
            "run",
            RucioDbError(f"database query failed: {exc.__class__.__name__}: {exc}"),
        )
        return 1
    try:
        jobs = open_backend(config).query(config.campaign_id)
    except CondorError as exc:
        _log_error("run", exc)
        return 1
    print(f"database ok\ncondor ok  {len(jobs)} jobs")
    return 0


def _log_level_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    _add_log_level(parser)
    return parser


def _add_log_level(parser: argparse.ArgumentParser) -> None:
    """Accept ``--log-level`` before the command and after it.

    ``default=SUPPRESS`` keeps a flag parsed by one parser from being
    cleared by the other parser's default.
    """
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=argparse.SUPPRESS,
        help="stderr log level (default INFO, or TCKESTREL_LOG_LEVEL)",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tckestrel",
        description="Fleet controller for xrdhover WAN-hold jobs on HTCondor.",
        epilog=(
            "One tckestrel run holds the campaign until SIGTERM. "
            "run --dry-run prints the plan and does not submit. "
            "run --test checks the Rucio database and a condor query. "
            "A second tckestrel run exits 2."
        ),
    )
    _add_log_level(parser)
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    config = argparse.ArgumentParser(add_help=False)
    config.add_argument(
        "-c",
        "--config",
        default=None,
        help="controller YAML (default: $TCKESTREL_HOME/controller.yaml)",
    )

    run = sub.add_parser(
        "run",
        parents=[config, _log_level_parser()],
        help="hold each cell at X until SIGTERM",
    )
    run.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan and exit; do not query the database or submit",
    )
    run.add_argument(
        "--test",
        action="store_true",
        help="check the Rucio database connection and a condor query, then exit",
    )
    run.add_argument(
        "--validate",
        action="store_true",
        help="run xrdhover validate on job.json",
    )
    sub.add_parser(
        "jobs",
        parents=[config, _log_level_parser()],
        help="query campaign jobs on the schedd",
    )
    sub.add_parser(
        "diff",
        parents=[config, _log_level_parser()],
        help="show what the edited home files would change",
    )
    sub.add_parser(
        "status",
        parents=[config, _log_level_parser()],
        help="show the version in force and each link's jobs",
    )
    rollback = sub.add_parser(
        "rollback",
        parents=[config, _log_level_parser()],
        help="copy an earlier version back over the home files",
    )
    rollback.add_argument(
        "version",
        nargs="?",
        default=None,
        help="saved version (default: the one before the version in force)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        level = resolve_level(getattr(args, "log_level", None))
    except LogConfigError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    configure(level)
    from tckestrel import prepare as prepare_mod

    try:
        prepare_mod.load_project_secrets()
    except prepare_mod.PrepareError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    if args.command == "run" and args.dry_run and args.test:
        parser.error("--dry-run and --test are separate checks")
    if args.command == "run" and args.dry_run:
        return _cmd_dry_run(args.config)
    if args.command == "run" and args.test:
        return _cmd_test(args.config)
    if args.command == "run":
        return run_command(
            args.config,
            run_once=False,
            dry_run=False,
            validate=args.validate,
        )
    if args.command == "jobs":
        return _cmd_jobs(args.config)
    if args.command == "diff":
        return _cmd_diff(args.config)
    if args.command == "status":
        return _cmd_status(args.config)
    if args.command == "rollback":
        return _cmd_rollback(args.version, args.config)
    parser.error(f"unknown command: {args.command}")
    return 2
