"""tckestrel command-line interface."""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

from tckestrel.log import LogConfigError, configure, resolve_level
from tckestrel.campaign import CampaignError
from tckestrel.backends.condor import CondorError
from tckestrel.scheduler import JobRecord, open_backend, worker_node
from tckestrel.config import Config, ConfigError
from tckestrel.desired import DesiredError, open_campaign
from tckestrel.home import HomeError
from tckestrel.run import run_command
from tckestrel.matrix import MatrixError
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing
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
    """The snapshot ``latest`` names, or the seed when that link is absent."""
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


def _cmd_desired(action: str, config_path: str | None) -> int:
    from tckestrel.desired import commit_draft, open_draft

    try:
        config = open_campaign(config_path)
        path = open_draft(config) if action == "new" else commit_draft(config)
    except (ConfigError, HomeError, DesiredError) as exc:
        _log_error("desired", exc)
        return 2
    print(path)
    return 0


def _cmd_dry_run(config_path: str | None) -> int:
    """Print the plan. Do not query the database, write lists, or submit."""
    try:
        config = _campaign(config_path)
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
        help="seed controller YAML (default: $TCKESTREL_HOME/controller.yaml)",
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
    desired = sub.add_parser(
        "desired",
        help="open or publish a controller snapshot",
    )
    desired_sub = desired.add_subparsers(dest="desired_command", required=True)
    desired_sub.add_parser(
        "new",
        parents=[config, _log_level_parser()],
        help="copy latest into a draft you can edit",
    )
    desired_sub.add_parser(
        "commit",
        parents=[config, _log_level_parser()],
        help="point latest at the draft",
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
    if args.command == "desired":
        return _cmd_desired(args.desired_command, args.config)
    parser.error(f"unknown command: {args.command}")
    return 2
