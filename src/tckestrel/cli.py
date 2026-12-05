"""tckestrel command-line interface."""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

from tckestrel.log import LogConfigError, configure, resolve_level
from tckestrel.cache import PrefixCache
from tckestrel.campaign import CampaignError
from tckestrel.backends.condor import CondorError, campaign_constraint
from tckestrel.scheduler import JobRecord, open_backend, worker_node
from tckestrel.config import Config, ConfigError
from tckestrel.desired import DesiredError, open_campaign
from tckestrel.home import HomeError
from tckestrel.run import run_command
from tckestrel.matrix import MatrixError
from tckestrel.prepare import PrepareError, format_prepare, prepare_campaign
from tckestrel.payload import (
    Payload,
    PayloadError,
    ensure_payload,
)
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing
from tckestrel.render import (
    RenderError,
    RenderedJob,
    render_cell,
    validate_workload,
)
from tckestrel.resolve import (
    ResolveError,
    ResolvedSlice,
    cache_file,
    default_backend,
    resolve_cell,
    resolve_plan,
)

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
        "uncapped" if uncapped else f"{row.job_rate_gbps:.12g}",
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


def format_resolve(result: ResolvedSlice) -> str:
    lines = [
        f"source    {result.source}",
        f"dest      {result.dest}",
        f"rse       {result.rse}",
        f"endpoint  {result.endpoint}",
        f"cache     {'hit' if result.cache_hit else 'miss'}",
        "",
    ]
    lines.extend(pfn.path for pfn in result.pfns)
    return "\n".join(lines)


def _campaign(config_path: str | None) -> Config:
    """The snapshot ``latest`` names, or the seed when that link is absent."""
    return open_campaign(config_path)


def _cmd_resolve(config_path: str | None) -> int:
    try:
        config = _campaign(config_path)
        results = resolve_plan(
            config,
            cache=PrefixCache(cache_file(config)),
        )
    except (ConfigError, HomeError, DesiredError, MatrixError, CampaignError, PlanError, ResolveError) as exc:
        _log_error("resolve", exc)
        return 1
    print("\n\n".join(format_resolve(result) for result in results))
    return 0


def format_payload(result: Payload) -> str:
    return "\n".join(
        [
            f"arch      {result.arch}",
            f"version   {result.version}",
            f"path      {result.path}",
            f"fetched   {'true' if result.fetched else 'false'}",
        ]
    )


def _cmd_payload(config_path: str | None) -> int:
    try:
        config = _campaign(config_path)
        result = ensure_payload(config)
    except (ConfigError, HomeError, DesiredError, PayloadError) as exc:
        _log_error("payload", exc)
        return 1
    print(format_payload(result))
    return 0


def format_render(result: RenderedJob) -> str:
    return "\n".join(
        [
            f"source    {result.source}",
            f"dest      {result.dest}",
            f"rse       {result.rse}",
            f"endpoint  {result.endpoint}",
            f"run_id    {result.run_id}",
            f"job_id    {result.job_id}",
            f"job.json  {result.job_json}",
            f"files.txt {result.files_txt}",
        ]
    )


def _cmd_render(config_path: str | None, validate: bool) -> int:
    try:
        config = _campaign(config_path)
        rows = build_plan(config)
        if not rows:
            raise RenderError("plan has no cells to render")
        missing = [f"{row.source},{row.dest}" for row in rows if row.missing]
        if missing:
            raise RenderError(f"no links.csv row or sidecar for {', '.join(missing)}")
        xrdhover = None
        validator = None
        if validate:
            xrdhover = ensure_payload(config).path
            validator = validate_workload
        store = PrefixCache(cache_file(config))
        results = []
        for row in rows:
            stamped = resolve_cell(
                config,
                row.source,
                row.dest,
                backend=default_backend(),
                cache=store,
            )
            results.append(
                render_cell(
                    config,
                    row.source,
                    row.dest,
                    backend=default_backend(),
                    cache=store,
                    validate=validator,
                    xrdhover=xrdhover,
                    cell=row,
                    resolved=stamped,
                )
            )
    except (
        ConfigError,
        HomeError,
        DesiredError,
        MatrixError,
        CampaignError,
        PlanError,
        ResolveError,
        RenderError,
        PayloadError,
    ) as exc:
        _log_error("render", exc)
        return 1
    print("\n\n".join(format_render(result) for result in results))
    return 0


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
            _fmt_opt(row.chirp_wall_s, ".1f"),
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
        rows = open_backend(config).query(config.campaign_id)
    except (ConfigError, HomeError, DesiredError, CondorError) as exc:
        _log_error("jobs", exc)
        return 1
    print(format_jobs(rows))
    print(format_workers(rows))
    return 0


def _cmd_rm(config_path: str | None) -> int:
    try:
        config = _campaign(config_path)
        removed = open_backend(config).remove(config.campaign_id)
    except (ConfigError, HomeError, DesiredError, CondorError) as exc:
        _log_error("rm", exc)
        return 1
    print(f"removed {removed}  {campaign_constraint(config.campaign_id)}")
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


def _cmd_prepare(config_path: str | None) -> int:
    try:
        result = prepare_campaign(config_path)
    except PrepareError as exc:
        _log_error("prepare", exc)
        return 1
    print(format_prepare(result))
    if not result.ok:
        logging.getLogger("tckestrel.prepare").error(
            "one or more cells do not have enough source files"
        )
        return 1
    return 0


def _cmd_plan(config_path: str | None) -> int:
    try:
        config = _campaign(config_path)
        rows = build_plan(config)
    except (ConfigError, HomeError, DesiredError, MatrixError, CampaignError, PlanError) as exc:
        _log_error("plan", exc)
        return 1
    print(format_table(rows, uncapped=config.plan.uncapped))
    if has_missing(rows):
        logging.getLogger("tckestrel.plan").error(
            "one or more cells have no links.csv row or sidecar"
        )
        return 1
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
            "Workflow: prepare → plan → payload → resolve → render → run / jobs / rm. "
            "prepare reads the Rucio database once and writes per-job file lists. "
            "run --run-once resolves and renders, then queues; resolve/render are preflight. "
            "run keeps X in flight per cell until SIGTERM. The matrix selects cells. "
            "YAML holds pool/schedd/site_map."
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

    sub.add_parser(
        "prepare",
        parents=[config, _log_level_parser()],
        help="query Rucio and write a disjoint file list per job",
        description=(
            "Query cms_rucio_prod once and write filelists/<source>__<dest>/job_<k>.csv. "
            "prepare.datasets selects data tiers with Rucio RSE expressions "
            "(src_expression, dest_expression, types). "
            "Each job gets its own 100 GB list. "
            "Credentials are read from secrets/tckestrel.env: "
            "TCKESTREL_RUCIO_DB_USER, TCKESTREL_RUCIO_DB_PASSWORD, "
            "TCKESTREL_RUCIO_DB_DSN (host:port/service_name). "
            "A variable already in the environment wins."
        ),
    )
    sub.add_parser(
        "plan",
        parents=[config, _log_level_parser()],
        help="print cells, N, job rate, and file counts",
    )
    sub.add_parser(
        "resolve",
        parents=[config, _log_level_parser()],
        help="stamp planned LFNs with root:// PFNs",
    )
    sub.add_parser(
        "payload",
        parents=[config, _log_level_parser()],
        help="fetch the xrdhover release binary if missing",
    )
    render = sub.add_parser(
        "render",
        parents=[config, _log_level_parser()],
        help="write job.json and files.txt for every planned cell",
    )
    render.add_argument(
        "--validate",
        action="store_true",
        help="run xrdhover validate on job.json",
    )
    run = sub.add_parser(
        "run",
        parents=[config, _log_level_parser()],
        help="hold each cell at X until SIGTERM",
    )
    run.add_argument(
        "--run-once",
        action="store_true",
        help="submit the plan once and exit",
    )
    run.add_argument(
        "--dry-run",
        action="store_true",
        help="write job.sub without contacting the schedd (requires --run-once)",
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
        "rm",
        parents=[config, _log_level_parser()],
        help="condor_rm the campaign",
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

    prepare_mod.load_project_secrets(Path.cwd())
    config_path = getattr(args, "config", None)
    if config_path:
        prepare_mod.load_project_secrets(Path(config_path))
    if args.command == "run" and args.dry_run and not args.run_once:
        parser.error("--dry-run requires --run-once")
    if args.command == "prepare":
        return _cmd_prepare(args.config)
    if args.command == "plan":
        return _cmd_plan(args.config)
    if args.command == "resolve":
        return _cmd_resolve(args.config)
    if args.command == "payload":
        return _cmd_payload(args.config)
    if args.command == "render":
        return _cmd_render(args.config, args.validate)
    if args.command == "run":
        return run_command(
            args.config,
            run_once=args.run_once,
            dry_run=args.dry_run,
            validate=args.validate,
        )
    if args.command == "jobs":
        return _cmd_jobs(args.config)
    if args.command == "rm":
        return _cmd_rm(args.config)
    if args.command == "desired":
        return _cmd_desired(args.desired_command, args.config)
    parser.error(f"unknown command: {args.command}")
    return 2
