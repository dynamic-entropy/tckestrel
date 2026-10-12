"""tckestrel command-line interface."""

from __future__ import annotations

import argparse
import sys
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import replace

from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.campaign import CampaignError
from tckestrel.backends.condor import CondorError, campaign_constraint
from tckestrel.scheduler import JobRecord, open_backend, worker_node
from tckestrel.config import ConfigError, load_config
from tckestrel.loop import (
    LoopError,
    PushgatewayRates,
    format_tick,
    load_state,
    loop_log_path,
    loop_pid_path,
    run_tick,
    write_loop_metrics,
    save_state,
    state_path,
)
from tckestrel.matrix import MatrixError
from tckestrel.payload import (
    Payload,
    PayloadError,
    ensure_payload,
)
from tckestrel.plan import PlanError, PlannedCell, build_plan, has_missing
from tckestrel.render import (
    RenderError,
    RenderedJob,
    link_id,
    render_cell,
    validate_workload,
    workload_seed,
)
from tckestrel.resolve import (
    ResolveError,
    ResolvedSlice,
    cache_file,
    default_backend,
    resolve_cell,
    resolve_plan,
)
from tckestrel.submit import SubmitError, SubmittedJob, submit_plan
from tckestrel.metrics import (
    DEFAULT_INTERVAL_S,
    MetricsError,
    default_metrics_path,
    detach_metrics_process,
    inspect_metrics_pid,
    metrics_log_path,
    metrics_pid_path,
    run_metrics_watch,
    stop_metrics_daemon,
    write_metrics_pid,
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


def _cmd_resolve(
    config_path: str,
    site_map: str | None,
) -> int:
    try:
        config = load_config(config_path)
        results = resolve_plan(
            config,
            backend=default_backend(),
            cache=PrefixCache(cache_file(config)),
            site_map=Path(site_map) if site_map else None,
        )
    except (ConfigError, MatrixError, CampaignError, PlanError, ResolveError) as exc:
        print(f"tckestrel resolve: {exc}", file=sys.stderr)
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


def _cmd_payload(config_path: str, arch: str | None) -> int:
    try:
        config = load_config(config_path)
        result = ensure_payload(config, arch)
    except (ConfigError, PayloadError) as exc:
        print(f"tckestrel payload: {exc}", file=sys.stderr)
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


def _cmd_render(
    config_path: str,
    site_map: str | None,
    out: str | None,
    job_id: str | None,
    validate: bool,
) -> int:
    try:
        config = load_config(config_path)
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
        single = len(rows) == 1 and rows[0].n_jobs == 1
        store = PrefixCache(cache_file(config))
        results = []
        for row in rows:
            stamped = resolve_cell(
                config,
                row.source,
                row.dest,
                backend=default_backend(),
                cache=store,
                site_map=Path(site_map) if site_map else None,
            )
            for index in range(row.n_jobs):
                if row.n_jobs == 1:
                    issued = job_id if single else None
                else:
                    issued = f"{link_id(row.source, row.dest)}__{index}"
                results.append(
                    render_cell(
                        config,
                        row.source,
                        row.dest,
                        job_id=issued,
                        out_dir=Path(out) if out and single else None,
                        backend=default_backend(),
                        cache=store,
                        site_map=Path(site_map) if site_map else None,
                        validate=validator,
                        xrdhover=xrdhover,
                        cell=row,
                        resolved=stamped,
                        seed=workload_seed(index),
                    )
                )
    except (
        ConfigError,
        MatrixError,
        CampaignError,
        PlanError,
        ResolveError,
        RenderError,
        PayloadError,
    ) as exc:
        print(f"tckestrel render: {exc}", file=sys.stderr)
        return 1
    print("\n\n".join(format_render(result) for result in results))
    return 0


def format_submit(result: SubmittedJob) -> str:
    submitted = "false" if result.result is None else result.result.cluster_proc
    if result.spec.queue_count > 1:
        return (
            f"{result.rendered.source}  {result.rendered.dest}  "
            f"queue {result.spec.queue_count}  submitted {submitted}"
        )
    return (
        f"{result.rendered.source}  {result.rendered.dest}  "
        f"{result.rendered.job_id}  submitted {submitted}"
    )


def _cmd_submit(
    config_path: str,
    site_map: str | None,
    out: str | None,
    job_id: str | None,
    validate: bool,
    dry_run: bool,
    pool: str | None,
    schedd: str | None,
    accounting_group: str | None,
) -> int:
    do_submit = not dry_run
    try:
        config = load_config(config_path)
        if accounting_group:
            config = replace(
                config,
                auth=replace(config.auth, accounting_group=accounting_group),
            )
        jobs = submit_plan(
            config,
            job_id=job_id,
            out_dir=Path(out) if out else None,
            backend=default_backend(),
            cache=PrefixCache(cache_file(config)),
            site_map=Path(site_map) if site_map else None,
            condor=open_backend(config, pool=pool, schedd=schedd) if do_submit else None,
            validate=validate,
            submit=do_submit,
        )
    except (
        ConfigError,
        MatrixError,
        CampaignError,
        PlanError,
        ResolveError,
        RenderError,
        PayloadError,
        SubmitError,
        CondorError,
    ) as exc:
        print(f"tckestrel submit: {exc}", file=sys.stderr)
        return 1
    print("\n".join(format_submit(job) for job in jobs))
    queued = sum(job.spec.queue_count for job in jobs if job.result is not None)
    print(f"queued {queued}  written {len(jobs)}")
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


def _cmd_jobs(
    config_path: str,
    pool: str | None,
    schedd: str | None,
) -> int:
    try:
        config = load_config(config_path)
        rows = open_backend(config, pool=pool, schedd=schedd).query(config.campaign_id)
    except (ConfigError, CondorError) as exc:
        print(f"tckestrel jobs: {exc}", file=sys.stderr)
        return 1
    print(format_jobs(rows))
    print(format_workers(rows))
    return 0


def _cmd_rm(
    config_path: str,
    pool: str | None,
    schedd: str | None,
) -> int:
    try:
        config = load_config(config_path)
        removed = open_backend(config, pool=pool, schedd=schedd).remove(config.campaign_id)
    except (ConfigError, CondorError) as exc:
        print(f"tckestrel rm: {exc}", file=sys.stderr)
        return 1
    print(f"removed {removed}  {campaign_constraint(config.campaign_id)}")
    return 0


def _metrics_flag_conflict(
    once: bool, background: bool, status: bool, stop: bool
) -> str | None:
    selected = [
        name
        for name, flag in (
            ("--background", background),
            ("--once", once),
            ("--status", status),
            ("--stop", stop),
        )
        if flag
    ]
    if len(selected) > 1:
        return f"{' '.join(selected)} cannot be combined"
    return None


def _cmd_metrics_status(pid_path: Path, log_path: Path) -> int:
    state, pid = inspect_metrics_pid(pid_path)
    if state == "running":
        print(f"running  pid {pid}")
        print(f"pidfile  {pid_path}")
        print(f"log      {log_path}")
        return 0
    if state == "stale":
        pid_path.unlink(missing_ok=True)
        extra = f"  stale pid {pid}" if pid is not None else ""
        print(f"stopped{extra}")
        return 1
    print("stopped")
    return 1


def _cmd_metrics(
    config_path: str,
    pool: str | None,
    schedd: str | None,
    out: str | None,
    interval_s: float,
    once: bool,
    background: bool,
    status: bool = False,
    stop: bool = False,
) -> int:
    try:
        conflict = _metrics_flag_conflict(once, background, status, stop)
        if conflict:
            raise MetricsError(conflict)
        config = load_config(config_path)
        dest = Path(out) if out else default_metrics_path(config.submit.chirp_prom_path)
        pid_path = metrics_pid_path(dest)
        log_path = metrics_log_path(dest)
        if status:
            return _cmd_metrics_status(pid_path, log_path)
        if stop:
            stopped = stop_metrics_daemon(pid_path)
            if stopped is None:
                print("stopped")
            else:
                print(f"stopped  pid {stopped}")
            return 0
        if background:
            state, pid = inspect_metrics_pid(pid_path)
            if state == "running":
                raise MetricsError(f"already running pid {pid}")
            if state == "stale":
                pid_path.unlink(missing_ok=True)
            child = detach_metrics_process(log_path, pid_path)
            if child is not None:
                write_metrics_pid(pid_path, child)
                print(f"pid {child}")
                print(f"log {log_path}")
                print(f"pidfile {pid_path}")
                return 0
        client = open_backend(config, pool=pool, schedd=schedd)
        campaign = config.campaign_id

        def query() -> list[JobRecord]:
            return client.query(campaign)

        def on_write(n: int) -> None:
            print(f"wrote {dest}  jobs {n}", flush=True)

        result = run_metrics_watch(
            query,
            dest,
            campaign,
            interval_s=interval_s,
            once=once,
            on_write=on_write,
        )
    except (ConfigError, CondorError, MetricsError, OSError) as exc:
        print(f"tckestrel metrics: {exc}", file=sys.stderr)
        return 1
    if result == "done":
        print(f"done {campaign}")
    return 0


def _cmd_loop(
    config_path: str,
    site_map: str | None,
    pool: str | None,
    schedd: str | None,
    once: bool,
    interval: float | None,
    background: bool = False,
    status: bool = False,
    stop: bool = False,
) -> int:
    try:
        conflict = _metrics_flag_conflict(once, background, status, stop)
        if conflict:
            raise LoopError(conflict)
        config = load_config(config_path)
        pid_path = loop_pid_path(config)
        log_path = loop_log_path(config)
        if status:
            return _cmd_metrics_status(pid_path, log_path)
        if stop:
            stopped = stop_metrics_daemon(pid_path)
            if stopped is None:
                print("stopped")
            else:
                print(f"stopped  pid {stopped}")
            return 0
        cells = build_plan(config)
    except (ConfigError, MatrixError, CampaignError, PlanError, LoopError, MetricsError) as exc:
        print(f"tckestrel loop: {exc}", file=sys.stderr)
        return 1
    if has_missing(cells):
        print(
            "tckestrel loop: one or more cells have no links.csv row or sidecar",
            file=sys.stderr,
        )
        return 1
    if not cells:
        print("tckestrel loop: plan has no cells", file=sys.stderr)
        return 1

    tick_s = (
        float(interval)
        if interval is not None
        else float(config.submit.snapshot_interval_s)
    )
    condor = open_backend(config, pool=pool, schedd=schedd)
    path = state_path(config)
    site = Path(site_map) if site_map else None
    rate_source = (
        PushgatewayRates(config.submit.pushgateway_url)
        if config.submit.pushgateway_url
        else None
    )
    if background:
        try:
            state, pid = inspect_metrics_pid(pid_path)
            if state == "running":
                raise LoopError(f"already running pid {pid}")
            if state == "stale":
                pid_path.unlink(missing_ok=True)
            child = detach_metrics_process(log_path, pid_path)
            if child is not None:
                write_metrics_pid(pid_path, child)
                print(f"pid {child}")
                print(f"log {log_path}")
                print(f"pidfile {pid_path}")
                return 0
        except (LoopError, MetricsError, OSError) as exc:
            print(f"tckestrel loop: {exc}", file=sys.stderr)
            return 1

    binary: Payload | None = None
    backend = None
    store: PrefixCache | None = None

    def submit_one(source: str, dest: str, index: int) -> None:
        nonlocal binary, backend, store
        cell = next(row for row in cells if row.source == source and row.dest == dest)
        if binary is None:
            binary = ensure_payload(config)
        if backend is None or store is None:
            backend = default_backend()
            store = PrefixCache(cache_file(config))
        submit_cell(
            config,
            source,
            dest,
            job_id=f"{link_id(source, dest)}__{index}",
            backend=backend,
            cache=store,
            site_map=site,
            condor=condor,
            payload=binary,
            submit=True,
            cell=cell,
            seed=workload_seed(index),
        )

    def one_tick() -> None:
        now = time.time()
        state = load_state(path, now)
        actions = run_tick(
            config,
            cells,
            condor,
            state,
            now,
            submit_one,
            rate_source=rate_source,
        )
        save_state(path, state)
        try:
            metrics_path = write_loop_metrics(config, actions, state, now)
        except OSError as exc:
            print(f"tckestrel loop: metrics: {exc}", flush=True)
        else:
            print(f"metrics {metrics_path}", flush=True)
        print(format_tick(actions), flush=True)

    try:
        if once:
            one_tick()
            return 0
        while True:
            one_tick()
            time.sleep(tick_s)
    except KeyboardInterrupt:
        return 0
    except (
        CondorError,
        SubmitError,
        ResolveError,
        RenderError,
        PayloadError,
        LoopError,
        CampaignError,
        OSError,
    ) as exc:
        print(f"tckestrel loop: {exc}", file=sys.stderr)
        return 1


def _cmd_plan(config_path: str) -> int:
    try:
        config = load_config(config_path)
        rows = build_plan(config)
    except (ConfigError, MatrixError, CampaignError, PlanError) as exc:
        print(f"tckestrel plan: {exc}", file=sys.stderr)
        return 1
    print(format_table(rows, uncapped=config.plan.uncapped))
    if has_missing(rows):
        print(
            "tckestrel plan: one or more cells have no links.csv row or sidecar",
            file=sys.stderr,
        )
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tckestrel",
        description="Fleet controller for xrdhover WAN-hold jobs on HTCondor.",
        epilog=(
            "Workflow: plan → payload → resolve → render → submit → loop / jobs / metrics / rm. "
            "submit already resolves and renders; resolve/render are preflight. "
            "loop keeps N in flight per cell. The matrix selects cells. "
            "YAML holds pool/schedd/site_map."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    config = argparse.ArgumentParser(add_help=False)
    config.add_argument("-c", "--config", required=True, help="controller YAML")

    site_map = argparse.ArgumentParser(add_help=False)
    site_map.add_argument(
        "--site-map",
        dest="site_map",
        help="site_map.csv if the sidecar has no rse column (else YAML / filelists_dir)",
    )

    condor = argparse.ArgumentParser(add_help=False)
    condor.add_argument("--pool", help="collector (-pool); default YAML submit.condor_pool")
    condor.add_argument(
        "--schedd", help="remote schedd (-remote); default YAML submit.condor_schedd"
    )

    job_files = argparse.ArgumentParser(add_help=False)
    job_files.add_argument(
        "--out",
        help="write job files here (single-cell N=1 plan only; default under filelists_dir)",
    )
    job_files.add_argument(
        "--job-id",
        dest="job_id",
        help="sinks.job_id / Pushgateway replica (single-cell N=1 only; default SOURCE__DEST)",
    )
    job_files.add_argument(
        "--validate",
        action="store_true",
        help="run xrdhover validate on job.json",
    )

    sub.add_parser(
        "plan",
        parents=[config],
        help="print cells, N, job rate, and file counts",
    )
    sub.add_parser(
        "resolve",
        parents=[config, site_map],
        help="stamp planned LFNs with root:// PFNs",
    )
    payload = sub.add_parser(
        "payload",
        parents=[config],
        help="fetch the xrdhover release binary if missing",
    )
    payload.add_argument(
        "--arch",
        help=(
            "GitHub or Condor arch (linux-amd64 / X86_64, linux-aarch64 / aarch64); "
            "default YAML submit.requirements.arch"
        ),
    )
    sub.add_parser(
        "render",
        parents=[config, site_map, job_files],
        help="write job.json and files.txt for every planned cell",
    )
    submit = sub.add_parser(
        "submit",
        parents=[config, site_map, job_files, condor],
        help="queue N jobs per cell (resolves and renders first)",
    )
    submit.add_argument(
        "--dry-run",
        action="store_true",
        help="write job.sub without contacting the schedd",
    )
    submit.add_argument(
        "--accounting-group",
        dest="accounting_group",
        help="Condor accounting_group / +AccountingGroup; default YAML auth.accounting_group",
    )
    sub.add_parser(
        "jobs",
        parents=[config, condor],
        help="query campaign jobs on the schedd",
    )
    metrics = sub.add_parser(
        "metrics",
        parents=[config, condor],
        help="write campaign ClassAds as Prometheus text until the queue is empty",
    )
    metrics.add_argument(
        "--out",
        dest="metrics_out",
        help=(
            "tckestrel.prom path; default submit.chirp_prom_path/tckestrel.prom "
            "or ~/alloy/textfile_collector/tckestrel.prom"
        ),
    )
    metrics.add_argument(
        "--interval",
        dest="metrics_interval",
        type=float,
        default=DEFAULT_INTERVAL_S,
        metavar="SEC",
        help=f"seconds between scrapes (default {int(DEFAULT_INTERVAL_S)})",
    )
    metrics.add_argument(
        "--once",
        action="store_true",
        help="write one scrape and exit (do not wait for the campaign to finish)",
    )
    metrics.add_argument(
        "--background",
        action="store_true",
        help="fork, detach the tty, and return; writes go to <out>.log and <out>.pid",
    )
    metrics.add_argument(
        "--status",
        dest="metrics_status",
        action="store_true",
        help="print whether the --background daemon is running (exit 0) or stopped (exit 1)",
    )
    metrics.add_argument(
        "--stop",
        dest="metrics_stop",
        action="store_true",
        help="SIGTERM the --background daemon recorded in <out>.pid",
    )
    sub.add_parser(
        "rm",
        parents=[config, condor],
        help="condor_rm the campaign",
    )
    loop = sub.add_parser(
        "loop",
        parents=[config, site_map, condor],
        help="hold each cell at N; Idle counts as in-flight",
    )
    loop.add_argument(
        "--once",
        action="store_true",
        help="run one tick and exit",
    )
    loop.add_argument(
        "--interval",
        type=float,
        default=None,
        metavar="SEC",
        help="seconds between ticks (default submit.snapshot_interval_s)",
    )
    loop.add_argument(
        "--background",
        action="store_true",
        help="fork, detach the tty, and return; writes go to loop.log and loop.pid",
    )
    loop.add_argument(
        "--status",
        dest="loop_status",
        action="store_true",
        help="print whether the --background loop is running (exit 0) or stopped (exit 1)",
    )
    loop.add_argument(
        "--stop",
        dest="loop_stop",
        action="store_true",
        help="SIGTERM the --background loop recorded in loop.pid",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "plan":
        return _cmd_plan(args.config)
    if args.command == "resolve":
        return _cmd_resolve(args.config, args.site_map)
    if args.command == "payload":
        return _cmd_payload(args.config, args.arch)
    if args.command == "render":
        return _cmd_render(
            args.config,
            args.site_map,
            args.out,
            args.job_id,
            args.validate,
        )
    if args.command == "submit":
        return _cmd_submit(
            args.config,
            args.site_map,
            args.out,
            args.job_id,
            args.validate,
            args.dry_run,
            args.pool,
            args.schedd,
            args.accounting_group,
        )
    if args.command == "jobs":
        return _cmd_jobs(args.config, args.pool, args.schedd)
    if args.command == "metrics":
        return _cmd_metrics(
            args.config,
            args.pool,
            args.schedd,
            args.metrics_out,
            args.metrics_interval,
            args.once,
            args.background,
            args.metrics_status,
            args.metrics_stop,
        )
    if args.command == "rm":
        return _cmd_rm(args.config, args.pool, args.schedd)
    if args.command == "loop":
        return _cmd_loop(
            args.config,
            args.site_map,
            args.pool,
            args.schedd,
            args.once,
            args.interval,
            args.background,
            args.loop_status,
            args.loop_stop,
        )
    parser.error(f"unknown command: {args.command}")
    return 2
