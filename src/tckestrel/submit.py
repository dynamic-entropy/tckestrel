"""Render cells and submit Condor jobs (or write dry-run .sub files)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.jdl import LOG_DIR, WRAPPER_NAME, proxy_path, submit_text, wall_time_mins
from tckestrel.scheduler import (
    JobBackend,
    JobSpec,
    SchedulerError,
    SubmitResult,
    open_backend,
)
from tckestrel.config import Config
from tckestrel.payload import Payload, PayloadError, ensure_payload
from tckestrel.plan import PlannedCell, build_plan
from tckestrel.render import (
    RenderError,
    RenderedJob,
    link_id,
    render_cell,
    validate_workload,
    workload_seed,
)
from tckestrel.resolve import ResolveError, ResolvedSlice, cache_file, resolve_cell
from tckestrel.rucio_backend import RucioBackend


class SubmitError(RuntimeError):
    """Job could not be rendered or submitted."""


@dataclass(frozen=True)
class SubmittedJob:
    rendered: RenderedJob
    spec: JobSpec
    submit_file: Path
    payload: Payload
    result: SubmitResult | None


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


def packaged_wrapper() -> Path:
    return Path(__file__).resolve().parent / WRAPPER_NAME


def packaged_stamp() -> Path:
    return Path(__file__).resolve().parent / "stamp_proc.py"


def install_stamp(job_dir: Path) -> Path:
    dest = job_dir / "stamp_proc.py"
    dest.write_bytes(packaged_stamp().read_bytes())
    return dest


def _xrdhover_proxy() -> Path:
    path = proxy_path()
    if path is None:
        raise SubmitError(
            "xrdhover needs a proxy file at secrets/x509up, "
            "or X509_USER_PROXY pointing at a file (storage reads); "
            "Condor IDTOKENS do not provide this"
        )
    return path


def install_wrapper(job_dir: Path) -> Path:
    dest = job_dir / WRAPPER_NAME
    dest.write_bytes(packaged_wrapper().read_bytes())
    dest.chmod(0o755)
    return dest


def make_spec(
    config: Config,
    rendered: RenderedJob,
    executable: Path,
    payload: Path,
    *,
    queue_count: int = 1,
    proc_index: int = 0,
) -> JobSpec:
    return JobSpec(
        executable=executable.resolve(),
        job_dir=rendered.job_json.parent.resolve(),
        dest=rendered.dest,
        campaign_id=config.campaign_id,
        source=rendered.source,
        run_id=rendered.run_id,
        job_id=rendered.job_id,
        proxy=_xrdhover_proxy(),
        required_os=config.payload.required_os,
        request_cpus=config.submit.requirements.cpus,
        request_memory_mb=config.submit.requirements.memory_mb,
        request_disk_mb=config.submit.requirements.disk_mb,
        event_log=(
            config.filelists_dir / ".tckestrel" / "condor.log"
            if config.filelists_dir is not None
            else None
        ),
        payload=payload.resolve(),
        cmssw=config.payload.cmssw,
        keep_claim_idle_s=config.submit.keep_claim_idle_s,
        accounting_group=config.auth.accounting_group,
        arch=config.submit.requirements.arch,
        opsys=config.submit.requirements.opsys,
        xrd_loglevel=config.payload.xrd_loglevel,
        queue_count=queue_count,
        max_wall_time_mins=wall_time_mins(config.plan.wall_s),
        proc_index=proc_index,
    )


def submit_cell(
    config: Config,
    source: str,
    dest: str,
    *,
    job_id: str | None = None,
    out_dir: Path | None = None,
    backend: RucioBackend | None = None,
    cache: PrefixCache | None = None,
    site_map: Path | None = None,
    condor: JobBackend | None = None,
    payload: Payload | None = None,
    validate: bool = False,
    submit: bool = False,
    cell: PlannedCell | None = None,
    resolved: ResolvedSlice | None = None,
    seed: int = 1,
    index: int = 0,
) -> SubmittedJob:
    _xrdhover_proxy()
    try:
        binary = payload or ensure_payload(config)
        rendered = render_cell(
            config,
            source,
            dest,
            job_id=job_id,
            out_dir=out_dir,
            backend=backend,
            cache=cache if cache is not None else PrefixCache(cache_file(config)),
            site_map=site_map,
            validate=validate_workload if validate else None,
            xrdhover=binary.path if validate else None,
            cell=cell,
            resolved=resolved,
            seed=seed,
            only_index=index,
        )
        wrapper = install_wrapper(rendered.job_json.parent)
        install_stamp(rendered.job_json.parent)
        spec = make_spec(config, rendered, wrapper, binary.path, proc_index=index)
        (spec.job_dir / LOG_DIR).mkdir(parents=True, exist_ok=True)
        if spec.event_log is not None:
            spec.event_log.parent.mkdir(parents=True, exist_ok=True)
        submit_file = rendered.job_json.parent / "job.sub"
        submit_file.write_text(submit_text(spec), encoding="utf-8")
        result = None
        if submit:
            client = condor if condor is not None else open_backend()
            result = client.submit(spec)
    except (SchedulerError, SubmitError, RenderError, PayloadError, ResolveError):
        raise
    except Exception as exc:
        raise SubmitError(str(exc)) from exc
    return SubmittedJob(
        rendered=rendered,
        spec=spec,
        submit_file=submit_file,
        payload=binary,
        result=result,
    )


def submit_cell_queue(
    config: Config,
    cell: PlannedCell,
    resolved: ResolvedSlice,
    *,
    backend: RucioBackend | None = None,
    cache: PrefixCache | None = None,
    site_map: Path | None = None,
    condor: JobBackend | None = None,
    payload: Payload | None = None,
    validate: bool = False,
    submit: bool = False,
) -> SubmittedJob:
    """One ``condor_submit`` for every job on this cell.

    The jobs share a site and a ``job.json``. Each proc copies
    ``files_$(Process).txt``. ``$(Process)`` becomes ``TckestrelJobId`` and
    ``TCKESTREL_INDEX``; the wrapper stamps ``seed`` and ``metrics.job_id``.
    """
    if cell.n_jobs < 2:
        raise SubmitError("queue submit is for a cell with N >= 2")
    _xrdhover_proxy()
    issued = link_id(cell.source, cell.dest)
    try:
        binary = payload or ensure_payload(config)
        rendered = render_cell(
            config,
            cell.source,
            cell.dest,
            job_id=issued,
            backend=backend,
            cache=cache if cache is not None else PrefixCache(cache_file(config)),
            site_map=site_map,
            validate=validate_workload if validate else None,
            xrdhover=binary.path if validate else None,
            cell=cell,
            resolved=resolved,
            seed=workload_seed(0),
        )
        wrapper = install_wrapper(rendered.job_json.parent)
        install_stamp(rendered.job_json.parent)
        spec = make_spec(
            config,
            rendered,
            wrapper,
            binary.path,
            queue_count=cell.n_jobs,
        )
        (spec.job_dir / LOG_DIR).mkdir(parents=True, exist_ok=True)
        if spec.event_log is not None:
            spec.event_log.parent.mkdir(parents=True, exist_ok=True)
        submit_file = rendered.job_json.parent / "job.sub"
        submit_file.write_text(submit_text(spec), encoding="utf-8")
        result = None
        if submit:
            client = condor if condor is not None else open_backend()
            result = client.submit(spec)
    except (SchedulerError, SubmitError, RenderError, PayloadError, ResolveError):
        raise
    except Exception as exc:
        raise SubmitError(str(exc)) from exc
    return SubmittedJob(
        rendered=rendered,
        spec=spec,
        submit_file=submit_file,
        payload=binary,
        result=result,
    )


def submit_plan(
    config: Config,
    *,
    backend: RucioBackend | None = None,
    cache: PrefixCache | None = None,
    site_map: Path | None = None,
    condor: JobBackend | None = None,
    payload: Payload | None = None,
    validate: bool = False,
    submit: bool = False,
) -> list[SubmittedJob]:
    """Submit ``X`` jobs per matrix cell. Each holds ``plan.target_rate_gbps``.

    The matrix is the cell selector. A cell with ``X = 1`` uses ``link_id``
    and ``default_out_dir``. Each job gets its own file list.
    ``X >= 2`` is one ``condor_submit`` with ``queue X``.
    """
    _xrdhover_proxy()
    store = cache if cache is not None else PrefixCache(cache_file(config))
    rows = build_plan(config)
    if not rows:
        raise SubmitError("plan has no cells to submit")
    missing = [f"{row.source},{row.dest}" for row in rows if row.missing]
    if missing:
        raise SubmitError(f"no links.csv row or sidecar for {', '.join(missing)}")

    binary = payload or ensure_payload(config)
    jobs: list[SubmittedJob] = []
    for row in rows:
        resolved = resolve_cell(
            config,
            row.source,
            row.dest,
            backend=backend,
            cache=store,
            site_map=site_map,
        )
        if row.n_jobs >= 2:
            jobs.append(
                submit_cell_queue(
                    config,
                    row,
                    resolved,
                    backend=backend,
                    cache=store,
                    site_map=site_map,
                    condor=condor,
                    payload=binary,
                    validate=validate,
                    submit=submit,
                )
            )
            continue
        jobs.append(
            submit_cell(
                config,
                row.source,
                row.dest,
                backend=backend,
                cache=store,
                site_map=site_map,
                condor=condor,
                payload=binary,
                validate=validate,
                submit=submit,
                cell=row,
                resolved=resolved,
                seed=workload_seed(0),
            )
        )
    return jobs
