"""Render cells and submit Condor jobs (or write dry-run .sub files)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path

from tckestrel.cache import PrefixCache
from tckestrel.jdl import (
    LOG_DIR,
    SUBMIT_CHUNK,
    WRAPPER_NAME,
    batch_paths,
    proxy_path,
    wall_time_mins,
    write_batch,
)
from tckestrel.scheduler import (
    JobBackend,
    JobSpec,
    SchedulerError,
    SubmitResult,
    open_backend,
    scoped_job_id,
)
from tckestrel.config import Config, job_duration_s
from tckestrel.home import run_dir
from tckestrel.payload import Payload, PayloadError, ensure_payload, payload_for_schedd
from tckestrel.plan import PlannedCell, build_plan
from tckestrel.proxy import ProxyError, require_proxy_time
from tckestrel.render import (
    RenderError,
    RenderedJob,
    find_planned_cell,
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
    submit_file: Path | None
    payload: Payload
    result: SubmitResult | None


def iter_chunks(items: list, size: int = SUBMIT_CHUNK) -> Iterator[list]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def format_submit(result: SubmittedJob) -> str:
    submitted = "false" if result.result is None else result.result.cluster_proc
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


def _xrdhover_proxy(config: Config) -> Path:
    path = proxy_path()
    if path is None:
        raise SubmitError(
            "xrdhover needs X509_USER_PROXY pointing at a file (storage reads). "
            "Set it with X509_USER_PROXY=$(voms-proxy-info --path). "
            "Condor IDTOKENS do not provide this"
        )
    wanted = config.auth.proxy
    try:
        require_proxy_time(
            path, wanted.min_ttl_s if wanted else config.plan.proxy_floor_s
        )
    except ProxyError as exc:
        raise SubmitError(str(exc)) from exc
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
    rate_gbps: float,
    proc_index: int = 0,
    n_jobs: int = 1,
    duration_s: int | None = None,
) -> JobSpec:
    return JobSpec(
        executable=executable.resolve(),
        job_dir=rendered.job_json.parent.resolve(),
        dest=rendered.dest,
        campaign_id=config.campaign_id,
        source=rendered.source,
        run_id=rendered.run_id,
        job_id=rendered.job_id,
        proxy=_xrdhover_proxy(config),
        required_os=config.payload.required_os,
        request_cpus=config.submit.requirements.cpus,
        request_memory_mb=config.submit.requirements.memory_mb,
        request_disk_mb=config.submit.requirements.disk_mb,
        event_log=run_dir(config.home) / "condor.log",
        payload=payload.resolve(),
        cmssw=config.payload.cmssw,
        keep_claim_idle_s=config.submit.keep_claim_idle_s,
        accounting_group=config.auth.accounting_group,
        accounting_group_user=config.auth.accounting_group_user,
        arch=config.submit.requirements.arch,
        opsys=config.submit.requirements.opsys,
        xrd_loglevel=config.payload.xrd_loglevel,
        max_wall_time_mins=wall_time_mins(
            duration_s
            if duration_s is not None
            else job_duration_s(config.plan.wall_s, proc_index, n_jobs)
        ),
        proc_index=proc_index,
        rate_gbps=rate_gbps,
    )


def render_slot(
    config: Config,
    source: str,
    dest: str,
    *,
    job_id: str | None = None,
    out_dir: Path | None = None,
    backend: RucioBackend | None = None,
    cache: PrefixCache | None = None,
    site_map: Path | None = None,
    payload: Payload | None = None,
    validate: bool = False,
    cell: PlannedCell | None = None,
    resolved: ResolvedSlice | None = None,
    seed: int = 1,
    index: int = 0,
) -> SubmittedJob:
    """Write one slot's directory. The submit file is written with its chunk."""
    _xrdhover_proxy(config)
    planned = cell if cell is not None else find_planned_cell(config, source, dest)
    try:
        binary = payload_for_schedd(config, payload or ensure_payload(config))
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
            cell=planned,
            resolved=resolved,
            seed=seed,
            only_index=index,
        )
        wrapper = install_wrapper(rendered.job_json.parent)
        install_stamp(rendered.job_json.parent)
        spec = make_spec(
            config,
            rendered,
            wrapper,
            binary.path,
            proc_index=index,
            n_jobs=planned.n_jobs,
            duration_s=planned.duration_s(index),
            rate_gbps=planned.rate_at(index),
        )
        (spec.job_dir / LOG_DIR).mkdir(parents=True, exist_ok=True)
        if spec.event_log is not None:
            spec.event_log.parent.mkdir(parents=True, exist_ok=True)
    except (SchedulerError, SubmitError, RenderError, PayloadError, ResolveError):
        raise
    except Exception as exc:
        raise SubmitError(str(exc)) from exc
    return SubmittedJob(
        rendered=rendered,
        spec=spec,
        submit_file=None,
        payload=binary,
        result=None,
    )


def _land(
    jobs: list[SubmittedJob],
    condor: JobBackend | None,
    *,
    submit: bool,
) -> list[SubmittedJob]:
    """Write one batch file per chunk. A real submit leaves that write to the backend."""
    if not jobs:
        return []
    client = (condor if condor is not None else open_backend()) if submit else None
    landed: list[SubmittedJob] = []
    for chunk in iter_chunks(jobs):
        specs = [job.spec for job in chunk]
        if client is None:
            path = write_batch(specs)
            landed.extend(replace(job, submit_file=path) for job in chunk)
            continue
        results = client.submit_many(specs)
        path = batch_paths(specs[0])[0]
        if len(results) != len(chunk):
            raise SubmitError(
                f"condor_submit returned {len(results)} jobs for {len(chunk)} slots"
            )
        landed.extend(
            replace(job, submit_file=path, result=result)
            for job, result in zip(chunk, results, strict=True)
        )
    return landed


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
    """Prepare one slot and land it as a chunk of one."""
    job = render_slot(
        config,
        source,
        dest,
        job_id=job_id,
        out_dir=out_dir,
        backend=backend,
        cache=cache,
        site_map=site_map,
        payload=payload,
        validate=validate,
        cell=cell,
        resolved=resolved,
        seed=seed,
        index=index,
    )
    return _land([job], condor, submit=submit)[0]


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

    The matrix is the cell selector. Slots go out in chunks of
    ``SUBMIT_CHUNK``, one ``condor_submit`` per chunk. The job id is
    ``{link_id}__{campaign_id}__{index}``.
    """
    _xrdhover_proxy(config)
    store = cache if cache is not None else PrefixCache(cache_file(config))
    rows = build_plan(config)
    if not rows:
        raise SubmitError("plan has no cells to submit")
    missing = [f"{row.source},{row.dest}" for row in rows if row.missing]
    if missing:
        raise SubmitError(f"no links.csv row or job list for {', '.join(missing)}")

    binary = payload_for_schedd(config, payload or ensure_payload(config))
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
        issued = link_id(row.source, row.dest)
        for index in range(row.n_jobs):
            job_id = scoped_job_id(issued, config.campaign_id, index)
            jobs.append(
                render_slot(
                    config,
                    row.source,
                    row.dest,
                    job_id=job_id,
                    backend=backend,
                    cache=store,
                    site_map=site_map,
                    payload=binary,
                    validate=validate,
                    cell=row,
                    resolved=resolved,
                    seed=workload_seed(index),
                    index=index,
                )
            )
    return _land(jobs, condor, submit=submit)
