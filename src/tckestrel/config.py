"""Load and validate controller YAML."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from tckestrel.datasets import DatasetError, DatasetRule, parse_types
from tckestrel.rse_expression import ExpressionError, parse_expression

DEFAULT_XRDHOVER_VERSION = "latest"
DEFAULT_CMSSW = "CMSSW_20_1_0_pre2"
DEFAULT_KEEP_CLAIM_IDLE_S = 600
DEFAULT_SNAPSHOT_INTERVAL_S = 30
DEFAULT_READ_SIZE_BYTES = 8_000_000
DEFAULT_MAX_SESSION_BYTES = 512_000_000
MAX_READ_SIZE_BYTES = 16 * 1024 * 1024
SLICE_BYTES = 100_000_000_000
DEFAULT_TARGET_RATE_GBPS = 0.1
DEFAULT_CONDOR_ARCH = "X86_64"
ALLOWED_ARCH = {
    "X86_64": "X86_64",
    "x86_64": "X86_64",
    "amd64": "X86_64",
    "linux-amd64": "X86_64",
    "aarch64": "aarch64",
    "arm64": "aarch64",
    "AARCH64": "aarch64",
    "linux-aarch64": "aarch64",
}
ARTIFACT_ARCH = {
    "X86_64": "linux-amd64",
    "aarch64": "linux-aarch64",
}


class ConfigError(ValueError):
    """Invalid or incomplete controller YAML."""


# Extra seconds on the last index. Index 0 keeps the cell wall.
DURATION_JITTER_S = 1800


def job_duration_s(wall_s: int, index: int, n_jobs: int) -> int:
    """Seconds this index runs. The same index always gets the same length.

    One job keeps ``wall_s``. A cell of ``X`` jobs spreads ``0 .. X-1`` from
    ``wall_s`` through ``wall_s + 1800`` in even integer steps.
    """
    if wall_s < 1:
        raise ValueError("wall must be >= 1s")
    if n_jobs < 1:
        raise ValueError("job count must be >= 1")
    if index < 0 or index >= n_jobs:
        raise ValueError("job index is outside the cell")
    if n_jobs == 1:
        return wall_s
    return wall_s + (index * DURATION_JITTER_S) // (n_jobs - 1)


def wall_seconds(target_rate_gbps: float) -> int:
    """Seconds to move one 100 GB slice at ``target_rate_gbps``.

    ``0`` (no token bucket) uses the same 8000 s as 0.1 Gbps.
    """
    if target_rate_gbps <= 0:
        return 8000
    seconds = SLICE_BYTES * 8 / (target_rate_gbps * 1_000_000_000)
    return max(1, int(round(seconds)))


@dataclass(frozen=True)
class PlanConfig:
    target_rate_gbps: float = DEFAULT_TARGET_RATE_GBPS
    read_size_bytes: int = DEFAULT_READ_SIZE_BYTES
    max_session_bytes: int = DEFAULT_MAX_SESSION_BYTES

    @property
    def uncapped(self) -> bool:
        return self.target_rate_gbps == 0

    @property
    def wall_s(self) -> int:
        return wall_seconds(self.target_rate_gbps)


@dataclass(frozen=True)
class PayloadConfig:
    xrdhover_version: str = DEFAULT_XRDHOVER_VERSION
    cache_dir: Path | None = None
    binary: Path | None = None
    cmssw: str = DEFAULT_CMSSW
    required_os: str = "rhel9"
    xrd_loglevel: str | None = None


@dataclass(frozen=True)
class RequirementsConfig:
    """Condor matchmaking: Arch, OpSys, and slot size. Unknown YAML keys are rejected."""

    arch: str = DEFAULT_CONDOR_ARCH
    opsys: str = "LINUX"
    cpus: int = 1
    memory_mb: int = 1024
    disk_mb: int = 2048


@dataclass(frozen=True)
class SubmitConfig:
    snapshot_interval_s: int = DEFAULT_SNAPSHOT_INTERVAL_S
    backend: str = "condor"
    condor_pool: str | None = None
    condor_schedd: str | None = None
    keep_claim_idle_s: int = DEFAULT_KEEP_CLAIM_IDLE_S
    prom_path: str = ""
    requirements: RequirementsConfig = field(default_factory=RequirementsConfig)


@dataclass(frozen=True)
class ProxyConfig:
    """xrdhover storage-proxy TTL. The file is always ``X509_USER_PROXY`` at submit."""

    min_ttl_s: int


@dataclass(frozen=True)
class AuthConfig:
    """Job accounting and xrdhover proxy TTL. Condor client auth is process env only."""

    accounting_group: str | None = None
    proxy: ProxyConfig | None = None


@dataclass(frozen=True)
class LoopConfig:
    """Tick pacing. Job ceilings are the planned index count ``X``."""

    submits_per_minute: int = 10
    min_job_lifetime_s: int = 120
    ramp_jobs_per_tick: int = 1


@dataclass(frozen=True)
class PrepareConfig:
    """Dataset rules for the lists ``tckestrel run`` writes. No rules leaves every file eligible."""

    datasets: tuple[DatasetRule, ...] = ()


@dataclass(frozen=True)
class Config:
    campaign_id: str
    matrix: Path
    plan: PlanConfig
    submit: SubmitConfig
    home: Path
    site_map: Path | None = None
    payload: PayloadConfig = field(default_factory=PayloadConfig)
    auth: AuthConfig = field(default_factory=AuthConfig)
    loop: LoopConfig = field(default_factory=LoopConfig)
    prepare: PrepareConfig = field(default_factory=PrepareConfig)
    state: str = ""
    reason: str = ""
    source_path: Path | None = None


def resolve_path(raw: str, config_dir: Path) -> Path:
    """Resolve a YAML path against ``config_dir``.

    Expands ``$HOME``, ``${HOME}``, and ``~``. A relative path stays under
    ``config_dir`` when the file is missing.
    """
    path = Path(os.path.expanduser(os.path.expandvars(raw)))
    if path.is_absolute():
        return path.resolve()
    return (config_dir / path).resolve()


def _section(raw: dict, name: str, *, required: bool = False) -> dict:
    if name not in raw or raw[name] in (None, ""):
        if required:
            raise ConfigError(f"missing required section: {name}")
        return {}
    value = raw[name]
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a mapping")
    return value


def _need(section: dict, key: str, path: str) -> object:
    value = section.get(key)
    if value in (None, ""):
        raise ConfigError(f"missing required field: {path}")
    return value


def _opt(section: dict, key: str, default: object = None) -> object:
    value = section.get(key, default)
    if value in (None, ""):
        return default
    return value


def _optional_positive_float(name: str, value: object) -> float | None:
    if value in (None, ""):
        return None
    return _require_positive_float(name, value)


def _require_positive_float(name: str, value: object) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number") from exc
    if number <= 0:
        raise ConfigError(f"{name} must be > 0")
    return number


def _require_non_negative_float(name: str, value: object) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number") from exc
    if not math.isfinite(number):
        raise ConfigError(f"{name} must be a finite number")
    if number < 0:
        raise ConfigError(f"{name} must be >= 0")
    return number


def _require_frac(name: str, value: object) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number") from exc
    if number < 0 or number > 1:
        raise ConfigError(f"{name} must be between 0 and 1")
    return number


def _optional_host(value: object) -> str | None:
    return _optional_text(value)


def _optional_text(value: object) -> str | None:
    if value in (None, ""):
        return None
    text = str(value).strip()
    return text or None


def _require_os(value: object) -> str:
    text = str(value).strip()
    if not text:
        raise ConfigError("payload.required_os must be non-empty")
    return text


def _require_arch(value: object) -> str:
    text = str(value).strip()
    canonical = ALLOWED_ARCH.get(text)
    if canonical is None:
        raise ConfigError(
            "submit.requirements.arch must be X86_64 or aarch64 "
            "(linux-amd64 / linux-aarch64 also accepted)"
        )
    return canonical


def _require_opsys(value: object) -> str:
    text = str(value).strip()
    aliases = {"LINUX": "LINUX", "Linux": "LINUX", "linux": "LINUX"}
    canonical = aliases.get(text)
    if canonical is None:
        raise ConfigError("submit.requirements.opsys must be LINUX")
    return canonical


def _require_cmssw(value: object) -> str:
    text = str(value).strip()
    if not text.startswith("CMSSW_"):
        raise ConfigError("payload.cmssw must be a CMSSW_ release name")
    return text


def _require_bool(name: str, value: object) -> bool:
    if isinstance(value, bool):
        return value
    raise ConfigError(f"{name} must be a boolean")


def _require_int(
    name: str, value: object, *, minimum: int, maximum: int | None = None
) -> int:
    if isinstance(value, bool):
        raise ConfigError(f"{name} must be an integer")
    if isinstance(value, int):
        number = value
    elif isinstance(value, float) and value.is_integer():
        number = int(value)
    else:
        try:
            as_float = float(value)  # type: ignore[arg-type]
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"{name} must be an integer") from exc
        if as_float != int(as_float):
            raise ConfigError(f"{name} must be an integer")
        number = int(as_float)
    if number < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    if maximum is not None and number > maximum:
        raise ConfigError(f"{name} must be <= {maximum}")
    return number


def _snapshot_interval_s(submit: dict) -> int:
    """Chirp ClassAd + put defaults to 30s. An explicit value wins."""
    raw = _opt(submit, "snapshot_interval_s")
    if raw is None:
        raw = DEFAULT_SNAPSHOT_INTERVAL_S
    return _require_int("submit.snapshot_interval_s", raw, minimum=1)


def _optional_path(section: dict, key: str, config_dir: Path) -> Path | None:
    value = _opt(section, key)
    if value in (None, ""):
        return None
    return resolve_path(str(value), config_dir)


def _reject_unknown_keys(section: dict, allowed: frozenset[str], path: str) -> None:
    unknown = sorted(key for key in section if key not in allowed)
    if unknown:
        raise ConfigError(f"{path} unknown keys: {', '.join(unknown)}")


def _first_present(
    section: dict, names: tuple[str, ...], path: str, default: object
) -> object:
    present = [
        name for name in names if name in section and section[name] not in (None, "")
    ]
    if len(present) > 1:
        raise ConfigError(f"{path} set more than once ({', '.join(present)})")
    if not present:
        return default
    return section[present[0]]


# These keys are not inputs. The error names the value that replaces each one.
DEDUCED_KEYS = {
    ("plan", "min_jobs_per_cell"): "X from the matrix rate and plan.target_rate_gbps",
    ("plan", "max_job_rate_gbps"): "plan.target_rate_gbps",
    ("plan", "overshoot_percent"): "plan.target_rate_gbps",
    ("plan", "uncapped"): "plan.target_rate_gbps 0",
    ("plan", "target_rate_sum_gbps"): "the matrix cell rate",
    ("plan", "job_duration_s"): "the 100 GB slice and plan.target_rate_gbps",
    ("plan", "max_bytes_per_file"): "plan.max_session_bytes",
    ("plan", "max_bytes_per_session"): "plan.max_session_bytes",
    ("loop", "recycle_lfn_after_s"): "index refill",
    ("loop", "rate_deadband_frac"): "X",
    ("loop", "max_idle_jobs_per_cell"): "X - idle",
    ("loop", "max_idle_jobs_per_dest"): "the sum of X at that dest",
    ("loop", "max_jobs_per_dest"): "the sum of X at that dest",
    ("loop", "max_jobs_global"): "the sum of X in the campaign",
    ("loop", "desired_dir"): "TCKESTREL_HOME/controlroom",
}

MOVED_SUBMIT_KEYS = {
    "accounting_group": "auth.accounting_group",
    "proxy_min_ttl_s": "auth.proxy.min_ttl_s",
    "request_cpus": "submit.requirements.cpus",
    "request_memory_mb": "submit.requirements.memory_mb",
    "request_disk_mb": "submit.requirements.disk_mb",
    "arch": "submit.requirements.arch",
}

_CAMPAIGN_STATES = frozenset({"running", "paused", "stopped"})
TOP_LEVEL_KEYS = frozenset(
    {
        "campaign_id",
        "matrix",
        "site_map",
        "state",
        "reason",
        "plan",
        "payload",
        "submit",
        "auth",
        "loop",
        "prepare",
    }
)
PREPARE_KEYS = frozenset({"datasets"})
DATASET_KEYS = frozenset({"src_expression", "dest_expression", "types"})
PLAN_KEYS = frozenset(
    {
        "target_rate_gbps",
        "read_size_bytes",
        "max_session_bytes",
    }
)
PAYLOAD_KEYS = frozenset(
    {"xrdhover_version", "cache_dir", "binary", "cmssw", "required_os", "xrd_loglevel"}
)
SUBMIT_KEYS = frozenset(
    {
        "snapshot_interval_s",
        "backend",
        "condor_pool",
        "condor_schedd",
        "keep_claim_idle_s",
        "prom_path",
        "requirements",
    }
)
AUTH_KEYS = frozenset({"accounting_group", "proxy"})
PROXY_KEYS = frozenset({"min_ttl_s"})
LOOP_KEYS = frozenset(
    {
        "submits_per_minute",
        "min_job_lifetime_s",
        "ramp_jobs_per_tick",
    }
)
REQUIREMENTS_KEYS = frozenset(
    {
        "arch",
        "opsys",
        "cpus",
        "request_cpus",
        "memory_mb",
        "memory",
        "request_memory_mb",
        "disk_mb",
        "disk",
        "request_disk_mb",
    }
)


def _load_requirements(raw: dict, submit: dict) -> RequirementsConfig:
    if "requirements" in raw and raw["requirements"] not in (None, ""):
        raise ConfigError(
            "requirements must be submit.requirements, not a top-level section"
        )
    req = submit.get("requirements")
    if req in (None, ""):
        req = {}
    if not isinstance(req, dict):
        raise ConfigError("submit.requirements must be a mapping")
    unknown = sorted(key for key in req if key not in REQUIREMENTS_KEYS)
    if unknown:
        raise ConfigError(
            "submit.requirements unknown keys: "
            + ", ".join(unknown)
            + " (supported: arch, opsys, cpus, memory_mb, disk_mb)"
        )
    return RequirementsConfig(
        arch=_require_arch(_opt(req, "arch", DEFAULT_CONDOR_ARCH)),
        opsys=_require_opsys(_opt(req, "opsys", "LINUX")),
        cpus=_require_int(
            "submit.requirements.cpus",
            _first_present(
                req, ("cpus", "request_cpus"), "submit.requirements.cpus", 1
            ),
            minimum=1,
        ),
        memory_mb=_require_int(
            "submit.requirements.memory_mb",
            _first_present(
                req,
                ("memory_mb", "memory", "request_memory_mb"),
                "submit.requirements.memory_mb",
                1024,
            ),
            minimum=1,
        ),
        disk_mb=_require_int(
            "submit.requirements.disk_mb",
            _first_present(
                req,
                ("disk_mb", "disk", "request_disk_mb"),
                "submit.requirements.disk_mb",
                2048,
            ),
            minimum=1,
        ),
    )


def _reject_deduced(sections: dict[str, dict]) -> None:
    for (section, key), replacement in DEDUCED_KEYS.items():
        if key in sections.get(section, {}):
            raise ConfigError(f"{section}.{key} is deduced; {replacement} replaces it")


def _reject_moved_keys(section: dict, moved: dict[str, str], section_name: str) -> None:
    for old, new in moved.items():
        if old in section:
            raise ConfigError(f"{section_name}.{old} moved to {new}")


def _load_prepare(raw: dict) -> PrepareConfig:
    section = _section(raw, "prepare")
    _reject_unknown_keys(section, PREPARE_KEYS, "prepare")
    rows = section.get("datasets", [])
    if rows in (None, ""):
        rows = []
    if not isinstance(rows, list):
        raise ConfigError("prepare.datasets must be a list")
    rules: list[DatasetRule] = []
    for index, row in enumerate(rows):
        path = f"prepare.datasets[{index}]"
        if not isinstance(row, dict):
            raise ConfigError(f"{path} must be a mapping")
        _reject_unknown_keys(row, DATASET_KEYS, path)
        src = _optional_text(row.get("src_expression"))
        dest = _optional_text(row.get("dest_expression"))
        if not src:
            raise ConfigError(f"{path} missing src_expression")
        if not dest:
            raise ConfigError(f"{path} missing dest_expression")
        if "types" not in row or row["types"] in (None, ""):
            raise ConfigError(f"{path} missing types")
        try:
            parse_expression(src)
        except ExpressionError as exc:
            raise ConfigError(f"{path} src_expression: {exc}") from exc
        try:
            parse_expression(dest)
        except ExpressionError as exc:
            raise ConfigError(f"{path} dest_expression: {exc}") from exc
        try:
            types = parse_types(row["types"])
        except DatasetError as exc:
            raise ConfigError(f"{path} types: {exc}") from exc
        rules.append(DatasetRule(src, dest, types))
    return PrepareConfig(datasets=tuple(rules))


def _load_auth(raw: dict) -> AuthConfig:
    auth = _section(raw, "auth")
    if "proxy_min_ttl_s" in auth:
        raise ConfigError("auth.proxy_min_ttl_s is invalid; use auth.proxy.min_ttl_s")
    _reject_unknown_keys(auth, AUTH_KEYS, "auth")
    proxy_raw = auth.get("proxy") if auth else None
    proxy: ProxyConfig | None = None
    if proxy_raw not in (None, ""):
        if not isinstance(proxy_raw, dict):
            raise ConfigError("auth.proxy must be a mapping")
        _reject_unknown_keys(proxy_raw, PROXY_KEYS, "auth.proxy")
        min_ttl = _need(proxy_raw, "min_ttl_s", "auth.proxy.min_ttl_s")
        proxy = ProxyConfig(
            min_ttl_s=_require_int("auth.proxy.min_ttl_s", min_ttl, minimum=1)
        )
    return AuthConfig(
        accounting_group=_optional_text(_opt(auth, "accounting_group")),
        proxy=proxy,
    )


def _xrdhover_version(raw: object) -> str:
    text = str(raw).strip()
    if text.lower() == "latest":
        return "latest"
    text = text.lstrip("v")
    if not text:
        raise ConfigError("payload.xrdhover_version must be non-empty")
    return text


def _require_backend(value: object) -> str:
    """``submit.backend``. The only supported value is ``condor``."""
    if value is None or value == "":
        return "condor"
    if not isinstance(value, str):
        raise ConfigError("submit.backend must be a string")
    name = value.strip().lower()
    if name == "condor":
        return "condor"
    raise ConfigError(
        f"submit.backend {value!r} is not supported; supported value is condor"
    )


def _optional_xrd_loglevel(raw: object) -> str | None:
    text = _optional_text(raw)
    if text is None:
        return None
    allowed = {"Dump", "Debug", "Info", "Warning", "Error"}
    if text not in allowed:
        raise ConfigError(
            "payload.xrd_loglevel must be Dump, Debug, Info, Warning, or Error"
        )
    return text


def open_seed(config_path: str | None = None) -> Config:
    """Load the seed controller. Relative paths resolve against the home."""
    from tckestrel.home import controller_path, remember_home

    campaign_home = remember_home()
    return load_config(
        controller_path(campaign_home, config_path),
        home=campaign_home,
        path_base=campaign_home,
    )


def load_config(
    path: str | Path,
    *,
    path_base: Path | None = None,
    home: Path | None = None,
    matrix_base: Path | None = None,
) -> Config:
    config_path = Path(path).resolve()
    if not config_path.is_file():
        raise ConfigError(f"config not found: {config_path}")
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ConfigError("controller YAML must be a mapping")

    campaign_id = raw.get("campaign_id")
    matrix_raw = raw.get("matrix")
    if campaign_id in (None, ""):
        raise ConfigError("missing required field: campaign_id")
    if matrix_raw in (None, ""):
        raise ConfigError("missing required field: matrix")

    plan = _section(raw, "plan", required=True)
    payload = _section(raw, "payload")
    submit = _section(raw, "submit", required=True)
    loop = _section(raw, "loop")
    if "requirements" in raw and raw["requirements"] not in (None, ""):
        raise ConfigError(
            "requirements must be submit.requirements, not a top-level section"
        )
    if "filelists_dir" in raw:
        raise ConfigError("filelists_dir is deduced; TCKESTREL_HOME replaces it")
    _reject_deduced({"plan": plan, "loop": loop})
    _reject_unknown_keys(raw, TOP_LEVEL_KEYS, "controller YAML")
    _reject_unknown_keys(plan, PLAN_KEYS, "plan")
    _reject_unknown_keys(payload, PAYLOAD_KEYS, "payload")
    _reject_moved_keys(submit, MOVED_SUBMIT_KEYS, "submit")
    _reject_unknown_keys(submit, SUBMIT_KEYS, "submit")
    _reject_unknown_keys(loop, LOOP_KEYS, "loop")
    campaign_home = (
        config_path.parent if home is None else Path(home).resolve()
    )
    config_dir = campaign_home if path_base is None else Path(path_base).resolve()
    state, reason = _campaign_control(raw)
    prom_path = str(_opt(submit, "prom_path", "") or "")
    if not prom_path:
        raise ConfigError("submit.prom_path is required")
    read_size_bytes = _require_int(
        "plan.read_size_bytes",
        _opt(plan, "read_size_bytes", DEFAULT_READ_SIZE_BYTES),
        minimum=1,
        maximum=MAX_READ_SIZE_BYTES,
    )
    if "max_session_bytes" in plan:
        max_session_bytes = _require_int(
            "plan.max_session_bytes",
            plan["max_session_bytes"],
            minimum=1,
        )
    else:
        max_session_bytes = DEFAULT_MAX_SESSION_BYTES
    plan_config = PlanConfig(
        target_rate_gbps=_require_non_negative_float(
            "plan.target_rate_gbps",
            _opt(plan, "target_rate_gbps", DEFAULT_TARGET_RATE_GBPS),
        ),
        read_size_bytes=read_size_bytes,
        max_session_bytes=max_session_bytes,
    )
    auth = _load_auth(raw)
    proxy_floor_s = plan_config.wall_s + DURATION_JITTER_S + 300
    if auth.proxy is not None and auth.proxy.min_ttl_s < proxy_floor_s:
        raise ConfigError(
            "auth.proxy.min_ttl_s must be >= wall + jitter + 300 "
            f"({proxy_floor_s}s)"
        )

    if matrix_base is None:
        matrix_dir = config_dir
        expected_matrix = (campaign_home / "matrix.csv").resolve()
        matrix_error = "matrix must be matrix.csv in TCKESTREL_HOME"
    else:
        matrix_dir = Path(matrix_base).resolve()
        expected_matrix = (matrix_dir / "matrix.csv").resolve()
        matrix_error = "matrix must name matrix.csv in the snapshot"
    matrix_path = resolve_path(str(matrix_raw), matrix_dir)
    if matrix_path != expected_matrix:
        raise ConfigError(matrix_error)
    if not expected_matrix.is_file():
        raise ConfigError(f"matrix.csv not found: {expected_matrix}")
    return Config(
        campaign_id=str(campaign_id),
        matrix=matrix_path,
        home=campaign_home,
        site_map=_optional_path(raw, "site_map", config_dir),
        plan=plan_config,
        payload=PayloadConfig(
            xrdhover_version=_xrdhover_version(
                _opt(payload, "xrdhover_version", DEFAULT_XRDHOVER_VERSION)
            ),
            cache_dir=_optional_path(payload, "cache_dir", config_dir),
            binary=_optional_path(payload, "binary", config_dir),
            cmssw=_require_cmssw(_opt(payload, "cmssw", DEFAULT_CMSSW)),
            required_os=_require_os(_opt(payload, "required_os", "rhel9")),
            xrd_loglevel=_optional_xrd_loglevel(_opt(payload, "xrd_loglevel")),
        ),
        submit=SubmitConfig(
            snapshot_interval_s=_snapshot_interval_s(submit),
            backend=_require_backend(_opt(submit, "backend", "condor")),
            condor_pool=_optional_host(_opt(submit, "condor_pool")),
            condor_schedd=_optional_host(_opt(submit, "condor_schedd")),
            keep_claim_idle_s=_require_int(
                "submit.keep_claim_idle_s",
                _opt(submit, "keep_claim_idle_s", DEFAULT_KEEP_CLAIM_IDLE_S),
                minimum=0,
            ),
            prom_path=prom_path,
            requirements=_load_requirements(raw, submit),
        ),
        auth=auth,
        prepare=_load_prepare(raw),
        loop=LoopConfig(
            submits_per_minute=_require_int(
                "loop.submits_per_minute",
                _opt(loop, "submits_per_minute", 10),
                minimum=1,
            ),
            min_job_lifetime_s=_require_int(
                "loop.min_job_lifetime_s",
                _opt(loop, "min_job_lifetime_s", 120),
                minimum=0,
            ),
            ramp_jobs_per_tick=_require_int(
                "loop.ramp_jobs_per_tick",
                _opt(loop, "ramp_jobs_per_tick", 1),
                minimum=1,
            ),
        ),
        state=state,
        reason=reason,
        source_path=config_path,
    )


def _campaign_control(raw: dict) -> tuple[str, str]:
    """``state`` and ``reason`` are optional on the process file and required on a snapshot."""
    state = raw.get("state", "")
    reason = raw.get("reason", "")
    if state in (None, "") and reason in (None, ""):
        return "", ""
    if not isinstance(state, str) or state not in _CAMPAIGN_STATES:
        raise ConfigError("state must be running, paused, or stopped")
    if not isinstance(reason, str) or not str(reason).strip():
        raise ConfigError("reason is empty")
    return state, str(reason).strip()
