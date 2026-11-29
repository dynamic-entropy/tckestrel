"""Load and validate controller YAML."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_XRDHOVER_VERSION = "latest"
DEFAULT_CMSSW = "CMSSW_20_1_0_pre2"
DEFAULT_KEEP_CLAIM_IDLE_S = 600
DEFAULT_SNAPSHOT_INTERVAL_S = 15
DEFAULT_CHIRP_SNAPSHOT_INTERVAL_S = 30
DEFAULT_SESSION_MAX_BYTES = 32_000_000
DEFAULT_READ_SIZE_BYTES = 8_000_000
MAX_READ_SIZE_BYTES = 16 * 1024 * 1024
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


@dataclass(frozen=True)
class PlanConfig:
    max_job_rate_gbps: float | None
    min_jobs_per_cell: int
    read_size_bytes: int = DEFAULT_READ_SIZE_BYTES
    max_bytes_per_file: int = DEFAULT_SESSION_MAX_BYTES
    job_duration_s: int = 7200
    target_rate_sum_gbps: float | None = None
    overshoot_percent: float = 0.0
    uncapped: bool = False

    @property
    def overshoot_factor(self) -> float:
        """Token-bucket multiplier: 10 → 1.1× requested rate."""
        return 1.0 + self.overshoot_percent / 100.0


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
    pushgateway_url: str = ""
    snapshot_interval_s: int = DEFAULT_SNAPSHOT_INTERVAL_S
    backend: str = "condor"
    condor_pool: str | None = None
    condor_schedd: str | None = None
    keep_claim_idle_s: int = DEFAULT_KEEP_CLAIM_IDLE_S
    chirp_prom_path: str = ""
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
    """Outer-loop caps. ``tckestrel loop`` enforces these on each tick."""

    max_idle_jobs_per_cell: int = 4
    max_idle_jobs_per_dest: int = 20
    max_jobs_per_dest: int = 50
    max_jobs_global: int = 200
    submits_per_minute: int = 10
    min_job_lifetime_s: int = 120
    recycle_lfn_after_s: int = 7200
    rate_deadband_frac: float = 0.05
    ramp_jobs_per_tick: int = 1


@dataclass(frozen=True)
class Config:
    campaign_id: str
    matrix: Path
    plan: PlanConfig
    submit: SubmitConfig
    filelists_dir: Path | None = None
    site_map: Path | None = None
    payload: PayloadConfig = field(default_factory=PayloadConfig)
    auth: AuthConfig = field(default_factory=AuthConfig)
    loop: LoopConfig = field(default_factory=LoopConfig)
    source_path: Path | None = None


def resolve_path(raw: str, config_dir: Path) -> Path:
    """Resolve a YAML path relative to the config file, then cwd.

    Expands ``$HOME``, ``${HOME}``, and ``~``.
    """
    path = Path(os.path.expanduser(os.path.expandvars(raw)))
    if path.is_absolute():
        return path
    config_rel = (config_dir / path).resolve()
    if config_rel.exists():
        return config_rel
    cwd_rel = (Path.cwd() / path).resolve()
    if cwd_rel.exists():
        return cwd_rel
    return config_rel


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


def _snapshot_interval_s(submit: dict, chirp_prom_path: str) -> int:
    """Pushgateway-only defaults to 15s. Chirp ClassAd + put defaults to 30s."""
    raw = _opt(submit, "snapshot_interval_s")
    if raw is None:
        raw = (
            DEFAULT_CHIRP_SNAPSHOT_INTERVAL_S
            if chirp_prom_path
            else DEFAULT_SNAPSHOT_INTERVAL_S
        )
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


MOVED_SUBMIT_KEYS = {
    "accounting_group": "auth.accounting_group",
    "proxy_min_ttl_s": "auth.proxy.min_ttl_s",
    "request_cpus": "submit.requirements.cpus",
    "request_memory_mb": "submit.requirements.memory_mb",
    "request_disk_mb": "submit.requirements.disk_mb",
    "arch": "submit.requirements.arch",
}

TOP_LEVEL_KEYS = frozenset(
    {
        "campaign_id",
        "matrix",
        "filelists_dir",
        "site_map",
        "plan",
        "payload",
        "submit",
        "auth",
        "loop",
    }
)
PLAN_KEYS = frozenset(
    {
        "max_job_rate_gbps",
        "min_jobs_per_cell",
        "read_size_bytes",
        "max_bytes_per_file",
        "job_duration_s",
        "target_rate_sum_gbps",
        "overshoot_percent",
        "uncapped",
    }
)
PAYLOAD_KEYS = frozenset(
    {"xrdhover_version", "cache_dir", "binary", "cmssw", "required_os", "xrd_loglevel"}
)
SUBMIT_KEYS = frozenset(
    {
        "pushgateway_url",
        "snapshot_interval_s",
        "backend",
        "condor_pool",
        "condor_schedd",
        "keep_claim_idle_s",
        "chirp_prom_path",
        "requirements",
    }
)
AUTH_KEYS = frozenset({"accounting_group", "proxy"})
PROXY_KEYS = frozenset({"min_ttl_s"})
LOOP_KEYS = frozenset(
    {
        "max_idle_jobs_per_cell",
        "max_idle_jobs_per_dest",
        "max_jobs_per_dest",
        "max_jobs_global",
        "submits_per_minute",
        "min_job_lifetime_s",
        "recycle_lfn_after_s",
        "rate_deadband_frac",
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


def _reject_moved_keys(section: dict, moved: dict[str, str], section_name: str) -> None:
    for old, new in moved.items():
        if old in section:
            raise ConfigError(f"{section_name}.{old} moved to {new}")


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
    """``submit.backend``. ``condor`` is implemented. ``diracx`` is reserved."""
    if value is None or value == "":
        return "condor"
    if not isinstance(value, str):
        raise ConfigError("submit.backend must be a string")
    name = value.strip().lower()
    if name == "condor":
        return "condor"
    if name == "diracx":
        raise ConfigError(
            "submit.backend diracx is not implemented; "
            "a DIRACX adapter must implement tckestrel.scheduler.JobBackend"
        )
    raise ConfigError(
        f"submit.backend {value!r} is not implemented; "
        "supported value is condor (diracx is reserved)"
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


def load_config(path: str | Path) -> Config:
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
    uncapped = _require_bool("plan.uncapped", _opt(plan, "uncapped", False))
    if uncapped and "max_job_rate_gbps" in plan:
        raise ConfigError(
            "plan.max_job_rate_gbps cannot be set when plan.uncapped is true; "
            "N is plan.min_jobs_per_cell"
        )
    if uncapped and "overshoot_percent" in plan:
        raise ConfigError(
            "plan.overshoot_percent cannot be set when plan.uncapped is true"
        )
    if uncapped and "max_bytes_per_file" in plan:
        specified = _require_int(
            "plan.max_bytes_per_file",
            plan["max_bytes_per_file"],
            minimum=0,
        )
        if specified > 0:
            raise ConfigError(
                "plan.max_bytes_per_file must be 0 when plan.uncapped is true; "
                "0 reads each file to EOF"
            )
        max_bytes_per_file = 0
    elif uncapped:
        max_bytes_per_file = 0
    else:
        max_bytes_per_file = _require_int(
            "plan.max_bytes_per_file",
            _opt(plan, "max_bytes_per_file", DEFAULT_SESSION_MAX_BYTES),
            minimum=0,
        )
    payload = _section(raw, "payload")
    submit = _section(raw, "submit", required=True)
    loop = _section(raw, "loop")
    if "requirements" in raw and raw["requirements"] not in (None, ""):
        raise ConfigError(
            "requirements must be submit.requirements, not a top-level section"
        )
    _reject_unknown_keys(raw, TOP_LEVEL_KEYS, "controller YAML")
    _reject_unknown_keys(plan, PLAN_KEYS, "plan")
    _reject_unknown_keys(payload, PAYLOAD_KEYS, "payload")
    _reject_moved_keys(submit, MOVED_SUBMIT_KEYS, "submit")
    _reject_unknown_keys(submit, SUBMIT_KEYS, "submit")
    _reject_unknown_keys(loop, LOOP_KEYS, "loop")
    config_dir = config_path.parent
    chirp_prom_path = str(_opt(submit, "chirp_prom_path", "") or "")

    return Config(
        campaign_id=str(campaign_id),
        matrix=resolve_path(str(matrix_raw), config_dir),
        filelists_dir=_optional_path(raw, "filelists_dir", config_dir),
        site_map=_optional_path(raw, "site_map", config_dir),
        plan=PlanConfig(
            max_job_rate_gbps=(
                None
                if uncapped
                else _require_positive_float(
                    "plan.max_job_rate_gbps",
                    _need(plan, "max_job_rate_gbps", "plan.max_job_rate_gbps"),
                )
            ),
            min_jobs_per_cell=_require_int(
                "plan.min_jobs_per_cell",
                _need(plan, "min_jobs_per_cell", "plan.min_jobs_per_cell"),
                minimum=1,
            ),
            read_size_bytes=_require_int(
                "plan.read_size_bytes",
                _opt(plan, "read_size_bytes", DEFAULT_READ_SIZE_BYTES),
                minimum=1,
                maximum=MAX_READ_SIZE_BYTES,
            ),
            max_bytes_per_file=max_bytes_per_file,
            job_duration_s=_require_int(
                "plan.job_duration_s",
                _opt(plan, "job_duration_s", 7200),
                minimum=1,
            ),
            target_rate_sum_gbps=_optional_positive_float(
                "plan.target_rate_sum_gbps", _opt(plan, "target_rate_sum_gbps")
            ),
            overshoot_percent=(
                0.0
                if uncapped
                else _require_non_negative_float(
                    "plan.overshoot_percent", _opt(plan, "overshoot_percent", 0.0)
                )
            ),
            uncapped=uncapped,
        ),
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
            pushgateway_url=str(_opt(submit, "pushgateway_url", "") or ""),
            snapshot_interval_s=_snapshot_interval_s(submit, chirp_prom_path),
            backend=_require_backend(_opt(submit, "backend", "condor")),
            condor_pool=_optional_host(_opt(submit, "condor_pool")),
            condor_schedd=_optional_host(_opt(submit, "condor_schedd")),
            keep_claim_idle_s=_require_int(
                "submit.keep_claim_idle_s",
                _opt(submit, "keep_claim_idle_s", DEFAULT_KEEP_CLAIM_IDLE_S),
                minimum=0,
            ),
            chirp_prom_path=chirp_prom_path,
            requirements=_load_requirements(raw, submit),
        ),
        auth=_load_auth(raw),
        loop=LoopConfig(
            max_idle_jobs_per_cell=_require_int(
                "loop.max_idle_jobs_per_cell",
                _opt(loop, "max_idle_jobs_per_cell", 4),
                minimum=0,
            ),
            max_idle_jobs_per_dest=_require_int(
                "loop.max_idle_jobs_per_dest",
                _opt(loop, "max_idle_jobs_per_dest", 20),
                minimum=0,
            ),
            max_jobs_per_dest=_require_int(
                "loop.max_jobs_per_dest",
                _opt(loop, "max_jobs_per_dest", 50),
                minimum=1,
            ),
            max_jobs_global=_require_int(
                "loop.max_jobs_global",
                _opt(loop, "max_jobs_global", 200),
                minimum=1,
            ),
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
            recycle_lfn_after_s=_require_int(
                "loop.recycle_lfn_after_s",
                _opt(loop, "recycle_lfn_after_s", 7200),
                minimum=1,
            ),
            rate_deadband_frac=_require_frac(
                "loop.rate_deadband_frac",
                _opt(loop, "rate_deadband_frac", 0.05),
            ),
            ramp_jobs_per_tick=_require_int(
                "loop.ramp_jobs_per_tick",
                _opt(loop, "ramp_jobs_per_tick", 1),
                minimum=1,
            ),
        ),
        source_path=config_path,
    )
