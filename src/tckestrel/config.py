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


@dataclass(frozen=True)
class RateSets:
    """Job-rate bands. A cell smaller than a bound uses that bound's rates.

    Bounds are exclusive upper limits in Gbps, ascending. A cell that is not
    smaller than any bound uses ``rest``.
    """

    bounds: tuple[tuple[float, tuple[float, ...]], ...]
    rest: tuple[float, ...]

    def for_rate(self, cell_gbps: float) -> tuple[float, ...]:
        for bound, rates in self.bounds:
            if cell_gbps < bound:
                return rates
        return self.rest

    @property
    def slowest_gbps(self) -> float:
        rates = [rate for _, band in self.bounds for rate in band]
        rates.extend(self.rest)
        return min(rates)


@dataclass(frozen=True)
class PlanConfig:
    duration_s: int
    target_rate_gbps: float = DEFAULT_TARGET_RATE_GBPS
    read_size_bytes: int = DEFAULT_READ_SIZE_BYTES
    max_session_bytes: int = DEFAULT_MAX_SESSION_BYTES
    rate_sets: RateSets | None = None

    @property
    def uncapped(self) -> bool:
        return self.target_rate_gbps == 0 and self.rate_sets is None

    @property
    def wall_s(self) -> int:
        """Base job run length. This is ``plan.duration_s``."""
        return self.duration_s


@dataclass(frozen=True)
class PayloadConfig:
    xrdhover_version: str = DEFAULT_XRDHOVER_VERSION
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
    spool: bool = False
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
    accounting_group_user: str | None = None
    proxy: ProxyConfig | None = None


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
    prepare: PrepareConfig = field(default_factory=PrepareConfig)
    state: str = ""
    reason: str = ""
    source_path: Path | None = None
    scitag: int | None = None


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
    if not math.isfinite(number) or number <= 0:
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


def _require_spool(submit: dict) -> bool:
    """Copy the job directory to the schedd. Off when the process is on vocms059."""
    value = _opt(submit, "spool", False)
    if not isinstance(value, bool):
        raise ConfigError("submit.spool must be true or false")
    if value and _optional_host(_opt(submit, "condor_schedd")) is None:
        raise ConfigError("submit.spool requires submit.condor_schedd")
    return value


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
        "prepare",
        "scitag",
    }
)
SCITAG_MIN = 65
SCITAG_MAX = 65535
PLAN_KEYS = frozenset(
    {
        "target_rate_gbps",
        "read_size_bytes",
        "max_session_bytes",
        "rate_sets",
        "duration_s",
    }
)
PAYLOAD_KEYS = frozenset(
    {"xrdhover_version", "cmssw", "required_os", "xrd_loglevel"}
)
SUBMIT_KEYS = frozenset(
    {
        "snapshot_interval_s",
        "backend",
        "condor_pool",
        "condor_schedd",
        "spool",
        "keep_claim_idle_s",
        "prom_path",
        "requirements",
    }
)
AUTH_KEYS = frozenset({"accounting_group", "accounting_group_user", "proxy"})
PROXY_KEYS = frozenset({"min_ttl_s"})
PREPARE_KEYS = frozenset({"datasets"})
DATASET_KEYS = frozenset({"src_expression", "dest_expression", "types"})
REQUIREMENTS_KEYS = frozenset(
    {"arch", "opsys", "cpus", "memory_mb", "disk_mb"}
)


def _load_requirements(submit: dict) -> RequirementsConfig:
    req = submit.get("requirements")
    if req in (None, ""):
        req = {}
    if not isinstance(req, dict):
        raise ConfigError("submit.requirements must be a mapping")
    _reject_unknown_keys(req, REQUIREMENTS_KEYS, "submit.requirements")
    return RequirementsConfig(
        arch=_require_arch(_opt(req, "arch", DEFAULT_CONDOR_ARCH)),
        opsys=_require_opsys(_opt(req, "opsys", "LINUX")),
        cpus=_require_int(
            "submit.requirements.cpus",
            _opt(req, "cpus", 1),
            minimum=1,
        ),
        memory_mb=_require_int(
            "submit.requirements.memory_mb",
            _opt(req, "memory_mb", 1024),
            minimum=1,
        ),
        disk_mb=_require_int(
            "submit.requirements.disk_mb",
            _opt(req, "disk_mb", 2048),
            minimum=1,
        ),
    )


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
    group = _optional_text(_opt(auth, "accounting_group"))
    user = _optional_text(_opt(auth, "accounting_group_user"))
    if user and not group:
        raise ConfigError(
            "auth.accounting_group_user requires auth.accounting_group"
        )
    if group and "." not in group and not user:
        raise ConfigError(
            "auth.accounting_group_user is required when "
            "auth.accounting_group has no dot"
        )
    if group and "." in group and user:
        raise ConfigError(
            "auth.accounting_group_user is only for a group name with no dot"
        )
    return AuthConfig(
        accounting_group=group,
        accounting_group_user=user,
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


def _optional_scitag(raw: dict) -> int | None:
    """Flow id sent as ``scitag.flow``. Absent means the open carries none."""
    if "scitag" not in raw:
        return None
    value = raw["scitag"]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError("scitag must be an integer in [65, 65535]")
    if value < SCITAG_MIN or value > SCITAG_MAX:
        raise ConfigError("scitag must be an integer in [65, 65535]")
    return value


def _rate_list(name: str, value: object) -> tuple[float, ...]:
    """One job-rate band: a number, a list of numbers, or ``0.4,0.1``."""
    if isinstance(value, bool):
        raise ConfigError(f"{name} must be a list of rates in Gbps")
    if isinstance(value, (int, float)):
        items: list[object] = [value]
    elif isinstance(value, str):
        items = [part.strip() for part in value.split(",") if part.strip()]
    elif isinstance(value, list):
        items = list(value)
    else:
        raise ConfigError(f"{name} must be a list of rates in Gbps")
    if not items:
        raise ConfigError(f"{name} must list at least one rate")
    rates: list[float] = []
    for index, item in enumerate(items):
        if isinstance(item, bool):
            raise ConfigError(f"{name}[{index}] must be a rate in Gbps")
        rates.append(_require_positive_float(f"{name}[{index}]", item))
    return tuple(rates)


def _load_rate_sets(plan: dict) -> RateSets | None:
    """``plan.rate_sets``. Absent keeps one ``target_rate_gbps`` for every job."""
    if "rate_sets" not in plan or plan["rate_sets"] in (None, ""):
        return None
    raw = plan["rate_sets"]
    if not isinstance(raw, dict) or not raw:
        raise ConfigError("plan.rate_sets must be a mapping")
    bounds: list[tuple[float, tuple[float, ...]]] = []
    rest: tuple[float, ...] | None = None
    seen: set[float] = set()
    for key, value in raw.items():
        if key == "rest":
            rest = _rate_list("plan.rate_sets.rest", value)
            continue
        if isinstance(key, bool) or not isinstance(key, (int, float, str)):
            raise ConfigError(
                f"plan.rate_sets key {key!r} must be a rate in Gbps or rest"
            )
        try:
            bound = float(key)
        except (TypeError, ValueError) as exc:
            raise ConfigError(
                f"plan.rate_sets key {key!r} must be a rate in Gbps or rest"
            ) from exc
        if not math.isfinite(bound) or bound <= 0:
            raise ConfigError(f"plan.rate_sets.{key} must be > 0")
        if bound in seen:
            raise ConfigError(f"plan.rate_sets bound {bound} is repeated")
        seen.add(bound)
        bounds.append((bound, _rate_list(f"plan.rate_sets.{key}", value)))
    if rest is None:
        raise ConfigError("plan.rate_sets missing rest")
    bounds.sort(key=lambda item: item[0])
    return RateSets(bounds=tuple(bounds), rest=rest)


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
    _reject_unknown_keys(raw, TOP_LEVEL_KEYS, "controller YAML")
    _reject_unknown_keys(plan, PLAN_KEYS, "plan")
    _reject_unknown_keys(payload, PAYLOAD_KEYS, "payload")
    _reject_unknown_keys(submit, SUBMIT_KEYS, "submit")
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
    if "duration_s" not in plan:
        raise ConfigError("missing required field: plan.duration_s")
    plan_config = PlanConfig(
        duration_s=_require_int("plan.duration_s", plan["duration_s"], minimum=1),
        target_rate_gbps=_require_non_negative_float(
            "plan.target_rate_gbps",
            _opt(plan, "target_rate_gbps", DEFAULT_TARGET_RATE_GBPS),
        ),
        read_size_bytes=read_size_bytes,
        max_session_bytes=max_session_bytes,
        rate_sets=_load_rate_sets(plan),
    )
    if plan_config.target_rate_gbps == 0 and plan_config.rate_sets is not None:
        raise ConfigError(
            "plan.rate_sets cannot be set when plan.target_rate_gbps is 0"
        )
    auth = _load_auth(raw)
    proxy_floor_s = plan_config.wall_s + DURATION_JITTER_S + 300
    if auth.proxy is not None and auth.proxy.min_ttl_s < proxy_floor_s:
        raise ConfigError(
            "auth.proxy.min_ttl_s must be >= duration_s + 1800 + 300 "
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
            cmssw=_require_cmssw(_opt(payload, "cmssw", DEFAULT_CMSSW)),
            required_os=_require_os(_opt(payload, "required_os", "rhel9")),
            xrd_loglevel=_optional_xrd_loglevel(_opt(payload, "xrd_loglevel")),
        ),
        submit=SubmitConfig(
            snapshot_interval_s=_snapshot_interval_s(submit),
            backend=_require_backend(_opt(submit, "backend", "condor")),
            condor_pool=_optional_host(_opt(submit, "condor_pool")),
            condor_schedd=_optional_host(_opt(submit, "condor_schedd")),
            spool=_require_spool(submit),
            keep_claim_idle_s=_require_int(
                "submit.keep_claim_idle_s",
                _opt(submit, "keep_claim_idle_s", DEFAULT_KEEP_CLAIM_IDLE_S),
                minimum=0,
            ),
            prom_path=prom_path,
            requirements=_load_requirements(submit),
        ),
        auth=auth,
        prepare=_load_prepare(raw),
        state=state,
        reason=reason,
        source_path=config_path,
        scitag=_optional_scitag(raw),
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
